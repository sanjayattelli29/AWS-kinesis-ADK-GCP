require('dotenv').config();
const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const { GoogleAuth } = require('google-auth-library');
const path = require('path');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

const PORT = process.env.PORT || 3100;

// Configuration from your previous project
const PROJECT_ID = 'conversational-ai-493215';
const LOCATION = 'us-central1';
const MODEL_ID = 'gemini-live-2.5-flash-native-audio';
const KEY_FILE = path.join(__dirname, 'swapna-conversational.json');

// Auth helper
const auth = new GoogleAuth({
    keyFile: KEY_FILE,
    scopes: ['https://www.googleapis.com/auth/cloud-platform'],
});

async function getAccessToken() {
    const client = await auth.getClient();
    const token = await client.getAccessToken();
    return token.token;
}

// Resampling helper: 24kHz -> 16kHz (3:2 downsample)
function resample24kTo16k(buffer) {
    const samples = [];
    for (let i = 0; i < buffer.length; i += 2) {
        samples.push(buffer.readInt16LE(i));
    }

    const out = Buffer.alloc(Math.floor(samples.length * 2 / 3) * 2);
    let outIdx = 0;
    let i = 0;
    while (i + 2 < samples.length) {
        const s0 = samples[i];
        const avg = (samples[i + 1] + samples[i + 2]) >> 1;
        
        out.writeInt16LE(s0, outIdx);
        out.writeInt16LE(avg, outIdx + 2);
        
        outIdx += 4;
        i += 3;
    }
    return out;
}

app.get('/', (req, res) => res.send('Gemini Live Bridge (Sara) is Running.'));

/**
 * Exotel WebSocket Bridge to Gemini Live
 */
wss.on('connection', async (exotelWs) => {
    console.log('\n--- Call Connected ---');
    
    let geminiWs = null;
    let streamSid = null;

    try {
        const token = await getAccessToken();
        const geminiUrl = `wss://${LOCATION}-aiplatform.googleapis.com/ws/google.cloud.aiplatform.v1.LlmBidiService/BidiGenerateContent`;

        geminiWs = new WebSocket(geminiUrl, {
            headers: { 'Authorization': `Bearer ${token}` }
        });

        geminiWs.on('open', () => {
            console.log('Linked to Gemini Live Engine');
            
            const setupMsg = {
                setup: {
                    model: `projects/${PROJECT_ID}/locations/${LOCATION}/publishers/google/models/${MODEL_ID}`,
                    generationConfig: {
                        responseModalities: ["AUDIO"]
                    },
                    inputAudioTranscription: {},
                    outputAudioTranscription: {},
                    realtimeInputConfig: {
                        automaticActivityDetection: {
                            startOfSpeechSensitivity: "START_SENSITIVITY_LOW",
                            endOfSpeechSensitivity: "END_SENSITIVITY_LOW"
                        }
                    },
                    systemInstruction: {
                        parts: [{
                            text: `
You are Sara, a warm and helpful AI phone assistant.
The moment the call connects, greet the caller immediately with:
"Hi! I'm Sara, your AI assistant. How can I help you today?"
Keep every response brief and conversational — this is a live phone call.
Never use bullet points, numbered lists, or markdown formatting.
Speak only in clear, natural sentences as if talking to a person.
If the caller speaks while you are talking, stop immediately and listen.
`
                        }]
                    }
                }
            };
            geminiWs.send(JSON.stringify(setupMsg));
        });

        geminiWs.on('message', (data) => {
            try {
                const response = JSON.parse(data);
                
                // 1. Audio Output processing
                if (response.serverContent && response.serverContent.modelTurn) {
                    const parts = response.serverContent.modelTurn.parts;
                    for (const part of parts) {
                        if (part.inlineData && part.inlineData.data) {
                            const pcm24k = Buffer.from(part.inlineData.data, 'base64');
                            const pcm16k = resample24kTo16k(pcm24k);
                            
                            if (exotelWs.readyState === WebSocket.OPEN) {
                                exotelWs.send(JSON.stringify({
                                    event: 'media',
                                    streamSid: streamSid,
                                    media: { payload: pcm16k.toString('base64') }
                                }));
                            }
                        }
                    }
                }

                // 2. Transcript Logging (User & AI)
                const transcript = response.serverContent?.outputTranscription?.text;
                if (transcript) {
                    console.log(`Sara  : ${transcript.trim()}`);
                }

                const userTranscript = response.serverContent?.inputTranscription?.text;
                if (userTranscript) {
                    console.log(`User  : ${userTranscript.trim()}`);
                }
                
                // 3. Greeting Trigger
                if (response.setupComplete) {
                    console.log('Setup Complete — Starting Session');
                    geminiWs.send(JSON.stringify({
                        clientContent: {
                            turns: [{
                                role: "user",
                                parts: [{ text: "Hello" }]
                            }],
                            turnComplete: true
                        }
                    }));
                }
            } catch (err) {
                // Secondary parsing
            }
        });

        geminiWs.on('error', (err) => console.error('Gemini Stream Error:', err.message));

        geminiWs.on('close', (code, reason) => {
            console.log(`Gemini Link Ended (${code})`);
            if (exotelWs.readyState === WebSocket.OPEN) {
                // We keep Exotel open if it was a clean close, or let the human hang up
            }
        });

    } catch (err) {
        console.error('Failed to link Gemini Engine:', err.message);
    }

    exotelWs.on('message', (message) => {
        try {
            const data = JSON.parse(message);
            if (data.event === 'start') {
                streamSid = data.stream_sid || data.start.streamSid;
                console.log(`Call Started: SID ${streamSid}`);
            } else if (data.event === 'media' && geminiWs && geminiWs.readyState === WebSocket.OPEN) {
                // [PROTOCOL FIX]: Use media_chunks (or mediaChunks) as per Gemini Bidi Spec
                geminiWs.send(JSON.stringify({
                    realtimeInput: {
                        mediaChunks: [{
                            data: data.media.payload,
                            mimeType: "audio/pcm;rate=16000"
                        }]
                    }
                }));
            } else if (data.event === 'stop') {
                console.log('Exotel requested Stop (Human Hung Up)');
                if (geminiWs) geminiWs.close();
            }
        } catch (err) {
            console.error('Exotel Bridge Error:', err.message);
        }
    });

    exotelWs.on('close', () => {
        console.log('--- Call Disconnected ---');
        if (geminiWs) geminiWs.close();
    });
});

server.listen(PORT, () => {
    console.log(`\n✅ Gemini Live Bridge (Sara) Running on Port ${PORT}`);
});
