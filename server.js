require('dotenv').config();
const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const twilio = require('twilio');
const cors = require('cors');

const app = express();
app.use(cors({ origin: '*' }));
app.use(express.json());
app.use(express.urlencoded({ extended: true }));

const server = http.createServer(app);
const wss = new WebSocket.Server({ server, path: '/media-stream' });

const {
  TWILIO_ACCOUNT_SID,
  TWILIO_AUTH_TOKEN,
  ELEVENLABS_API_KEY,
  PORT = 3000
} = process.env;

const twilioClient = twilio(TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN);

// Health check
app.get('/', (req, res) => res.json({ status: 'ok', service: 'voiceai-server' }));
app.get('/health', (req, res) => res.json({ status: 'healthy' }));

// ── Twilio Voice Webhook ─────────────────────────────
// When a call comes in, Twilio hits this endpoint.
// We return TwiML that connects the call audio to our WebSocket.
app.post('/api/twilio/voice', (req, res) => {
  const agentId = req.query.agent_id || 'default';
  const host = req.get('host');
  const protocol = req.get('x-forwarded-proto') || 'https';
  const wsUrl = `wss://${host}/media-stream?agent_id=${agentId}`;

  const twiml = `<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Connect>
    <Stream url="${wsUrl}">
      <Parameter name="agent_id" value="${agentId}" />
    </Stream>
  </Connect>
</Response>`;

  res.type('text/xml').send(twiml);
  console.log(`[CALL] Incoming call → agent ${agentId}, streaming to ${wsUrl}`);
});

// ── Phone Number Provisioning ────────────────────────
app.get('/api/numbers/available', async (req, res) => {
  try {
    const country = req.query.country || 'US';
    const areaCode = req.query.area_code || undefined;
    const opts = { voiceEnabled: true, limit: 10 };
    if (areaCode) opts.areaCode = areaCode;
    const numbers = await twilioClient.availablePhoneNumbers(country).local.list(opts);
    res.json({ numbers: numbers.map(n => ({ number: n.phoneNumber, friendly: n.friendlyName, region: n.region, capabilities: n.capabilities })) });
  } catch (e) {
    console.error('[NUMBERS] Error listing:', e.message);
    res.status(500).json({ error: e.message });
  }
});

app.post('/api/numbers/provision', async (req, res) => {
  try {
    const { phoneNumber, agentId, friendlyName } = req.body;
    if (!phoneNumber) return res.status(400).json({ error: 'phoneNumber required' });

    const host = req.get('host');
    const protocol = req.get('x-forwarded-proto') || 'https';
    const voiceUrl = `${protocol}://${host}/api/twilio/voice?agent_id=${agentId || 'default'}`;

    const incoming = await twilioClient.incomingPhoneNumbers.create({
      phoneNumber,
      voiceUrl,
      voiceMethod: 'POST',
      friendlyName: friendlyName || 'VoiceAI Bot',
    });

    res.json({ success: true, sid: incoming.sid, number: incoming.phoneNumber, voiceUrl });
    console.log(`[PROVISION] ${incoming.phoneNumber} → ${voiceUrl}`);
  } catch (e) {
    console.error('[PROVISION] Error:', e.message);
    res.status(500).json({ error: e.message });
  }
});

app.get('/api/numbers/owned', async (req, res) => {
  try {
    const numbers = await twilioClient.incomingPhoneNumbers.list({ limit: 50 });
    res.json({ numbers: numbers.map(n => ({ sid: n.sid, number: n.phoneNumber, friendly: n.friendlyName, voiceUrl: n.voiceUrl })) });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

app.post('/api/numbers/update', async (req, res) => {
  try {
    const { sid, agentId } = req.body;
    const host = req.get('host');
    const protocol = req.get('x-forwarded-proto') || 'https';
    const voiceUrl = `${protocol}://${host}/api/twilio/voice?agent_id=${agentId}`;
    await twilioClient.incomingPhoneNumbers(sid).update({ voiceUrl, voiceMethod: 'POST' });
    res.json({ success: true, voiceUrl });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

// ── WebSocket: Twilio ↔ ElevenLabs Conversational AI Bridge ──
wss.on('connection', (twilioWs, req) => {
  const params = new URL(req.url, 'http://localhost').searchParams;
  const agentId = params.get('agent_id') || 'default';
  let streamSid = null;
  let callSid = null;
  let elWs = null;

  console.log(`[WS] Twilio connected for agent: ${agentId}`);

  // Connect to ElevenLabs Conversational AI WebSocket
  function connectElevenLabs() {
    const wsUrl = `wss://api.elevenlabs.io/v1/convai/conversation?agent_id=${agentId}`;
    elWs = new WebSocket(wsUrl, {
      headers: { 'xi-api-key': ELEVENLABS_API_KEY }
    });

    elWs.on('open', () => {
      console.log(`[EL] Connected to ElevenLabs agent ${agentId}`);
      // Send initial config with Twilio audio format
      elWs.send(JSON.stringify({
        type: 'conversation_initiation_client_data',
        conversation_config_override: {
          agent: { prompt: { prompt: '' }, first_message: '' },
          tts: { output_format: 'ulaw_8000' }
        }
      }));
    });

    elWs.on('message', (data) => {
      try {
        const msg = JSON.parse(data);
        if (msg.type === 'audio' && msg.audio?.chunk) {
          // Forward ElevenLabs audio to Twilio
          if (twilioWs.readyState === WebSocket.OPEN && streamSid) {
            twilioWs.send(JSON.stringify({
              event: 'media',
              streamSid,
              media: { payload: msg.audio.chunk }
            }));
          }
        } else if (msg.type === 'interruption') {
          // Clear Twilio audio buffer on interruption
          if (twilioWs.readyState === WebSocket.OPEN && streamSid) {
            twilioWs.send(JSON.stringify({ event: 'clear', streamSid }));
          }
        }
      } catch (e) { console.error('[EL] Parse error:', e.message); }
    });

    elWs.on('close', () => console.log('[EL] Disconnected'));
    elWs.on('error', (e) => console.error('[EL] Error:', e.message));
  }

  // Handle Twilio media stream events
  twilioWs.on('message', (data) => {
    try {
      const msg = JSON.parse(data);

      switch (msg.event) {
        case 'start':
          streamSid = msg.start.streamSid;
          callSid = msg.start.callSid;
          console.log(`[TWILIO] Stream started: ${streamSid}, call: ${callSid}`);
          connectElevenLabs();
          break;

        case 'media':
          // Forward Twilio audio to ElevenLabs
          if (elWs && elWs.readyState === WebSocket.OPEN) {
            elWs.send(JSON.stringify({
              user_audio_chunk: msg.media.payload
            }));
          }
          break;

        case 'stop':
          console.log(`[TWILIO] Stream stopped: ${streamSid}`);
          if (elWs) elWs.close();
          break;
      }
    } catch (e) { console.error('[TWILIO] Parse error:', e.message); }
  });

  twilioWs.on('close', () => {
    console.log('[TWILIO] Disconnected');
    if (elWs) elWs.close();
  });

  twilioWs.on('error', (e) => console.error('[TWILIO] Error:', e.message));
});

// ── Start Server ─────────────────────────────────────
server.listen(PORT, () => {
  console.log(`\n🚀 VoiceAI Server running on port ${PORT}`);
  console.log(`   Health: http://localhost:${PORT}/health`);
  console.log(`   Voice webhook: /api/twilio/voice`);
  console.log(`   WebSocket: /media-stream\n`);
});
