// server.js
require('dotenv').config();
const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const { twiml, jwt } = require('twilio');
const TwilioRest = require('twilio');

const app = express();
const server = http.createServer(app);
const io = new Server(server);

const AccessToken = jwt.AccessToken;
const VoiceGrant = AccessToken.VoiceGrant;
const fs = require('fs');
const path = require('path');
const https = require('https');

const CONFIG_PATH = path.join(__dirname, 'config.json');

async function readConfig() {
  try {
    const data = await fs.promises.readFile(CONFIG_PATH, 'utf8');
    return JSON.parse(data);
  } catch (e) {
    return { selectedNumbers: [], selectedMeta: {} };
  }
}

async function writeConfig(config) {
  await fs.promises.writeFile(CONFIG_PATH, JSON.stringify(config, null, 2), 'utf8');
}

// Twilio REST client for server-initiated actions (e.g., force hangup)
let restClient = null;
if (process.env.TWILIO_ACCOUNT_SID && process.env.TWILIO_AUTH_TOKEN) {
  try {
    restClient = new TwilioRest(process.env.TWILIO_ACCOUNT_SID, process.env.TWILIO_AUTH_TOKEN);
  } catch (e) {
    console.warn('[twilio-rest] Failed to init REST client:', e && e.message ? e.message : e);
  }
}

// Track active parent callSid by client identity for force-hangup fallback
const activeCallsByIdentity = new Map();
const callSidIndex = new Map(); // child DialCallSid -> { number, event }
const callTargetBySid = new Map(); // callSid (parent or child) -> normalized destination number
const parentSidIndex = new Map(); // parent CallSid -> { number, event }

// Recording config (default ON). Set RECORD_ALL_CALLS=false to disable.
const RECORD_ALL_CALLS = String(process.env.RECORD_ALL_CALLS || 'true').toLowerCase() !== 'false';

// Simple persistent store for selected/app numbers
const DATA_DIR = path.join(__dirname, 'data');
const STORE_FILE = path.join(DATA_DIR, 'store.json');
function loadStore() {
  try {
    if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });
    if (!fs.existsSync(STORE_FILE)) {
      fs.writeFileSync(STORE_FILE, JSON.stringify({ myNumbers: [] }, null, 2));
    }
    const raw = fs.readFileSync(STORE_FILE, 'utf8');
    const j = JSON.parse(raw);
    if (!j.myNumbers) j.myNumbers = [];
    return j;
  } catch (e) {
    console.warn('[store] load error', e);
    return { myNumbers: [] };
  }
}
function saveStore(j) {
  try {
    if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });
    fs.writeFileSync(STORE_FILE, JSON.stringify(j, null, 2));
  } catch (e) { console.warn('[store] save error', e); }
}
const store = loadStore();

// --- Ops Logs (admin actions) ---
const LOGS_MAX = 1000;
const LOGS_FILE = path.join(DATA_DIR, 'ops-logs.json');
let opsLogs = [];
try {
  if (fs.existsSync(LOGS_FILE)) opsLogs = JSON.parse(fs.readFileSync(LOGS_FILE, 'utf8')) || [];
} catch { opsLogs = []; }
function appendLog(level, tag, data) {
  const entry = { ts: new Date().toISOString(), level, tag, data };
  opsLogs.push(entry);
  if (opsLogs.length > LOGS_MAX) opsLogs = opsLogs.slice(-LOGS_MAX);
  try { fs.writeFileSync(LOGS_FILE, JSON.stringify(opsLogs, null, 2)); } catch {}
  return entry;
}

// In-memory call log (for simplicity)
const callLog = [];

// Lightweight conversation store keyed by phone number or client id
const conversations = new Map(); // key -> { number, events: [] }
// --- Recents (last 200)
const RECENTS_MAX = 200;
let recents = [];
const recentPushedBySid = new Set(); // tracks callSid we already recorded

function pushRecent(rec) {
  try {
    const item = Object.assign({ id: `${Date.now()}-${Math.random().toString(36).slice(2,8)}` }, rec);
    recents.push(item);
    if (recents.length > RECENTS_MAX) recents = recents.slice(-RECENTS_MAX);
    io.emit('recents:update', recents);
  } catch (e) {
    console.warn('[recents] push error', e);
  }
}

function normalizeNumber(n) {
  if (!n) return '';
  const s = String(n).trim();
  if (s.startsWith('client:')) return s; // keep identities
  const digits = s.replace(/[^\d]/g, '');
  return digits.startsWith('+' ) ? digits : ('+' + digits);
}

function normalizeIfPhone(n) {
  if (!n) return null;
  const s = String(n).trim();
  if (s.startsWith('client:')) return null;
  const digits = s.replace(/[^\d]/g, '');
  if (!digits) return null;
  return digits.startsWith('+') ? digits : ('+' + digits);
}

function getConversation(number) {
  const key = normalizeNumber(number);
  if (!conversations.has(key)) {
    conversations.set(key, { number: key, events: [] });
  }
  return conversations.get(key);
}

function addEvent(number, event) {
  const conv = getConversation(number);
  const record = {
    id: `${Date.now()}-${Math.random().toString(36).slice(2,8)}`,
    timestamp: new Date().toISOString(),
    ...event,
  };
  conv.events.push(record);
  if (record.callSid) {
    callSidIndex.set(record.callSid, { number: conv.number, event: record });
  }
  return record;
}

function summarizeConversations() {
  const list = [];
  for (const conv of conversations.values()) {
    const last = conv.events[conv.events.length - 1];
    list.push({
      number: conv.number,
      lastType: last ? last.type : null,
      lastDirection: last ? last.direction : null,
      lastText: last ? (last.type === 'sms' ? (last.body || '') : (last.status || last.type)) : '',
      lastAt: last ? last.timestamp : null,
      count: conv.events.length,
    });
  }
  return list.sort((a,b) => (b.lastAt || '').localeCompare(a.lastAt || ''));
}

function emitConversations() {
  io.emit('conversations:all', summarizeConversations());
}

// Basic request logging
app.use((req, res, next) => {
  const start = Date.now();
  console.log(`[REQ] ${req.method} ${req.url}`);
  res.on('finish', () => {
    const ms = Date.now() - start;
    console.log(`[RES] ${req.method} ${req.url} -> ${res.statusCode} (${ms}ms)`);
  });
  next();
});

// Disable caching for frontend assets during development to avoid stale JS/HTML
app.use((req, res, next) => {
  if (/\.(js|css|html)$/.test(req.path) || req.path === '/') {
    res.set('Cache-Control', 'no-store');
  }
  next();
});

app.use(express.static('public')); // Serve static files from 'public' folder
app.use(express.urlencoded({ extended: false }));
app.use(express.json());

// Serve admin assets
app.get('/admin', (req,res)=> res.sendFile(path.join(__dirname,'admin.html')));
app.get('/admin.html', (req,res)=> res.sendFile(path.join(__dirname,'admin.html')));
app.get('/admin.css', (req,res)=> res.sendFile(path.join(__dirname,'admin.css')));
app.get('/admin.js', (req,res)=> res.sendFile(path.join(__dirname,'admin.js')));
// Logs viewer assets
app.get('/logs', (req,res)=> res.sendFile(path.join(__dirname,'logs.html')));
app.get('/logs.css', (req,res)=> res.sendFile(path.join(__dirname,'logs.css')));
app.get('/logs.js', (req,res)=> res.sendFile(path.join(__dirname,'logs.js')));

// Env visibility endpoint (does not leak secrets; shows presence and lengths only)
app.get('/debug/env', (req, res) => {
  const mask = (v) => (v ? `${v.length} chars` : null);
  res.json({
    TWILIO_ACCOUNT_SID: !!process.env.TWILIO_ACCOUNT_SID,
    TWILIO_API_KEY: !!process.env.TWILIO_API_KEY,
    TWILIO_API_SECRET: !!process.env.TWILIO_API_SECRET,
    TWIML_APP_SID: !!process.env.TWIML_APP_SID,
    TWILIO_PHONE_NUMBER: !!process.env.TWILIO_PHONE_NUMBER,
    lengths: {
      TWILIO_ACCOUNT_SID: mask(process.env.TWILIO_ACCOUNT_SID),
      TWILIO_API_KEY: mask(process.env.TWILIO_API_KEY),
      TWILIO_API_SECRET: mask(process.env.TWILIO_API_SECRET),
      TWIML_APP_SID: mask(process.env.TWIML_APP_SID),
      TWILIO_PHONE_NUMBER: mask(process.env.TWILIO_PHONE_NUMBER),
    },
  });
});

// Endpoint to generate a Twilio Access Token for the client
app.get('/token', async (req, res) => {
  try {
    const identity = 'browser_phone_user'; // A unique identity for the client

    const required = [
      'TWILIO_ACCOUNT_SID',
      'TWILIO_API_KEY',
      'TWILIO_API_SECRET',
      'TWIML_APP_SID',
    ];
    const missing = required.filter((k) => !process.env[k]);
    if (missing.length) {
      console.error('Missing env vars:', missing.join(', '));
      return res.status(500).json({ error: `Missing env vars: ${missing.join(', ')}` });
    }

    const voiceGrant = new VoiceGrant({
      outgoingApplicationSid: process.env.TWIML_APP_SID,
      incomingAllow: true, // Allow incoming calls
    });

    const token = new AccessToken(
      process.env.TWILIO_ACCOUNT_SID,
      process.env.TWILIO_API_KEY,
      process.env.TWILIO_API_SECRET,
      { identity }
    );
    token.addGrant(voiceGrant);

    // Add simple metadata for debugging (not used by client)
    const jwt = token.toJwt();
    const config = await readConfig();
    const nums = config.selectedNumbers || [];
    const meta = config.selectedMeta || {};
    const fromNumbers = (nums.length ? nums : (process.env.TWILIO_PHONE_NUMBER ? [process.env.TWILIO_PHONE_NUMBER] : []))
      .map(n => ({ number: n, name: meta[n] || '' }));

    console.log('[TOKEN] Generated for identity:', identity, 'appSid:', process.env.TWIML_APP_SID);
    res.json({ token: jwt, identity, appSid: process.env.TWIML_APP_SID, fromNumbers });
  } catch (err) {
    console.error('Error creating token:', err && err.stack ? err.stack : err);
    res.status(500).json({ error: 'Token generation failed', detail: String(err && err.message ? err.message : err) });
  }
});

// TwiML for making outbound calls - tells Twilio to connect to the client
// Outbound call TwiML (used by TwiML App Voice URL)
// Dials a PSTN number if `To` looks like a phone number, otherwise dials a client identity.
async function handleVoice(req, res) {
  const response = new twiml.VoiceResponse();
  const to = (req.body && req.body.To ? String(req.body.To) : '').trim();
  console.log('[voice] Incoming TwiML App request. Body:', req.body);

  // Record parent call SID by identity for force-hangup fallback
  const from = req.body && req.body.From ? String(req.body.From) : '';
  const identityMatch = from.startsWith('client:') ? from.slice('client:'.length) : null;
  const parentCallSid = req.body && req.body.CallSid ? String(req.body.CallSid) : null;
  if (identityMatch && parentCallSid) {
    activeCallsByIdentity.set(identityMatch, parentCallSid);
    console.log('[voice] Tracking parent callSid for identity', identityMatch, parentCallSid);
  }

  // Build absolute callback URLs and create <Dial>
  const baseUrl = `${req.protocol}://${req.get('host')}`;

  // Determine callerId for outbound calls (selected in app), fallback to config/env
  let callerIdForOutbound = process.env.TWILIO_PHONE_NUMBER;
  try {
    const config = await readConfig();
    const allowedFrom = (config.selectedNumbers || []).map(normalizeNumber);
    const requested = normalizeNumber(req.body && req.body.CallerId ? req.body.CallerId : '');
    if (requested && allowedFrom.includes(requested)) callerIdForOutbound = requested;
    else if (allowedFrom.length) callerIdForOutbound = allowedFrom[0];
  } catch {}

  const dial = response.dial({
    callerId: callerIdForOutbound,
    // Use absolute callbacks at the Dial level for maximum reliability
    statusCallback: `${baseUrl}/call-status`,
    statusCallbackMethod: 'POST',
    statusCallbackEvent: 'initiated ringing answered completed',
    ...(RECORD_ALL_CALLS ? {
      record: 'record-from-answer',
      recordingStatusCallback: `${baseUrl}/recording-status`,
      recordingStatusCallbackMethod: 'POST',
    } : {})
  });

  // Handle inbound PSTN calls to our Twilio number by ringing the browser client
  const isInboundPstn = (req.body && req.body.Direction === 'inbound' && from && /^\+/.test(from));
  if (isInboundPstn) {
    const callerNumber = normalizeNumber(from);
    if (parentCallSid) {
      callTargetBySid.set(parentCallSid, callerNumber);
      const ev = addEvent(callerNumber, { type: 'call', direction: 'inbound', status: 'ringing', from: callerNumber, to: normalizeNumber(req.body.To || req.body.Called || '') });
      parentSidIndex.set(parentCallSid, { number: callerNumber, event: ev });
      emitConversations();
    }
    // Emit socket signal for inbound ringing (for flyout queue)
    try {
      const toRaw = req.body.To || req.body.Called || '';
      const toNum = normalizeNumber(toRaw);
      let toFriendlyName = '';
      try {
        const cfg = await readConfig();
        if (cfg && cfg.selectedMeta && toNum && cfg.selectedMeta[toNum]) toFriendlyName = cfg.selectedMeta[toNum];
      } catch {}
      io.emit('inbound:ring', { from: callerNumber, to: toNum, toFriendlyName, callSid: parentCallSid });
    } catch (e) { console.warn('[inbound:ring emit] error', e); }
    // Build a fresh <Dial> without overriding callerId so the client sees the real caller number
    const inboundDialOpts = {
      statusCallback: `${baseUrl}/call-status`,
      statusCallbackMethod: 'POST',
      statusCallbackEvent: 'initiated ringing answered completed'
    };
    if (RECORD_ALL_CALLS) {
      inboundDialOpts.record = 'record-from-answer';
      inboundDialOpts.recordingStatusCallback = `${baseUrl}/recording-status`;
      inboundDialOpts.recordingStatusCallbackMethod = 'POST';
    }
    const inboundDial = response.dial(inboundDialOpts);
    inboundDial.client({}, 'browser_phone_user');
    const logEntry = { type: 'Inbound', from: from, time: new Date().toLocaleTimeString() };
    callLog.unshift(logEntry);
    io.emit('update-log', callLog);
    res.type('text/xml');
    return res.send(response.toString());
  }

  if (to) {
    const isNumber = /^\+?[\d\s().-]+$/.test(to);
    if (isNumber) {
      // Dial the PSTN number (callbacks already attached at <Dial>)
      dial.number({}, to);
      const dest = normalizeIfPhone(to) || to;
      if (parentCallSid) {
        callTargetBySid.set(parentCallSid, dest);
      }
      // Create visible thread event immediately
      const ev = addEvent(dest, { type: 'call', direction: 'outbound', status: 'initiated', from: callerIdForOutbound ? normalizeNumber(callerIdForOutbound) : normalizeNumber(process.env.TWILIO_PHONE_NUMBER), to: dest });
      if (parentCallSid) parentSidIndex.set(parentCallSid, { number: dest, event: ev });
      emitConversations();
      // Legacy sidebar log
      const logEntry = { type: 'Outbound', to, time: new Date().toLocaleTimeString() };
      callLog.unshift(logEntry);
      io.emit('update-log', callLog);
    } else {
      // Dial a client identity (callbacks already attached at <Dial>)
      dial.client({}, to);
      // Create visible event for client identity
      addEvent(`client:${to}`, { type: 'call', direction: 'outbound', status: 'initiated', from: 'client:browser_phone_user', to: `client:${to}` });
      emitConversations();
      const logEntry = { type: 'Outbound', to: `client:${to}`, time: new Date().toLocaleTimeString() };
      callLog.unshift(logEntry);
      io.emit('update-log', callLog);
    }
  } else {
    // No destination provided, say a message
    response.say('Thanks for calling. No destination was provided.');
    console.warn('[voice] No "To" provided in request body.');
  }

  res.type('text/xml');
  res.send(response.toString());
}

// Primary voice endpoint
app.post('/voice', handleVoice);

// Back-compat route for older config
app.post('/make-call', (req, res) => {
  console.warn('[DEPRECATED] /make-call used. Please update TwiML App to /voice');
  handleVoice(req, res);
});

// Call status callback to enrich conversation with outcomes (supports GET or POST)
function handleCallStatus(req, res) {
  try {
    const src = Object.assign({}, req.query || {}, req.body || {});
    const postedTo = src.To || src.Called || '';
    const status = src.DialCallStatus || src.CallStatus || src.CallStatusEvent || 'unknown';
    const childSid = src.DialCallSid || null;
    const parentSid = src.CallSid || null;
    const durationSec = parseInt(src.CallDuration || src.DialCallDuration || '0', 10) || undefined;
    // Resolve number using mappings
    let number = null;
    if (childSid) number = callTargetBySid.get(childSid) || null;
    if (!number && parentSid) number = (callTargetBySid.get(parentSid) || null);
    if (!number) number = normalizeIfPhone(postedTo) || null;
    if (childSid && normalizeIfPhone(postedTo)) callTargetBySid.set(childSid, normalizeIfPhone(postedTo));

    console.log('[call-status]', { postedTo, resolvedNumber: number, status, childSid, parentSid, durationSec });

    if (number) {
      let entry = (childSid && callSidIndex.get(childSid)) || (parentSid && parentSidIndex.get(parentSid)) || null;
      if (!entry) {
        // If we only had parent earlier, attach
        if (parentSid && parentSidIndex.get(parentSid)) {
          entry = parentSidIndex.get(parentSid);
        } else {
          entry = { number: normalizeNumber(number), event: addEvent(number, { type: 'call', direction: 'outbound', status: 'initiated' }) };
        }
      }
      if (childSid) callSidIndex.set(childSid, entry);
      if (parentSid && !parentSidIndex.get(parentSid)) parentSidIndex.set(parentSid, entry);
      // Update status/duration
      entry.event.status = status;
      if (durationSec !== undefined) entry.event.durationSec = durationSec;
      emitConversations();

      // Recents plumbing
      try {
        const sidKey = childSid || parentSid || `${entry.number}-${status}-${Date.now()}`;
        const dir = (entry.event && entry.event.direction) || null;
        const normalizedNum = entry.number || normalizeNumber(number);
        const when = new Date().toISOString();
        // Outbound connect
        if (!recentPushedBySid.has(sidKey) && dir === 'outbound' && (status === 'answered' || status === 'completed')) {
          pushRecent({ number: normalizedNum, direction: 'out', at: when, from: entry.event.from || null, to: entry.event.to || null });
          recentPushedBySid.add(sidKey);
        }
        // Inbound: end or missed
        if (!recentPushedBySid.has(sidKey) && dir === 'inbound') {
          if (status === 'completed') {
            pushRecent({ number: normalizedNum, direction: 'in', at: when, from: entry.event.from || null, to: entry.event.to || null });
            recentPushedBySid.add(sidKey);
          } else if (status === 'no-answer' || status === 'busy' || status === 'failed') {
            pushRecent({ number: normalizedNum, direction: 'missed', at: when, from: entry.event.from || null, to: entry.event.to || null });
            recentPushedBySid.add(sidKey);
          }
        }
      } catch (e) { console.warn('[recents] status hook error', e); }
    }
  } catch (e) {
    console.warn('[call-status] error', e);
  }
  res.type('text/plain').send('OK');
}
app.post('/call-status', handleCallStatus);
app.get('/call-status', handleCallStatus);

// Messaging: send SMS
app.post('/messages/send', async (req, res) => {
  try {
    if (!restClient) return res.status(500).json({ error: 'Twilio REST not initialized' });
    const to = (req.body && req.body.to) ? req.body.to : '';
    const body = String((req.body && req.body.body) || '').slice(0, 1600);
    if (!to || !body) return res.status(400).json({ error: 'Missing to or body' });

    const config = await readConfig();
    const allowedFrom = config.selectedNumbers || [];

    const opts = { to, body };
    const requestedFrom = req.body && req.body.from ? normalizeNumber(req.body.from) : null;
    if (process.env.TWILIO_MESSAGING_SERVICE_SID) {
      opts.messagingServiceSid = process.env.TWILIO_MESSAGING_SERVICE_SID;
    } else {
      opts.from = (requestedFrom && allowedFrom.includes(requestedFrom)) ? requestedFrom : (allowedFrom[0] || process.env.TWILIO_PHONE_NUMBER);
    }
    const msg = await restClient.messages.create(opts);
    addEvent(to, { type: 'sms', direction: 'outbound', body, sid: msg.sid, from: opts.from || 'MSID', to: normalizeNumber(to) });
    emitConversations();
    res.json({ ok: true, sid: msg.sid });
  } catch (e) {
    console.error('[messages/send] error', e);
    res.status(500).json({ error: e && e.message ? e.message : String(e) });
  }
});

// Messaging webhook for inbound SMS
app.post('/sms/incoming', (req, res) => {
  try {
    const from = req.body && req.body.From ? req.body.From : '';
    const body = (req.body && req.body.Body) || '';
    if (from) {
      addEvent(from, { type: 'sms', direction: 'inbound', body, from: normalizeNumber(from), to: normalizeNumber(req.body.To || '') });
      emitConversations();
    }
    const r = new twiml.MessagingResponse();
    r.message('Received');
    res.type('text/xml').send(r.toString());
  } catch (e) {
    console.error('[sms/incoming] error', e);
    res.type('text/plain').send('OK');
  }
});

// Recording status callback (supports GET or POST)
function handleRecordingStatus(req, res) {
  try {
    const src = Object.assign({}, req.query || {}, req.body || {});
    const callSid = src.CallSid;
    const recordingSid = src.RecordingSid;
    const recordingUrl = src.RecordingUrl; // without extension
    const durationSec = parseInt(src.RecordingDuration || '0', 10) || undefined;
    const recStatus = (src.RecordingStatus || '').toLowerCase();
    console.log('[recording-status]', { callSid, recordingSid, recordingUrl, durationSec, recStatus });
    let entry = callSidIndex.get(callSid) || parentSidIndex.get(callSid);
    if (!entry) {
      // Try to resolve the number via REST as a fallback
      if (restClient) {
        restClient.calls(callSid).fetch().then((c) => {
          let num = c && normalizeIfPhone(c.to);
          if (!num && c && c.parentCallSid) {
            num = callTargetBySid.get(c.parentCallSid) || null;
          }
          if (num) {
            const ev = addEvent(num, { type: 'call', direction: 'outbound', status: 'completed', callSid });
            callSidIndex.set(callSid, { number: normalizeNumber(num), event: ev });
            parentSidIndex.set(callSid, { number: normalizeNumber(num), event: ev });
            ev.recordingSid = recordingSid;
            ev.recordingUrl = recordingUrl;
            if (durationSec !== undefined) ev.durationSec = durationSec;
            emitConversations();
          }
        }).catch((e) => console.warn('[recording-status] fetch call fallback failed', e && e.message ? e.message : e));
      }
    } else if (entry.event) {
      entry.event.recordingSid = recordingSid;
      entry.event.recordingUrl = recordingUrl; // we will proxy by sid
      if (durationSec !== undefined) entry.event.durationSec = durationSec;
      if (recStatus === 'completed') entry.event.status = 'completed';
      emitConversations();
    }
  } catch (e) {
    console.warn('[recording-status] error', e);
  }
  res.type('text/plain').send('OK');
}
app.post('/recording-status', handleRecordingStatus);
app.get('/recording-status', handleRecordingStatus);

// Proxy to stream a recording by SID as audio/mpeg
app.get('/recordings/:sid', (req, res) => {
  try {
    if (!process.env.TWILIO_ACCOUNT_SID || !process.env.TWILIO_AUTH_TOKEN) {
      return res.status(500).send('Recording proxy not configured');
    }
    const sid = req.params.sid;
    const url = `https://api.twilio.com/2010-04-01/Accounts/${process.env.TWILIO_ACCOUNT_SID}/Recordings/${sid}.mp3`;
    const auth = Buffer.from(`${process.env.TWILIO_ACCOUNT_SID}:${process.env.TWILIO_AUTH_TOKEN}`).toString('base64');
    const options = new URL(url);
    options.headers = { Authorization: `Basic ${auth}` };
    https.get(options, (r) => {
      if (r.statusCode !== 200) {
        res.status(r.statusCode || 500);
      } else {
        res.setHeader('Content-Type', 'audio/mpeg');
        if (req.query.download) {
          res.setHeader('Content-Disposition', `attachment; filename="recording-${sid}.mp3"`);
        }
      }
      r.pipe(res);
    }).on('error', (e) => {
      console.error('[recordings/proxy] error', e);
      res.status(500).send('Error fetching recording');
    });
  } catch (e) {
    console.error('[recordings/proxy] error', e);
    res.status(500).send('Error');
  }
});

// Conversations API
app.get('/conversations', (req, res) => {
  res.json({ conversations: summarizeConversations() });
});

app.get('/conversations/:number', (req, res) => {
  const conv = getConversation(req.params.number);
  res.json({ number: conv.number, events: conv.events });
});

// Recents API
app.get('/recents', (req, res) => {
  res.json({ recents });
});

// Admin API: list phone numbers
app.get('/api/numbers', async (req,res) => {
  try {
    if (!restClient) return res.status(500).json({ error: 'Twilio REST not initialized' });
    // Fetch all numbers via paging
    const all = [];
    let page = await restClient.incomingPhoneNumbers.page({ pageSize: 100 });
    all.push(...page.instances);
    while (page.nextPageUrl) {
      page = await restClient.incomingPhoneNumbers.getPage(page.nextPageUrl);
      all.push(...page.instances);
    }
    // Optionally resolve App FriendlyName where applicable (cache by SID)
    const appNameCache = new Map();
    async function getAppName(sid) {
      if (!sid) return null;
      if (appNameCache.has(sid)) return appNameCache.get(sid);
      try { const app = await restClient.applications(sid).fetch(); const name = app.friendlyName || sid; appNameCache.set(sid, name); return name; } catch { appNameCache.set(sid, sid); return sid; }
    }
    const enriched = [];
    for (const x of all) {
      enriched.push({
        sid: x.sid,
        phoneNumber: x.phoneNumber,
        friendlyName: x.friendlyName || '',
        voiceUrl: x.voiceUrl || '',
        smsUrl: x.smsUrl || '',
        voiceApplicationSid: x.voiceApplicationSid || null,
        webhookFriendlyName: x.voiceApplicationSid ? await getAppName(x.voiceApplicationSid) : '',
        purchaseDate: (x.dateCreated ? new Date(x.dateCreated).toISOString() : null)
      });
    }
    res.json({ numbers: enriched });
  } catch (e) {
    console.error('[api/numbers] error', e);
    appendLog('error','numbers.list',{ error: e && e.message ? e.message : String(e) });
    res.status(500).json({ error: e && e.message ? e.message : String(e) });
  }
});

// Admin API: configure selected numbers with this app's webhooks
app.post('/api/numbers/configure', async (req,res) => {
  try {
    if (!restClient) return res.status(500).json({ error: 'Twilio REST not initialized' });
    const { sids, items } = req.body || {};
    const targets = Array.isArray(items) && items.length ? items : (Array.isArray(sids) ? sids.map(sid => ({ sid })) : []);
    if (!targets.length) return res.status(400).json({ error: 'No sids provided' });
    const config = await readConfig();
    const smsUrlUsed = process.env.SMS_CONFIGURATION || process.env.MESSAGE_WEBHOOK_URL || '';
    const appSidUsed = process.env.TWIML_APP_SID || '';
    appendLog('info','numbers.configure.begin',{ count: targets.length, smsUrl: smsUrlUsed, useAppSid: appSidUsed });
    const tasks = targets.map(async item => {
      const sid = item.sid;
      try {
        appendLog('info','numbers.configure.attempt',{ sid, voiceApplicationSid: appSidUsed, smsUrl: smsUrlUsed, newFriendlyName: item.newFriendlyName });
        // Fetch the number to determine Messaging Service linkage
        const current = await restClient.incomingPhoneNumbers(sid).fetch();
        // Always set Voice to TwiML App
        await restClient.incomingPhoneNumbers(sid).update({ voiceApplicationSid: appSidUsed || undefined });
        // Configure SMS either on Messaging Service (if present) or on the number
        if (current.messagingServiceSid) {
          try {
            await restClient.messaging.services(current.messagingServiceSid).update({ inboundRequestUrl: smsUrlUsed || undefined, inboundMethod: 'POST' });
            appendLog('info','numbers.configure.msUpdate',{ sid, messagingServiceSid: current.messagingServiceSid, inboundRequestUrl: smsUrlUsed });
          } catch (e) {
            appendLog('error','numbers.configure.msUpdate.error',{ sid, messagingServiceSid: current.messagingServiceSid, error: e && e.message ? e.message : String(e) });
            throw e;
          }
        } else {
          await restClient.incomingPhoneNumbers(sid).update({ smsUrl: smsUrlUsed || undefined, smsMethod: 'POST' });
          appendLog('info','numbers.configure.smsUrlUpdate',{ sid, smsUrl: smsUrlUsed });
        }
        if (item.newFriendlyName) {
          try { await restClient.incomingPhoneNumbers(sid).update({ friendlyName: item.newFriendlyName }); } catch (e) { appendLog('warn','numbers.configure.friendlyName.error',{ sid, error: e && e.message ? e.message : String(e) }); }
        }
        // Fetch phone number to add to selected list
        let pn = null;
        try { const n = await restClient.incomingPhoneNumbers(sid).fetch(); pn = n.phoneNumber; } catch (e) { appendLog('warn','numbers.configure.fetch.after',{ sid, error: e && e.message ? e.message : String(e) }); }
        if (pn) {
          const normalized = normalizeNumber(pn);
          if (!config.selectedNumbers) config.selectedNumbers = [];
          if (!config.selectedNumbers.includes(normalized)) config.selectedNumbers.push(normalized);
          // Save friendly name mapping
          const friendly = item.newFriendlyName || (current && current.friendlyName) || '';
          if (!config.selectedMeta) config.selectedMeta = {};
          if (friendly) config.selectedMeta[normalized] = friendly;
        }
        appendLog('info','numbers.configure.ok',{ sid, phoneNumber: pn });
        return { sid, ok: true, phoneNumber: pn };
      } catch (e) {
        appendLog('error','numbers.configure.error',{ sid, error: e && e.message ? e.message : String(e) });
        return { sid, ok: false, error: e && e.message ? e.message : String(e) };
      }
    });
    const results = await Promise.all(tasks);
    const updated = results.filter(r => r.ok).length;
    await writeConfig(config);
    appendLog('info','numbers.configure.done',{ updated });
    res.json({ updated, results, selectedNumbers: config.selectedNumbers });
  } catch (e) {
    console.error('[api/numbers/configure] error', e);
    appendLog('error','numbers.configure.exception',{ error: e && e.message ? e.message : String(e) });
    res.status(500).json({ error: e && e.message ? e.message : String(e) });
  }
});

// Logs API
app.get('/api/logs', (req,res) => {
  res.json({ logs: opsLogs });
});
app.post('/api/logs/clear', (req,res) => {
  opsLogs = [];
  try { fs.writeFileSync(LOGS_FILE, JSON.stringify(opsLogs, null, 2)); } catch {}
  res.json({ ok: true });
});

// Admin config helper: expose TwiML App SID and SMS webhook URL being used
app.get('/api/admin/config', (req,res) => {
  res.json({
    twimlAppSid: process.env.TWIML_APP_SID || null,
    smsUrl: process.env.SMS_CONFIGURATION || process.env.MESSAGE_WEBHOOK_URL || null
  });
});

// Admin API
app.get('/admin/numbers/available', async (req, res) => {
  if (!restClient) {
    return res.status(500).json({ error: 'Twilio REST client not initialized.' });
  }
  try {
    const numbers = await restClient.incomingPhoneNumbers.list();
    res.json(numbers.map(n => n.phoneNumber));
  } catch (e) {
    console.error('[admin/numbers/available] error', e);
    res.status(500).json({ error: e.message });
  }
});

app.get('/admin/numbers/selected', async (req, res) => {
  const config = await readConfig();
  res.json(config.selectedNumbers || []);
});

app.post('/admin/numbers/selected', async (req, res) => {
  const { numbers } = req.body;
  if (!Array.isArray(numbers)) {
    return res.status(400).json({ error: '`numbers` must be an array of strings.' });
  }
  try {
    const config = await readConfig();
    config.selectedNumbers = numbers.map(normalizeNumber).filter(Boolean);
    await writeConfig(config);
    res.json({ ok: true, selectedNumbers: config.selectedNumbers });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

// Force-hangup endpoint: accepts { identity } or { callSid }
app.post('/hangup', async (req, res) => {
  try {
    if (!restClient) {
      return res.status(500).json({ error: 'REST client not initialized (missing TWILIO_ACCOUNT_SID/AUTH_TOKEN)' });
    }
    const { identity, callSid } = req.body || {};
    let sid = callSid;
    if (!sid && identity) {
      sid = activeCallsByIdentity.get(identity);
    }
    if (!sid) {
      return res.status(400).json({ error: 'No callSid found. Provide callSid or a known identity.' });
    }
    console.log('[hangup] Completing call', sid, 'requested by', identity || 'N/A');
    const call = await restClient.calls(sid).update({ status: 'completed' });
    // Best-effort cleanup
    if (identity) activeCallsByIdentity.delete(identity);
    return res.json({ ok: true, sid: call.sid, status: call.status });
  } catch (e) {
    console.error('[hangup] Error force-ending call:', e && e.message ? e.message : e);
    return res.status(500).json({ error: 'Failed to hang up call', detail: e && e.message ? e.message : String(e) });
  }
});

// Real-time updates with Socket.io
io.on('connection', (socket) => {
  console.log('A user connected');
  socket.emit('update-log', callLog); // Send current log to the new user
  socket.emit('conversations:all', summarizeConversations());
  socket.on('disconnect', () => {
    console.log('User disconnected');
  });
});

// Serve or proxy Twilio Voice SDK if CDN is blocked
app.get('/vendor/twilio-voice.js', (req, res) => {
  const npmLocalPath = path.join(__dirname, 'node_modules', '@twilio', 'voice-sdk', 'dist', 'twilio.min.js');
  const localPath = path.join(__dirname, 'public', 'vendor', 'twilio-voice-2.11.1', 'twilio.min.js');
  const cdnList = [
    'https://sdk.twilio.com/js/voice/releases/2.11.1/twilio.min.js',
    'https://media.twiliocdn.com/sdk/js/voice/releases/2.11.1/twilio.min.js',
    'https://sdk.twilio.com/js/voice/v2/twilio.min.js',
  ];
  // Try node_modules first (requires npm install)
  fs.stat(npmLocalPath, (npmErr, npmStats) => {
    if (!npmErr && npmStats.isFile()) {
      console.log('[twilio-proxy] Serving npm SDK');
      res.setHeader('Content-Type', 'application/javascript');
      return fs.createReadStream(npmLocalPath).pipe(res);
    }
    // Then try cached local copy
    fs.stat(localPath, (err, stats) => {
    if (!err && stats.isFile()) {
      console.log('[twilio-proxy] Serving local SDK');
      res.setHeader('Content-Type', 'application/javascript');
      return fs.createReadStream(localPath).pipe(res);
    }
    // Try CDN sequentially
    const tryNext = (i) => {
      if (i >= cdnList.length) {
        res.status(502).send('Failed to fetch Twilio SDK from all sources');
        return;
      }
      const url = cdnList[i];
      console.log('[twilio-proxy] Fetching SDK from', url);
      https.get(url, (r) => {
        if (r.statusCode !== 200) {
          console.warn('[twilio-proxy] Failed', url, 'status', r.statusCode);
          r.resume();
          return tryNext(i + 1);
        }
        res.setHeader('Content-Type', 'application/javascript');
        // Tee to response and save locally for next time
        const dir = path.dirname(localPath);
        fs.mkdir(dir, { recursive: true }, (mkErr) => {
          if (mkErr) console.warn('[twilio-proxy] mkdir error', mkErr);
          const fileStream = fs.createWriteStream(localPath);
          r.pipe(fileStream);
          r.pipe(res);
          fileStream.on('finish', () => fileStream.close());
        });
      }).on('error', (e) => {
        console.warn('[twilio-proxy] Error fetching', url, e.message);
        tryNext(i + 1);
      });
    };
    tryNext(0);
    });
  });
});

const PORT = 3000;
server.listen(PORT, () => {
  console.log(`Server running on port ${PORT}`);
});
