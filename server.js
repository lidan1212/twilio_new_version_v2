// server.js
require('dotenv').config();
const dns = require('dns');
try { dns.setDefaultResultOrder && dns.setDefaultResultOrder('ipv4first'); } catch(_) {}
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
const crypto = require('crypto');
const { Pool } = require('pg');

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

const DEFAULT_COUNTRY_CODE = (process.env.DEFAULT_COUNTRY_CODE || '1').replace(/[^\d]/g, '');

function toDigits(value) {
  if (!value) return '';
  let digits = String(value).replace(/[^\d]/g, '');
  if (digits.startsWith('00')) digits = digits.slice(2);
  if (digits.startsWith('011')) digits = digits.slice(3);
  return digits;
}

// Recording config (default ON). Set RECORD_ALL_CALLS=false to disable.
const RECORD_ALL_CALLS = String(process.env.RECORD_ALL_CALLS || 'true').toLowerCase() !== 'false';
const DEFAULT_AGENT_IDENTITY = process.env.DEFAULT_AGENT_IDENTITY || 'admin';

// Simple persistent store for selected/app numbers
const DATA_DIR = path.join(__dirname, 'data');
const STORE_FILE = path.join(DATA_DIR, 'store.json');
const CALLS_FILE = path.join(DATA_DIR, 'calls.json');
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

function loadCallRecords() {
  try {
    if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });
    if (!fs.existsSync(CALLS_FILE)) {
      fs.writeFileSync(CALLS_FILE, JSON.stringify([], null, 2));
    }
    const raw = fs.readFileSync(CALLS_FILE, 'utf8');
    const parsed = JSON.parse(raw);
    if (Array.isArray(parsed)) return parsed;
  } catch (e) {
    console.warn('[calls] load error', e && e.message ? e.message : e);
  }
  return [];
}

function saveCallRecords(records) {
  try {
    if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });
    fs.writeFileSync(CALLS_FILE, JSON.stringify(records, null, 2));
  } catch (e) {
    console.warn('[calls] save error', e && e.message ? e.message : e);
  }
}

const callRecords = loadCallRecords();

// Supabase client (HTTPS) — preferred in production
let supa = null;
const supaReady = (async () => {
  try {
    const supaUrl = process.env.SUPABASE_URL;
    const supaKey = process.env.SUPABASE_SERVICE_ROLE_KEY || process.env.SUPABASE_ANON_KEY;
    if (supaUrl && supaKey) {
      const { createClient } = await import('@supabase/supabase-js');
      supa = createClient(supaUrl, supaKey, { auth: { persistSession: false } });
      console.log('[db] Supabase client ready');
    }
  } catch (e) {
    console.error('[db] supabase init error', e && e.message ? e.message : e);
    throw e;
  }
  return supa;
})();

// --- Database (Supabase/Postgres) ---
let dbPool = null;
const dbReady = (async () => {
  if (!process.env.DATABASE_URL) return null;
  try {
    // Force IPv4 by resolving the host and building Pool with explicit host IP
    const u = new URL(process.env.DATABASE_URL.replace('postgresql://','postgres://'));
    const host = u.hostname;
    const hostOverride = process.env.PGHOSTADDR || null; // optional IPv4 override via env
    let v4 = hostOverride || null;
    if (!v4) {
      try {
        const rr = await dns.promises.lookup(host, { family: 4 });
        v4 = rr && rr.address;
      } catch (e) {
        console.warn('[db] IPv4 lookup failed, falling back to hostname', e && e.message ? e.message : e);
      }
    }
    const forceLookup = (hostname, options, callback) => {
      try { return dns.lookup(hostname, { family: 4 }, callback); } catch (e) { return callback(e); }
    };
    const poolOpts = v4 ? {
      host: v4,
      port: Number(u.port || 5432),
      user: decodeURIComponent(u.username || ''),
      password: decodeURIComponent(u.password || ''),
      database: (u.pathname || '').replace(/^\//,''),
      // pass original hostname for TLS SNI while forcing IPv4 address for socket connect
      ssl: { rejectUnauthorized: false, servername: host },
      lookup: forceLookup,
    } : { connectionString: process.env.DATABASE_URL, ssl: { rejectUnauthorized: false }, lookup: forceLookup };
    dbPool = new Pool(poolOpts);
    // simple probe
    const probe = await dbPool.query('select 1 as x');
    if (probe && probe.rows && probe.rows[0] && probe.rows[0].x === 1) {
      console.log('[db] Connected pool', v4 ? `(ipv4 ${v4})` : '(default hostname)');
    }
  } catch (e) {
    console.error('[db] init error', e && e.message ? e.message : e);
    dbPool = null;
  }
  return dbPool;
})();

async function dbQuery(text, params) {
  if (!dbPool) return null;
  const client = await dbPool.connect();
  try { return await client.query(text, params); } finally { client.release(); }
}

// --- DB-backed Users (agents) ---
async function dbAgentGet(username) {
  if (supa) {
    const { data, error } = await supa.from('agents').select('username, display_name, is_admin, disabled, password_hash, password_salt, password_iter').eq('username', username).maybeSingle();
    if (error && error.code !== 'PGRST116') console.warn('[db] agent get error', error.message||error);
    return data || null;
  }
  if (!dbPool) return null;
  const r = await dbQuery(`select username, display_name, is_admin, disabled, password_hash, password_salt, password_iter from public.agents where username=$1`, [username]);
  return r && r.rows && r.rows[0] ? r.rows[0] : null;
}
async function dbAgentList() {
  if (supa) {
    const { data, error } = await supa.from('agents').select('username,is_admin,disabled').order('username');
    if (error) { console.warn('[db] agent list error', error.message||error); return []; }
    return data || [];
  }
  if (!dbPool) return [];
  const r = await dbQuery(`select username, is_admin, disabled from public.agents order by username asc`, []);
  return r && r.rows ? r.rows : [];
}
async function dbAgentCreate(username, password, isAdmin) {
  const cred = hashPassword(password);
  if (supa) {
    const { error } = await supa.from('agents').insert({ username, is_admin: !!isAdmin, disabled: false, password_hash: cred.hash, password_salt: cred.salt, password_iter: cred.iter });
    if (error) { console.warn('[db] agent create error', error.message||error); return false; }
    return true;
  }
  if (!dbPool) return false;
  await dbQuery(`insert into public.agents (username, is_admin, disabled, password_hash, password_salt, password_iter) values ($1,$2,false,$3,$4,$5)`, [username, !!isAdmin, cred.hash, cred.salt, cred.iter]);
  return true;
}
async function dbAgentDelete(username) {
  if (supa) { const { error } = await supa.from('agents').delete().eq('username', username); if (error) { console.warn('[db] agent delete error', error.message||error); return false; } return true; }
  if (!dbPool) return false;
  await dbQuery(`delete from public.agents where username=$1`, [username]);
  return true;
}
async function dbAgentSetPassword(username, password) {
  const cred = hashPassword(password);
  if (supa) { const { error } = await supa.from('agents').update({ password_hash: cred.hash, password_salt: cred.salt, password_iter: cred.iter }).eq('username', username); if (error) { console.warn('[db] agent set pw error', error.message||error); return false; } return true; }
  if (!dbPool) return false;
  await dbQuery(`update public.agents set password_hash=$2, password_salt=$3, password_iter=$4 where username=$1`, [username, cred.hash, cred.salt, cred.iter]);
  return true;
}

async function seedAdminPasswordIfNeeded() {
  try {
    const def = process.env.ADMIN_DEFAULT_PASSWORD;
    if (!def) return;
    if (supa) {
      // Ensure admin row exists; if missing, create it and set password
      const { data, error } = await supa.from('agents').select('username,password_hash').eq('username','admin').maybeSingle();
      if (error && error.code !== 'PGRST116') { console.warn('[auth] seed admin select error', error.message||error); return; }
      if (!data) {
        // create admin
        await dbAgentCreate('admin', def, true);
        console.log('[auth] Created admin user (supa)');
        return;
      }
      if (!data.password_hash) {
        await dbAgentSetPassword('admin', def);
        console.log('[auth] Seeded admin password from ADMIN_DEFAULT_PASSWORD (supa)');
      }
      return;
    }
    if (dbPool) {
      const r = await dbQuery(`select username, password_hash from public.agents where username='admin'`, []);
      const row = r && r.rows && r.rows[0];
      if (!row) {
        await dbAgentCreate('admin', def, true);
        console.log('[auth] Created admin user');
      } else if (!row.password_hash) {
        await dbAgentSetPassword('admin', def);
        console.log('[auth] Seeded admin password from ADMIN_DEFAULT_PASSWORD');
      }
    }
  } catch (e) { console.warn('[auth] seed admin password error', e && e.message ? e.message : e); }
}
// seedAdminPasswordIfNeeded is invoked once initialization promises resolve in startServer()

async function upsertCallRow(row) {
  if (!row.callSid) return;
  // Prefer Supabase
  if (supa) {
    const toCols = (r) => ({
      timestamp: r.timestamp || new Date(),
      direction: r.direction || null,
      status: r.status || null,
      from_number: r.from || null,
      to_number: r.to || null,
      duration_sec: typeof r.durationSec === 'number' ? r.durationSec : null,
      agent: r.agent || null,
      answered_by: r.answeredBy || null,
      call_sid: r.callSid,
      recording_sid: r.recordingSid || null,
      recording_url: r.recordingUrl || null,
      meta: r.meta || null,
    });
    try {
      const body = toCols(row);
      Object.keys(body).forEach(k => (body[k] === null) && delete body[k]);
      let { data, error } = await supa.from('calls').update(body).eq('call_sid', row.callSid).select('call_sid');
      if (!error && data && data.length) return;
      if (!row.direction) return; // don't insert without required col
      ({ data, error } = await supa.from('calls').upsert(toCols(row), { onConflict: 'call_sid' }).select('call_sid'));
      if (error) console.warn('[db] upsertCallRow supa error', error.message || error);
    } catch (e) { console.warn('[db] upsertCallRow supa exception', e && e.message ? e.message : e); }
    persistCallRecordLocal(row);
    return;
  }
  // Fallback to PG pool
  if (!dbPool) {
    persistCallRecordLocal(row);
    return;
  }
  try {
    const up = await dbQuery(`update public.calls set timestamp=coalesce($2,timestamp), direction=coalesce($3,direction), status=coalesce($4,status), from_number=coalesce($5,from_number), to_number=coalesce($6,to_number), duration_sec=coalesce($7,duration_sec), agent=coalesce($8,agent), answered_by=coalesce($9,answered_by), recording_sid=coalesce($10,recording_sid), recording_url=coalesce($11,recording_url), meta=coalesce($12,meta), updated_at=now() where call_sid=$1`, [row.callSid, row.timestamp||null, row.direction||null, row.status||null, row.from||null, row.to||null, typeof row.durationSec==='number'?row.durationSec:null, row.agent||null, row.answeredBy||null, row.recordingSid||null, row.recordingUrl||null, row.meta?JSON.stringify(row.meta):null]);
    if (up && up.rowCount > 0) return;
    if (!row.direction) return;
    await dbQuery(`insert into public.calls (timestamp,direction,status,from_number,to_number,duration_sec,agent,answered_by,call_sid,recording_sid,recording_url,meta) values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`, [row.timestamp||new Date(), row.direction, row.status||null, row.from||null, row.to||null, typeof row.durationSec==='number'?row.durationSec:null, row.agent||null, row.answeredBy||null, row.callSid, row.recordingSid||null, row.recordingUrl||null, row.meta?JSON.stringify(row.meta):null]);
    persistCallRecordLocal(row);
  } catch (e) { console.warn('[db] upsertCallRow pg error', e && e.message ? e.message : e); }
}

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

const APP_LOG_MAX = 2000;
let appLogs = [];
function addAppLog(level, source, message, data) {
  try {
    const entry = {
      ts: new Date().toISOString(),
      level,
      source,
      message,
      data,
    };
    appLogs.push(entry);
    if (appLogs.length > APP_LOG_MAX) appLogs = appLogs.slice(-APP_LOG_MAX);
    try { io.emit('logs:new', entry); } catch (_) {}
    return entry;
  } catch (e) {
    console.warn('[app-log] failed', e && e.message ? e.message : e);
    return null;
  }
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

function persistCallRecordLocal(row) {
  try {
    if (!row || !row.callSid) return;
    const normalized = {
      timestamp: row.timestamp ? new Date(row.timestamp).toISOString() : new Date().toISOString(),
      direction: row.direction || null,
      status: row.status || null,
      from: row.from || null,
      to: row.to || null,
      durationSec: typeof row.durationSec === 'number' ? row.durationSec : null,
      agent: row.agent || null,
      answeredBy: row.answeredBy || null,
      callSid: row.callSid,
      recordingSid: row.recordingSid || null,
      recordingUrl: row.recordingUrl || null,
      meta: row.meta || null,
    };
    const idx = callRecords.findIndex((r) => r.callSid === row.callSid);
    if (idx >= 0) {
      callRecords[idx] = { ...callRecords[idx], ...normalized };
    } else {
      callRecords.push(normalized);
    }
    saveCallRecords(callRecords);
  } catch (e) {
    console.warn('[calls] persist local error', e && e.message ? e.message : e);
  }
}

function ensureCountryCode(digits) {
  if (!digits) return '';
  const cc = DEFAULT_COUNTRY_CODE;
  if (cc) {
    if (digits.length === 10) return cc + digits;
    if (digits.length === cc.length + 11 && digits.startsWith('0' + cc)) return digits.slice(1);
    if (digits.length === cc.length + 10 && digits.startsWith(cc)) return digits;
  }
  return digits;
}

function normalizeNumber(n) {
  if (!n) return '';
  const s = String(n).trim();
  if (s.startsWith('client:')) return s; // keep identities
  let digits = toDigits(s);
  if (!digits) return '';
  if (digits.length === 11 && digits.startsWith('1') && DEFAULT_COUNTRY_CODE === '1') {
    // already E.164 for US
  } else {
    digits = ensureCountryCode(digits);
  }
  if (!digits) return '';
  return '+' + digits;
}

function normalizeIfPhone(n) {
  if (!n) return null;
  const s = String(n).trim();
  if (s.startsWith('client:')) return null;
  const normalized = normalizeNumber(s);
  return normalized && !normalized.startsWith('client:') ? normalized : null;
}

function getConversation(number) {
  const key = normalizeNumber(number);
  if (key && conversations.has(key)) return conversations.get(key);
  if (key) {
    for (const [existingKey, conv] of conversations.entries()) {
      if (normalizeNumber(existingKey) === key) {
        if (existingKey !== key) {
          conversations.delete(existingKey);
          conv.number = key;
          conversations.set(key, conv);
        }
        return conv;
      }
    }
  }
  const conv = { number: key || number, events: [] };
  if (key) conversations.set(key, conv);
  return conv;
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
  addAppLog('info', 'conversation', 'event-added', { number: conv.number, eventType: event && event.type, direction: event && event.direction, status: event && event.status });
  return record;
}

async function summarizeConversationsDB() {
  if (!supa) return null;
  try {
    // Pull recent window from both messages and calls, then fold in memory
    const sinceIso = new Date(Date.now() - 14*24*3600*1000).toISOString(); // last 14 days
    const messageSelect = 'timestamp, from_number, to_number, body, direction, agent, username';
    const callSelect = 'timestamp, from_number, to_number, status, direction, agent, answered_by, agent_username, answered_by_username, answered_username, username';
    let [mRes, cRes] = await Promise.all([
      supa.from('messages').select(messageSelect).gte('timestamp', sinceIso).order('timestamp', { ascending: false }).limit(2000),
      supa.from('calls').select(callSelect).gte('timestamp', sinceIso).order('timestamp', { ascending: false }).limit(2000),
    ]);

    if (mRes.error && mRes.error.message && /column/i.test(mRes.error.message || '')) {
      console.warn('[conv] summarize messages fallback', mRes.error.message);
      mRes = await supa.from('messages').select('timestamp, from_number, to_number, body, direction, agent').gte('timestamp', sinceIso).order('timestamp', { ascending: false }).limit(2000);
    }
    if (cRes.error && cRes.error.message && /column/i.test(cRes.error.message || '')) {
      console.warn('[conv] summarize calls fallback', cRes.error.message);
      cRes = await supa.from('calls').select('timestamp, from_number, to_number, status, direction, agent, answered_by').gte('timestamp', sinceIso).order('timestamp', { ascending: false }).limit(2000);
    }
    const list = new Map();
    function touch(number, ev){
      const prev = list.get(number) || { number, lastAt: null, count: 0, lastType: null, lastDirection: null, lastText: '' };
      prev.count += 1;
      const ts = ev.timestamp || new Date().toISOString();
      if (!prev.lastAt || String(ts).localeCompare(prev.lastAt) > 0){
        prev.lastAt = ts;
        prev.lastType = ev.type;
        prev.lastDirection = ev.direction || null;
        prev.lastText = ev.type==='sms' ? (ev.body||'') : (ev.status||'call');
      }
      list.set(number, prev);
    }
    if (!mRes.error && Array.isArray(mRes.data)){
      for (const m of mRes.data){
        const other = (m.direction==='outbound') ? (m.to_number||'') : (m.from_number||'');
        const agentName = m.agent || m.username || null;
        touch(normalizeNumber(other), { type:'sms', direction:m.direction, body:m.body, timestamp:m.timestamp, agent: agentName });
      }
    }
    if (!cRes.error && Array.isArray(cRes.data)){
      for (const c of cRes.data){
        const other = (c.direction==='outbound') ? (c.to_number||'') : (c.from_number||'');
        const agentName = c.agent || c.agent_username || c.username || null;
        const answeredName = c.answered_by || c.answered_by_username || c.answered_username || null;
        touch(normalizeNumber(other), { type:'call', direction:c.direction, status:c.status, timestamp:c.timestamp, agent: agentName, answeredBy: answeredName });
      }
    }
    // Merge in-memory summaries so SMS added at runtime are surfaced
    for (const conv of conversations.values()) {
      if (!conv || !conv.events || !conv.events.length) continue;
      const number = normalizeNumber(conv.number || '') || conv.number;
      if (!number) continue;
      for (const ev of conv.events) {
        if (!ev) continue;
        touch(number, {
          type: ev.type || 'event',
          direction: ev.direction || null,
          status: ev.status || null,
          timestamp: ev.timestamp || null,
          body: ev.body || null,
          agent: ev.agent || null,
          answeredBy: ev.answeredBy || null,
        });
      }
    }
    return Array.from(list.values()).sort((a,b)=> (b.lastAt||'').localeCompare(a.lastAt||''));
  } catch (e) { console.warn('[conv] summarize DB error', e && e.message ? e.message : e); return null; }
}

function summarizeConversationsMem(){
  const list = [];
  for (const conv of conversations.values()) {
    const last = conv.events[conv.events.length - 1];
    list.push({ number: conv.number, lastType: last ? last.type : null, lastDirection: last ? last.direction : null, lastText: last ? (last.type === 'sms' ? (last.body || '') : (last.status || last.type)) : '', lastAt: last ? last.timestamp : null, count: conv.events.length });
  }
  return list.sort((a,b) => (b.lastAt || '').localeCompare(a.lastAt || ''));
}
async function summarizeConversations(){
  const db = await summarizeConversationsDB();
  if (db && Array.isArray(db)) return db;
  return summarizeConversationsMem();
}

async function emitConversations() {
  const list = await summarizeConversations();
  io.emit('conversations:all', list);
}

// Basic request logging
app.use((req, res, next) => {
  const start = Date.now();
  console.log(`[REQ] ${req.method} ${req.url}`);
  addAppLog('info','http',`request ${req.method} ${req.url}`, { method: req.method, url: req.url, ip: req.ip });
  res.on('finish', () => {
    const ms = Date.now() - start;
    console.log(`[RES] ${req.method} ${req.url} -> ${res.statusCode} (${ms}ms)`);
    addAppLog('info','http',`response ${req.method} ${req.url}`, { method: req.method, url: req.url, status: res.statusCode, durationMs: ms });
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

// Attach session user before any guards that depend on req.user
app.use(authAttach);
// Guard access to app-logs if not authenticated
app.use((req,res,next)=>{ try { if (req.path === '/app-logs.html' && !req.user) { return res.redirect('/login.html'); } } catch(_){} next(); });

app.use(express.static('public')); // Serve static files from 'public' folder
app.use(express.urlencoded({ extended: false }));
app.use(express.json());

// --- Simple Users + Sessions ---
const USERS_FILE = path.join(DATA_DIR, 'users.json');
function hashPassword(pw){
  const salt = crypto.randomBytes(16).toString('hex');
  const iter = 120000;
  const hash = crypto.pbkdf2Sync(String(pw), salt, iter, 32, 'sha256').toString('hex');
  return { salt, iter, algo: 'sha256', hash };
}
function verifyPassword(pw, cred){
  if (!cred) return false;
  const iter = cred.iter || 120000; const alg = cred.algo || 'sha256';
  const h = crypto.pbkdf2Sync(String(pw), String(cred.salt||''), iter, 32, alg).toString('hex');
  try { return crypto.timingSafeEqual(Buffer.from(h,'hex'), Buffer.from(String(cred.hash||''),'hex')); } catch { return false; }
}
function loadUsers(){
  try {
    if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });
    if (!fs.existsSync(USERS_FILE)) {
      const pwd = process.env.ADMIN_DEFAULT_PASSWORD || 'admin';
      const seed = [{ username: 'admin', isAdmin: true, password: hashPassword(pwd) }];
      fs.writeFileSync(USERS_FILE, JSON.stringify(seed, null, 2));
      console.log(`[auth] Created default admin: admin / ${pwd}`);
    }
    return JSON.parse(fs.readFileSync(USERS_FILE, 'utf8'));
  } catch (e) { console.error('[auth] loadUsers error', e); return []; }
}
function saveUsers(list){ try { fs.writeFileSync(USERS_FILE, JSON.stringify(list, null, 2)); } catch (e) { console.error('[auth] saveUsers error', e); } }
function parseCookies(h){ const out={}; if(!h) return out; String(h).split(';').forEach(p=>{ const i=p.indexOf('='); if(i>0){ out[p.slice(0,i).trim()]=decodeURIComponent(p.slice(i+1).trim()); } }); return out; }
const sessions = new Map(); // sid -> { username, isAdmin, createdAt }
function setSession(res, user){ const sid=crypto.randomBytes(24).toString('hex'); sessions.set(sid, { username:user.username, isAdmin:!!user.isAdmin, createdAt:Date.now() }); res.setHeader('Set-Cookie', `sid=${sid}; HttpOnly; SameSite=Lax; Path=/`); }
function clearSession(req,res){ try{ const sid=parseCookies(req.headers.cookie||'').sid; if(sid) sessions.delete(sid);}catch{} res.setHeader('Set-Cookie', 'sid=; HttpOnly; SameSite=Lax; Path=/; Max-Age=0'); }
function authAttach(req,res,next){ try{ const sid=parseCookies(req.headers.cookie||'').sid; const s=sid&&sessions.get(sid); if(s) req.user={ username:s.username, isAdmin:!!s.isAdmin }; }catch{} next(); }
function requireAuth(req,res,next){ if(!req.user) return res.status(401).json({ error:'unauthorized' }); next(); }
function requireAdmin(req,res,next){ if(!req.user||!req.user.isAdmin) return res.status(403).json({ error:'forbidden' }); next(); }

// Auth routes
app.post('/auth/login', async (req,res)=>{ try{ const {username,password}=req.body||{}; if(dbPool){ const u=await dbAgentGet(username); if(!u||u.disabled) return res.status(401).json({ error:'Invalid credentials' }); if(!u.password_hash && process.env.ADMIN_DEFAULT_PASSWORD && password===process.env.ADMIN_DEFAULT_PASSWORD){ await dbAgentSetPassword(username,password); u.password_hash='set'; }
  const ok = verifyPassword(password, { hash: u.password_hash, salt: u.password_salt, iter: u.password_iter }); if(!ok) return res.status(401).json({ error:'Invalid credentials' }); setSession(res,{ username:u.username, isAdmin:!!u.is_admin }); return res.json({ ok:true, user:{ username:u.username, isAdmin:!!u.is_admin } }); }
  const users=loadUsers(); const u=users.find(x=>x.username===username); if(!u||!verifyPassword(password,u.password)) return res.status(401).json({ error:'Invalid credentials' }); setSession(res,u); res.json({ ok:true, user:{ username:u.username, isAdmin:!!u.isAdmin } }); }catch(e){ res.status(500).json({ error:String(e&&e.message||e) }); } });
app.post('/auth/logout', (req,res)=>{ clearSession(req,res); res.json({ ok:true }); });
app.get('/auth/me', (req,res)=>{ if(!req.user) return res.status(401).json({ error:'unauthorized' }); res.json({ user:req.user }); });

// Users admin APIs
app.get('/api/users', requireAdmin, async (req,res)=>{ if(dbPool){ const list=await dbAgentList(); return res.json({ users: list.map(u=>({ username:u.username, isAdmin:!!u.is_admin, disabled:!!u.disabled })) }); } res.json({ users: loadUsers().map(u=>({ username:u.username, isAdmin:!!u.isAdmin })) }); });
app.post('/api/users', requireAdmin, async (req,res)=>{ const {username,password,isAdmin}=req.body||{}; if(!username||!password) return res.status(400).json({ error:'username and password required' }); try{ if(dbPool){ const exist=await dbAgentGet(username); if(exist) return res.status(400).json({ error:'User exists' }); await dbAgentCreate(username,password,!!isAdmin); return res.json({ ok:true }); } const users=loadUsers(); if(users.find(u=>u.username===username)) return res.status(400).json({ error:'User exists' }); users.push({ username, isAdmin:!!isAdmin, password: hashPassword(password) }); saveUsers(users); res.json({ ok:true }); }catch(e){ res.status(500).json({ error:String(e&&e.message||e) }); } });
app.delete('/api/users/:username', requireAdmin, async (req,res)=>{ const uname=req.params.username; try{ if(dbPool){ await dbAgentDelete(uname); return res.json({ ok:true }); } let users=loadUsers(); if(!users.find(u=>u.username===uname)) return res.status(404).json({ error:'Not found' }); users=users.filter(u=>u.username!==uname); saveUsers(users); res.json({ ok:true }); }catch(e){ res.status(500).json({ error:String(e&&e.message||e) }); } });
app.post('/api/users/:username/password', requireAdmin, async (req,res)=>{ const uname=req.params.username; const {password}=req.body||{}; if(!password) return res.status(400).json({ error:'password required' }); try{ if(dbPool){ await dbAgentSetPassword(uname,password); return res.json({ ok:true }); } const users=loadUsers(); const u=users.find(x=>x.username===uname); if(!u) return res.status(404).json({ error:'Not found' }); u.password = hashPassword(password); saveUsers(users); res.json({ ok:true }); }catch(e){ res.status(500).json({ error:String(e&&e.message||e) }); } });

// Admin settings hub and assets
app.get('/admin', requireAdmin, (req,res)=> res.sendFile(path.join(__dirname,'public','settings.html')));
// Twilio integration page (existing)
app.get('/admin/twilio', requireAdmin, (req,res)=> res.sendFile(path.join(__dirname,'admin.html')));
app.get('/admin.html', requireAdmin, (req,res)=> res.sendFile(path.join(__dirname,'admin.html')));
app.get('/admin.css', (req,res)=> res.sendFile(path.join(__dirname,'admin.css')));
app.get('/admin.js', (req,res)=> res.sendFile(path.join(__dirname,'admin.js')));
// Users management static
app.get('/admin/users', requireAdmin, (req,res)=> res.sendFile(path.join(__dirname,'public','admin-users.html')));
app.get('/admin-users.js', (req,res)=> res.sendFile(path.join(__dirname,'public','admin-users.js')));
// Login static
app.get('/login', (req,res)=> res.sendFile(path.join(__dirname,'public','login.html')));
app.get('/login.html', (req,res)=> res.sendFile(path.join(__dirname,'public','login.html')));
app.get('/app-logs.html', (req,res)=>{ if(!req.user) return res.redirect('/login.html'); res.sendFile(path.join(__dirname,'public','app-logs.html')); });
// Logs viewer assets
app.get('/logs', (req,res)=> res.sendFile(path.join(__dirname,'logs.html')));
app.get('/logs.css', (req,res)=> res.sendFile(path.join(__dirname,'logs.css')));
app.get('/logs.js', (req,res)=> res.sendFile(path.join(__dirname,'logs.js')));

// Require auth for app shell and reports
app.get('/', (req,res)=>{ if(!req.user) return res.redirect('/login.html'); res.sendFile(path.join(__dirname,'public','index.html')); });
app.get('/index.html', (req,res)=>{ if(!req.user) return res.redirect('/login.html'); res.sendFile(path.join(__dirname,'public','index.html')); });
app.get('/reports.html', (req,res)=>{ if(!req.user) return res.redirect('/login.html'); res.sendFile(path.join(__dirname,'public','reports.html')); });
// Quiet favicon requests (avoid 404 noise in console)
app.get('/favicon.ico', (req,res)=>{ res.status(204).end(); });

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

// Simple DB health check (useful on Render)
app.get('/debug/db', async (req, res) => {
  try {
    if (supa) return res.json({ ok:true, mode:'supabase' });
    if (!dbPool) return res.status(503).json({ ok:false, error:'DB not initialized (missing SUPABASE_* or DATABASE_URL?)' });
    const r = await dbQuery('select now() as now', []);
    return res.json({ ok:true, mode:'pg', now: (r && r.rows && r.rows[0] && r.rows[0].now) || null });
  } catch (e) {
    return res.status(500).json({ ok:false, error: e && e.message ? e.message : String(e) });
  }
});

app.get('/debug/app-logs/data', requireAuth, (req, res) => {
  res.json({ logs: appLogs });
});

// One-time admin bootstrap endpoint: requires token=ADMIN_DEFAULT_PASSWORD
app.post('/debug/seed-admin', async (req, res) => {
  try {
    const def = process.env.ADMIN_DEFAULT_PASSWORD || '';
    const tok = (req.body && req.body.token) || (req.query && req.query.token) || '';
    if (!def) return res.status(400).json({ ok:false, error:'ADMIN_DEFAULT_PASSWORD not set' });
    if (tok !== def) return res.status(403).json({ ok:false, error:'forbidden' });
    await seedAdminPasswordIfNeeded();
    return res.json({ ok:true });
  } catch (e) { return res.status(500).json({ ok:false, error: e && e.message ? e.message : String(e) }); }
});

// Endpoint to generate a Twilio Access Token for the client
app.get('/token', async (req, res) => {
  try {
    // Agent identity support: use ?agent= query, fallback to env or default
    const identityRaw = (req.query && req.query.agent) || '';
    const identity = String(identityRaw || 'browser_phone_user');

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
    addAppLog('info','token','generated',{ identity, appSid: process.env.TWIML_APP_SID, fromCount: fromNumbers.length });
    res.json({ token: jwt, identity, appSid: process.env.TWIML_APP_SID, fromNumbers });
  } catch (err) {
    console.error('Error creating token:', err && err.stack ? err.stack : err);
    addAppLog('error','token','generation failed', err && err.message ? err.message : err);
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
  // Extract From early so logging doesn't reference an uninitialized variable
  const from = req.body && req.body.From ? String(req.body.From) : '';
  addAppLog('info','voice','twiml request',{ to, from, direction: req.body && req.body.Direction, parentCallSid: req.body && req.body.CallSid });

  // Record parent call SID by identity for force-hangup fallback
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
      // DB: seed inbound row (will be updated on status callbacks)
      upsertCallRow({ callSid: parentCallSid, direction: 'inbound', status: 'ringing', from: ev.from, to: ev.to, timestamp: new Date() });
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
    inboundDial.client({}, DEFAULT_AGENT_IDENTITY);
    const logEntry = { type: 'Inbound', from: from, time: new Date().toLocaleTimeString() };
    callLog.unshift(logEntry);
    io.emit('update-log', callLog);
    res.type('text/xml');
    return res.send(response.toString());
  }

  const agentParam = (req.body && req.body.Agent) ? String(req.body.Agent) : null;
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
      const ev = addEvent(dest, { type: 'call', direction: 'outbound', status: 'initiated', from: callerIdForOutbound ? normalizeNumber(callerIdForOutbound) : normalizeNumber(process.env.TWILIO_PHONE_NUMBER), to: dest, agent: agentParam || identityMatch || null });
      if (parentCallSid) parentSidIndex.set(parentCallSid, { number: dest, event: ev });
      // DB: seed outbound row as soon as TwiML is requested
      try { if (parentCallSid) upsertCallRow({ callSid: parentCallSid, direction: 'outbound', status: 'initiated', from: ev.from, to: ev.to, agent: ev.agent, timestamp: new Date() }); } catch (e) { console.warn('[db] outbound seed error', e && e.message ? e.message : e); }
      emitConversations();
      // Legacy sidebar log
      const logEntry = { type: 'Outbound', to, time: new Date().toLocaleTimeString() };
      callLog.unshift(logEntry);
      io.emit('update-log', callLog);
    } else {
      // Dial a client identity (callbacks already attached at <Dial>)
      dial.client({}, to);
      // Create visible event for client identity
      addEvent(`client:${to}`, { type: 'call', direction: 'outbound', status: 'initiated', from: from || 'client:browser_phone_user', to: `client:${to}`, agent: agentParam || identityMatch || null });
      // DB: seed client->client call row if we have a parent sid
      try { if (parentCallSid) upsertCallRow({ callSid: parentCallSid, direction: 'outbound', status: 'initiated', from: from || null, to: `client:${to}`, agent: agentParam || identityMatch || null, timestamp: new Date() }); } catch (e) { console.warn('[db] outbound-client seed error', e && e.message ? e.message : e); }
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
  addAppLog('info','voice','twiml response sent',{ to, from, parentCallSid, direction: agentParam ? 'outbound' : 'inbound' });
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
    addAppLog('info','call-status','update',{ postedTo, resolvedNumber: number, status, childSid, parentSid, durationSec });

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

      // DB upsert for this call (prefer childSid when present)
      const sidForDb = childSid || parentSid;
      try {
        if (sidForDb) {
          upsertCallRow({
            callSid: sidForDb,
            timestamp: new Date(),
            direction: (entry.event && entry.event.direction) || null,
            status,
            from: entry.event && entry.event.from || null,
            to: entry.event && entry.event.to || null,
            durationSec,
            agent: entry.event && entry.event.agent || null,
            answeredBy: entry.event && entry.event.answeredBy || null,
          });
        }
      } catch (e) { console.warn('[db] call-status upsert error', e && e.message ? e.message : e); }

      try {
        const payload = {
          callSid: childSid || parentSid || null,
          status,
          direction: entry.event && entry.event.direction || null,
          from: entry.event && entry.event.from || null,
          to: entry.event && entry.event.to || null,
        };
        io.emit('call-status:update', payload);
      } catch (e) {
        console.warn('[socket] call-status emit error', e && e.message ? e.message : e);
      }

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
    addAppLog('error','call-status','handler error', e && e.message ? e.message : e);
  }
  res.type('text/plain').send('OK');
}
app.post('/call-status', handleCallStatus);
app.get('/call-status', handleCallStatus);

// Messaging: send SMS
app.post('/messages/send', async (req, res) => {
  try {
    if (!restClient) {
      addAppLog('error','messages','rest client missing',{});
      return res.status(500).json({ error: 'Twilio REST not initialized' });
    }
    const to = (req.body && req.body.to) ? req.body.to : '';
    const body = String((req.body && req.body.body) || '').slice(0, 1600);
    if (!to || !body) return res.status(400).json({ error: 'Missing to or body' });

    const config = await readConfig();
    const allowedFrom = config.selectedNumbers || [];
    const agentUser = (req.user && req.user.username) || (req.body && req.body.agent) || null;

    const opts = { to, body };
    const requestedFrom = req.body && req.body.from ? normalizeNumber(req.body.from) : null;
    if (process.env.TWILIO_MESSAGING_SERVICE_SID) {
      opts.messagingServiceSid = process.env.TWILIO_MESSAGING_SERVICE_SID;
    } else {
      opts.from = (requestedFrom && allowedFrom.includes(requestedFrom)) ? requestedFrom : (allowedFrom[0] || process.env.TWILIO_PHONE_NUMBER);
    }
    const msg = await restClient.messages.create(opts);
    addEvent(to, { type: 'sms', direction: 'outbound', body, sid: msg.sid, from: opts.from || 'MSID', to: normalizeNumber(to), agent: agentUser || undefined });
    addAppLog('info','messages','outbound send',{ to, from: opts.from || null, agent: agentUser || null, sid: msg.sid, status: msg && msg.status });
    emitConversations();
    // Persist to Supabase (if configured)
    try {
      if (supa) {
        const rec = {
          timestamp: new Date(),
          direction: 'outbound',
          from_number: opts.from || null,
          to_number: normalizeNumber(to),
          body,
          status: msg && msg.status || 'sent',
          message_sid: msg && msg.sid || null,
        };
        if (agentUser) rec.agent = agentUser;
        const { error } = await supa.from('messages').upsert(rec, { onConflict: 'message_sid' });
        if (error) console.warn('[db] messages.send supa error', error.message||error);
      }
    } catch (e) { console.warn('[db] messages.send persist error', e && e.message ? e.message : e); }
    res.json({ ok: true, sid: msg.sid });
  } catch (e) {
    console.error('[messages/send] error', e);
    addAppLog('error','messages','send error', e && e.message ? e.message : e);
    res.status(500).json({ error: e && e.message ? e.message : String(e) });
  }
});

// Messaging webhook for inbound SMS
app.post('/sms/incoming', async (req, res) => {
  try {
    const from = req.body && req.body.From ? req.body.From : '';
    const body = (req.body && req.body.Body) || '';
    if (from) {
      addEvent(from, { type: 'sms', direction: 'inbound', body, from: normalizeNumber(from), to: normalizeNumber(req.body.To || '') });
      emitConversations();
      addAppLog('info','messages','inbound receive',{ from: normalizeNumber(from), to: normalizeNumber(req.body && req.body.To || ''), bodyLength: body.length });
    }
    // Persist inbound message
    try {
      if (supa) {
        const rec = {
          timestamp: new Date(),
          direction: 'inbound',
          from_number: normalizeNumber(from),
          to_number: normalizeNumber(req.body && (req.body.To||'')),
          body,
          status: (req.body && req.body.SmsStatus) || 'received',
          message_sid: (req.body && req.body.MessageSid) || null,
        };
        const { error } = await supa.from('messages').upsert(rec, { onConflict: 'message_sid' });
        if (error) console.warn('[db] sms.incoming supa error', error.message || error);
      }
    } catch (e) {
      console.warn('[db] sms.incoming persist error', e && e.message ? e.message : e);
    }
    const r = new twiml.MessagingResponse();
    r.message('Received');
    res.type('text/xml').send(r.toString());
  } catch (e) {
    console.error('[sms/incoming] error', e);
    addAppLog('error','messages','inbound error', e && e.message ? e.message : e);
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
    addAppLog('info','recording','status',{ callSid, recordingSid, durationSec, recStatus });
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
            // DB upsert even if we didn't have entry earlier
            try {
              const dir = (c && typeof c.direction === 'string' && c.direction.toLowerCase().includes('inbound')) ? 'inbound' : 'outbound';
              const sidForDb = (c && c.parentCallSid) ? c.parentCallSid : callSid;
              upsertCallRow({
                callSid: sidForDb,
                direction: dir,
                status: (recStatus || 'completed'),
                from: c && c.from ? normalizeNumber(c.from) : ev.from || null,
                to: c && c.to ? normalizeNumber(c.to) : ev.to || null,
                durationSec,
                recordingSid,
                recordingUrl,
              });
            } catch (e) { console.warn('[db] recording-status fetch-fallback upsert error', e && e.message ? e.message : e); }
          }
        }).catch((e) => console.warn('[recording-status] fetch call fallback failed', e && e.message ? e.message : e));
      }
    } else if (entry.event) {
      entry.event.recordingSid = recordingSid;
      entry.event.recordingUrl = recordingUrl; // we will proxy by sid
      if (durationSec !== undefined) entry.event.durationSec = durationSec;
      if (recStatus === 'completed') entry.event.status = 'completed';
      emitConversations();
      // DB update
      try {
        upsertCallRow({ callSid, recordingSid, recordingUrl, durationSec, status: recStatus || 'completed' });
      } catch (e) { console.warn('[db] recording-status error', e && e.message ? e.message : e); }
    }
  } catch (e) {
    console.warn('[recording-status] error', e);
    addAppLog('error','recording','handler error', e && e.message ? e.message : e);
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

// Agent answered hook: client reports who answered an inbound call by CallSid
app.post('/calls/answered', (req, res) => {
  try {
    const callSid = req.body && req.body.callSid;
    const agent = req.body && (req.body.agent || req.body.identity);
    if (!callSid || !agent) return res.status(400).json({ error: 'Missing callSid or agent' });
    let entry = callSidIndex.get(callSid) || parentSidIndex.get(callSid);
    if (entry && entry.event) {
      entry.event.answeredBy = String(agent);
      emitConversations();
      try { upsertCallRow({ callSid, answeredBy: String(agent) }); } catch {}
      return res.json({ ok: true });
    }
    // Best-effort: if not found yet, store a placeholder mapping to apply later via recording/status
    callSidIndex.set(callSid, { number: null, event: { answeredBy: String(agent) } });
    try { upsertCallRow({ callSid, answeredBy: String(agent) }); } catch {}
    return res.json({ ok: true, deferred: true });
  } catch (e) {
    console.error('[calls/answered] error', e);
    return res.status(500).json({ error: e && e.message ? e.message : String(e) });
  }
});

// Conversations API
app.get('/conversations', async (req, res) => {
  try { const list = await summarizeConversations(); res.json({ conversations: list }); } catch (e) { res.json({ conversations: [] }); }
});

app.get('/conversations/:number', async (req, res) => {
  try {
    const num = normalizeNumber(req.params.number);
    if (supa) {
      const messageQuery = supa
        .from('messages')
        .select('timestamp, from_number, to_number, body, direction, agent, username')
        .or(`from_number.eq.${num},to_number.eq.${num}`)
        .order('timestamp', { ascending: true })
        .limit(2000);
      const callSelect = 'timestamp, from_number, to_number, status, direction, duration_sec, recording_sid, recording_url, call_sid, agent, answered_by, agent_username, answered_by_username, answered_username, username';
      let [mRes, cRes] = await Promise.all([
        messageQuery,
        supa
          .from('calls')
          .select(callSelect)
          .or(`from_number.eq.${num},to_number.eq.${num}`)
          .order('timestamp', { ascending: true })
          .limit(2000),
      ]);

      if (mRes.error && mRes.error.message && /column/i.test(mRes.error.message || '')) {
        console.warn('[conv] messages select fallback', mRes.error.message);
        mRes = await supa
          .from('messages')
          .select('timestamp, from_number, to_number, body, direction, agent')
          .or(`from_number.eq.${num},to_number.eq.${num}`)
          .order('timestamp', { ascending: true })
          .limit(2000);
      }
      if (cRes.error && cRes.error.message && /column/i.test(cRes.error.message || '')) {
        console.warn('[conv] calls select fallback', cRes.error.message);
        cRes = await supa
          .from('calls')
          .select('timestamp, from_number, to_number, status, direction, duration_sec, recording_sid, recording_url, call_sid, agent, answered_by')
          .or(`from_number.eq.${num},to_number.eq.${num}`)
          .order('timestamp', { ascending: true })
          .limit(2000);
      }
      const events = [];
      if (!mRes.error && Array.isArray(mRes.data)){
        for (const m of mRes.data){
          const agentName = m.agent || m.username || null;
          events.push({ type:'sms', timestamp: m.timestamp, direction: (normalizeNumber(m.from_number)===num ? 'inbound' : 'outbound'), body: m.body, from: normalizeNumber(m.from_number||''), to: normalizeNumber(m.to_number||''), agent: agentName });
        }
      }
      if (!cRes.error && Array.isArray(cRes.data)){
        for (const c of cRes.data){
          const agentName = c.agent || c.agent_username || c.username || null;
          const answeredName = c.answered_by || c.answered_by_username || c.answered_username || null;
          events.push({ type:'call', timestamp: c.timestamp, direction: (normalizeNumber(c.from_number)===num ? 'inbound' : 'outbound'), status: c.status, durationSec: c.duration_sec||null, from: normalizeNumber(c.from_number||''), to: normalizeNumber(c.to_number||''), recordingSid: c.recording_sid||null, recordingUrl: c.recording_url||null, callSid: c.call_sid||null, agent: agentName, answeredBy: answeredName });
        }
      }
      // Merge in-memory events to ensure SMS and recent activity always surface
      const memoryConv = getConversation(num);
      if (memoryConv && Array.isArray(memoryConv.events)){
        const seen = new Set();
        for (const ev of events){
          const key = ev.callSid ? `call:${ev.callSid}` : `${ev.type}:${ev.timestamp || ''}:${ev.body || ''}:${ev.direction || ''}`;
          seen.add(key);
        }
        for (const ev of memoryConv.events){
          if (!ev) continue;
          const key = ev.callSid ? `call:${ev.callSid}` : `${ev.type}:${ev.timestamp || ''}:${ev.body || ''}:${ev.direction || ''}`;
          if (seen.has(key)) continue;
          seen.add(key);
          events.push({
            type: ev.type || 'event',
            timestamp: ev.timestamp || null,
            direction: ev.direction || null,
            status: ev.status || null,
            body: ev.body || null,
            from: ev.from || null,
            to: ev.to || null,
            durationSec: typeof ev.durationSec === 'number' ? ev.durationSec : null,
            recordingSid: ev.recordingSid || null,
            recordingUrl: ev.recordingUrl || null,
            callSid: ev.callSid || null,
            agent: ev.agent || null,
            answeredBy: ev.answeredBy || null,
          });
        }
      }
      events.sort((a,b)=> String(a.timestamp||'').localeCompare(String(b.timestamp||'')));
      return res.json({ number: num, events });
    }
    // Fallback: memory
    const conv = getConversation(num);
    res.json({ number: conv.number, events: conv.events });
  } catch (e) {
    res.json({ number: req.params.number, events: [] });
  }
});

// Recents API
app.get('/recents', (req, res) => {
  res.json({ recents });
});

// Call Reports API: returns flattened list of call events with optional filters
// Query params:
// - start: ISO date or YYYY-MM-DD (inclusive)
// - end: ISO date or YYYY-MM-DD (inclusive)
// - dir: inbound|outbound (optional)
// - status: e.g., answered|completed|no-answer|busy|failed (optional; case-insensitive)
// - q: search string found in from/to (optional)
app.get('/reports/calls', requireAuth, async (req, res) => {
  try {
    res.set('Cache-Control','no-store');
    const startQ = req.query.start ? new Date(String(req.query.start)) : null;
    const endQ = req.query.end ? new Date(String(req.query.end)) : null;
    const dirQ = req.query.dir ? String(req.query.dir).toLowerCase() : '';
    const statusQ = req.query.status ? String(req.query.status).toLowerCase() : '';
    const q = req.query.q ? String(req.query.q).toLowerCase() : '';

    if (supa) {
      // alias syntax: alias:column
      let qbuilder = supa.from('calls').select('timestamp, from:from_number, to:to_number, type:direction, status, agent, answeredBy:answered_by, durationSec:duration_sec, callSid:call_sid');
      if (startQ) qbuilder = qbuilder.gte('timestamp', startQ.toISOString());
      if (endQ) qbuilder = qbuilder.lte('timestamp', endQ.toISOString());
      if (dirQ) qbuilder = qbuilder.eq('direction', dirQ);
      if (statusQ) qbuilder = qbuilder.eq('status', statusQ);
      if (q) qbuilder = qbuilder.or(`from_number.ilike.%${q}%,to_number.ilike.%${q}%`);
      const { data, error } = await qbuilder.order('timestamp', { ascending: false }).limit(1000);
      if (error) { console.warn('[reports] supa error', error.message||error); return res.json({ rows: [] }); }
      return res.json({ rows: data || [] });
    } else if (dbPool) {
      const where = [];
      const vals = [];
      if (startQ) { vals.push(startQ.toISOString()); where.push(`timestamp >= $${vals.length}`); }
      if (endQ) { vals.push(endQ.toISOString()); where.push(`timestamp <= $${vals.length}`); }
      if (dirQ) { vals.push(dirQ); where.push(`lower(direction) = $${vals.length}`); }
      if (statusQ) { vals.push(statusQ); where.push(`lower(status) = $${vals.length}`); }
      if (q) { vals.push(`%${q}%`); where.push(`(lower(from_number) like $${vals.length} or lower(to_number) like $${vals.length})`); }
      const sql = `select 
                     timestamp,
                     to_char(timestamp at time zone 'UTC','YYYY-MM-DD') as date,
                     to_char(timestamp at time zone 'UTC','HH24:MI:SS') as time,
                     from_number as from,
                     to_number as to,
                     direction as type,
                     status,
                     agent,
                     answered_by as "answeredBy",
                     duration_sec as "durationSec",
                     call_sid as "callSid"
                   from public.calls ${where.length? 'where '+where.join(' and '): ''}
                   order by timestamp desc
                   limit 1000`;
      const r = await dbQuery(sql, vals);
      return res.json({ rows: r && r.rows ? r.rows : [] });
    }

    // Fallback to in-memory when DB not configured
    const rows = [];
    const seen = new Set();
    try {
      for (const rec of callRecords) {
        if (!rec || !rec.callSid) continue;
        const ts = rec.timestamp ? new Date(rec.timestamp) : null;
        const date = ts ? ts.toISOString().slice(0,10) : null;
        const time = ts ? ts.toISOString().slice(11,19) : null;
        const dirVal = rec.direction || null;
        const statusVal = rec.status || null;
        const fromVal = rec.from || null;
        const toVal = rec.to || null;
        if (startQ && ts && ts < startQ) continue;
        if (endQ && ts && ts > endQ) continue;
        if (dirQ && String(dirVal || '').toLowerCase() !== dirQ) continue;
        if (statusQ && String(statusVal || '').toLowerCase() !== statusQ) continue;
        if (q) {
          const fStr = String(fromVal || '').toLowerCase();
          const tStr = String(toVal || '').toLowerCase();
          if (!fStr.includes(q) && !tStr.includes(q)) continue;
        }
        rows.push({
          timestamp: rec.timestamp || null,
          date,
          time,
          from: fromVal,
          to: toVal,
          type: dirVal,
          status: statusVal,
          agent: rec.agent || null,
          answeredBy: rec.answeredBy || null,
          durationSec: typeof rec.durationSec === 'number' ? rec.durationSec : null,
          callSid: rec.callSid,
        });
        seen.add(rec.callSid);
      }
    } catch (e) {
      console.warn('[reports] local records error', e && e.message ? e.message : e);
    }
    for (const conv of conversations.values()) {
      for (const ev of (conv.events || [])) {
        if (ev && ev.type === 'call') {
          const ts = ev.timestamp ? new Date(ev.timestamp) : null;
          if (startQ && ts && ts < startQ) continue;
          if (endQ && ts && ts > endQ) continue;
          if (dirQ && String(ev.direction || '').toLowerCase() !== dirQ) continue;
          const st = String(ev.status || '').toLowerCase();
          if (statusQ && st !== statusQ) continue;
          const from = ev.from || '';
          const to = ev.to || '';
          if (q && !String(from).toLowerCase().includes(q) && !String(to).toLowerCase().includes(q)) continue;
          const sidKey = ev.callSid || `${from}-${to}-${ev.timestamp || ''}`;
          if (ev.callSid && seen.has(ev.callSid)) continue;
          rows.push({
            timestamp: ev.timestamp || null,
            date: ts ? ts.toISOString().slice(0, 10) : null,
            time: ts ? ts.toISOString().slice(11, 19) : null,
            from,
            to,
            type: ev.direction || null,
            status: ev.status || null,
            agent: ev.agent || null,
            answeredBy: ev.answeredBy || null,
            durationSec: typeof ev.durationSec === 'number' ? ev.durationSec : null,
            callSid: ev.callSid || sidKey,
          });
          if (ev.callSid) seen.add(ev.callSid);
        }
      }
    }
    rows.sort((a,b) => String(b.timestamp || '').localeCompare(String(a.timestamp || '')));
    res.json({ rows });
  } catch (e) {
    console.error('[reports/calls] error', e);
    res.status(500).json({ error: e && e.message ? e.message : String(e) });
  }
});

// Admin API: list phone numbers
app.get('/api/numbers', requireAdmin, async (req,res) => {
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
app.post('/api/numbers/configure', requireAdmin, async (req,res) => {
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
app.get('/admin/numbers/available', requireAdmin, async (req, res) => {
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

app.get('/admin/numbers/selected', requireAdmin, async (req, res) => {
  const config = await readConfig();
  res.json(config.selectedNumbers || []);
});

app.post('/admin/numbers/selected', requireAdmin, async (req, res) => {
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
    addAppLog('info','hangup','force hangup request',{ sid, identity });
    const call = await restClient.calls(sid).update({ status: 'completed' });
    // Best-effort cleanup
    if (identity) activeCallsByIdentity.delete(identity);
    addAppLog('info','hangup','force hangup success',{ sid: call.sid, status: call.status });
    return res.json({ ok: true, sid: call.sid, status: call.status });
  } catch (e) {
    console.error('[hangup] Error force-ending call:', e && e.message ? e.message : e);
    addAppLog('error','hangup','force hangup error', e && e.message ? e.message : e);
    return res.status(500).json({ error: 'Failed to hang up call', detail: e && e.message ? e.message : String(e) });
  }
});

// Real-time updates with Socket.io
io.on('connection', async (socket) => {
  console.log('A user connected');
  addAppLog('info','socket','client connected',{ socketId: socket.id, ip: socket.handshake && socket.handshake.address });
  socket.emit('update-log', callLog); // Send current log to the new user
  try {
    const list = await summarizeConversations();
    socket.emit('conversations:all', list);
  } catch (e) {
    addAppLog('error','socket','summarize conversations failed', e && e.message ? e.message : e);
  }
  try { socket.emit('logs:init', appLogs); } catch (_) {}
  socket.on('client:log', (entry) => {
    try {
      if (!entry) return;
      const level = entry.level || 'info';
      const message = entry.event || entry.message || 'client-log';
      addAppLog(level, 'client', message, entry.detail || entry);
    } catch (e) {
      console.warn('[socket] client log error', e && e.message ? e.message : e);
    }
  });
  socket.on('disconnect', (reason) => {
    console.log('User disconnected');
    addAppLog('info','socket','client disconnected',{ socketId: socket.id, reason });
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

const PORT = process.env.PORT ? parseInt(process.env.PORT, 10) : 3000;

async function startServer() {
  try {
    await supaReady;
    await dbReady;
    try {
      if (dbPool || supa) {
        await seedAdminPasswordIfNeeded();
      }
    } catch (e) {
      console.warn('[auth] seed admin password deferred error', e && e.message ? e.message : e);
      addAppLog('warn','startup','seed admin password error', e && e.message ? e.message : e);
    }
    server.listen(PORT, () => console.log(`Server running on port ${PORT}`));
    addAppLog('info','startup','server listening', { port: PORT, supa: !!supa, dbPool: !!dbPool });
  } catch (e) {
    console.error('[startServer] fatal init error', e && e.message ? e.message : e);
    addAppLog('error','startup','fatal init error', e && e.message ? e.message : e);
    process.exit(1);
  }
}

startServer();
