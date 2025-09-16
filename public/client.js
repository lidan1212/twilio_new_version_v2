console.log('[client] script loaded');
// Agent identity from session
let AGENT_ID = null;

// Core UI refs
const statusDiv = document.getElementById('status');
const callBtn = document.getElementById('call-btn') || { disabled: true, addEventListener: ()=>{}, click: ()=>{} };
const hangupBtn = document.getElementById('hangup-btn') || { disabled: true, addEventListener: ()=>{}, click: ()=>{} };
const phoneNumberInput = document.getElementById('phone-number');
const conversationListEl = document.getElementById('conversation-list');
const searchInput = document.getElementById('search-input');
const selectedNumberEl = document.getElementById('selected-number');
const threadEl = document.getElementById('thread');
const headerCallBtn = document.getElementById('header-call-btn');
const messageInput = document.getElementById('message-input');
const sendMessageBtn = document.getElementById('send-message-btn');
const dialInput = document.getElementById('dial-input');
const dialCallBtn = document.getElementById('dial-call-btn');
const dialSmsBtn = document.getElementById('dial-sms-btn');
const fromSelect = document.getElementById('from-select');
const logoutBtn = document.getElementById('logout-btn');

// Unified modal refs
const callModalOverlay = document.getElementById('call-modal-overlay');
const callModalTitle = document.getElementById('call-modal-title');
const callPartyLine = document.getElementById('call-party-line');
const callStateLine = document.getElementById('call-state-line');
const queueList = document.getElementById('queue-list');
const callModalClose = document.getElementById('call-modal-close');
const callModalMinimize = document.getElementById('call-modal-minimize');
const callMinimized = document.getElementById('call-minimized');
const modalAnswerBtn = document.getElementById('answer-btn');
const modalRejectBtn = document.getElementById('reject-btn');
const modalMuteBtn = document.getElementById('mute-btn');
const modalHangupBtn = document.getElementById('hangup-btn-modal');

// State
let device;
let activeConnection;
let currentIdentity = null;
let callActive = false;
let callPhase = 'Idle';
let cachedToken = null;
let conversations = [];
let selectedNumber = null;
let socket = null;
let incomingQueue = [];
let isMuted = false;
let modalMinimized = true; // start minimized to avoid blocking UI
let callStartTs = null;
let callTimer = null;
let lastEndedCall = { peer: '', duration: '', timestamp: '', wasActive: false, phase: '' };
let callPeer = null; // who we are on a call with (for flyout status)

const clientLogQueue = [];
function logClient(event, detail = {}, level = 'info'){
  try { console.log('[client-log]', event, detail); } catch(_){ }
  const entry = {
    ts: new Date().toISOString(),
    event,
    detail,
    level,
  };
  if (clientLogQueue.length > 500) clientLogQueue.shift();
  clientLogQueue.push(entry);
  flushClientLogs();
}

function flushClientLogs(){
  try {
    if (socket && socket.connected && clientLogQueue.length){
      while (clientLogQueue.length){
        const entry = clientLogQueue.shift();
        try { socket.emit('client:log', entry); } catch(_){ }
      }
    }
  } catch(_){ }
}

window.addEventListener('error', (ev) => {
  logClient('window:error', { message: ev.message, filename: ev.filename, lineno: ev.lineno, stack: ev.error && ev.error.stack }, 'error');
});

window.addEventListener('unhandledrejection', (ev) => {
  const reason = ev.reason || {};
  logClient('unhandledrejection', { message: reason.message || String(reason), stack: reason.stack || null }, 'error');
});

function startCallTimer(){
  try{
    if(callTimer) clearInterval(callTimer);
    callTimer = setInterval(()=>{
      try{
        // Update the flyout keypad status if available
        if (typeof window !== 'undefined' && typeof window._renderFlyoutDialerState === 'function') {
          window._renderFlyoutDialerState();
        }
        // Update the modal status as well
        if (typeof renderCallModal === 'function') {
          renderCallModal();
        }
      }catch(_){ }
    }, 1000);
  }catch(_){ }
}
function stopCallTimer(){ try{ if(callTimer){ clearInterval(callTimer); callTimer = null; } }catch(_){} }
function formatDuration(ms){ try{ const totalSec=Math.max(0,Math.floor(ms/1000)); const m=Math.floor(totalSec/60); const s=totalSec%60; return `${String(m).padStart(2,'0')}:${String(s).padStart(2,'0')}`; }catch(_){ return '00:00'; } }

// Utilities
function loadScript(src){ return new Promise((resolve,reject)=>{ const s=document.createElement('script'); s.src=src; s.async=true; s.onload=()=>resolve(); s.onerror=e=>reject(e); document.head.appendChild(s); }); }

function getFriendlyNameForNumber(num){ if(!cachedToken||!Array.isArray(cachedToken.fromNumbers)) return ''; for(const entry of cachedToken.fromNumbers){ const n=typeof entry==='string'?entry:(entry.number||''); const nm=typeof entry==='string'?'':(entry.name||''); if(n===num) return nm||n; } return ''; }

function showCallModal(){ if(callModalOverlay) callModalOverlay.classList.remove('hidden'); }
function hideCallModal(){ if(callModalOverlay) callModalOverlay.classList.add('hidden'); }
  function showMinimized(text){ const el=document.getElementById('call-minimized'); if(!el) return; el.textContent=text||'Call'; el.classList.remove('hidden'); }
  function hideMinimized(){ const el=document.getElementById('call-minimized'); if(!el) return; el.classList.add('hidden'); }

// Socket setup
async function setupSocket(){
  try{
    if(typeof io==='undefined') await loadScript('/socket.io/socket.io.js');
    if(typeof io!=='undefined'){
      logClient('socket:init');
      socket=io();
      socket.on('connect', ()=>{ logClient('socket:connect',{ id: socket.id }); flushClientLogs(); });
      socket.on('disconnect', (reason)=>{ logClient('socket:disconnect',{ reason }); });
      socket.on('connect_error', (err)=>{ logClient('socket:connect_error',{ message: err && err.message ? err.message : err }, 'error'); });
      socket.on('conversations:all',(list)=>{ conversations=list||[]; renderConversationList(); if(selectedNumber && !conversations.find(c=>c.number===selectedNumber)){ selectedNumber=null; if(selectedNumberEl) selectedNumberEl.textContent='Select a conversation'; if(threadEl) threadEl.innerHTML=''; } if(selectedNumber) selectConversation(selectedNumber); });
      socket.on('inbound:ring',(e)=>{
        logClient('socket:inbound-ring', e);
        let found = false;
        for (const item of incomingQueue) {
          if (e.callSid && item.callSid === e.callSid) {
            item.to = e.to;
            item.toFriendly = e.toFriendlyName;
            found = true;
            break;
          }
        }
        if (!found) { incomingQueue.push({ conn:null, from:e.from, to:e.to, toFriendly:e.toFriendlyName, callSid:e.callSid, autoAnswer:false }); }
        renderCallModal();
      });
      socket.on('call-status:update', (payload) => {
        try {
          if (!payload || !payload.status) return;
          const status = String(payload.status || '').toLowerCase();
          logClient('socket:call-status',{ status, payload });
          const endStates = ['completed','disconnected','canceled','failed','busy','no-answer'];
          const currentSid = activeConnection && activeConnection.parameters && (activeConnection.parameters.CallSid || activeConnection.parameters.callSid);
          if (currentSid && payload.callSid && currentSid !== payload.callSid) return;

          if (status === 'ringing') {
            callPhase = 'Ringing';
            try { renderDialerState(); } catch(_){ }
            renderCallModal();
            return;
          }
          if (status === 'answered' || status === 'connected') {
            callPhase = 'Connected';
            if (!callStartTs) {
              callStartTs = Date.now();
              startCallTimer();
            }
            try { renderDialerState(); } catch(_){ }
            renderCallModal();
            return;
          }
          if (!endStates.includes(status)) return;

          if (typeof window._finishCall === 'function') {
            window._finishCall(activeConnection || null);
          } else {
            const prevPeer = callPeer || '';
            const wasActive = !!callActive;
            const prevDuration = callStartTs ? formatDuration(Date.now()-callStartTs) : '';
            callActive = false;
            activeConnection = null;
            callPhase = 'Disconnected';
            stopCallTimer();
            isMuted = false;
            lastEndedCall = { peer: prevPeer, duration: prevDuration, timestamp: new Date().toISOString(), wasActive, phase: status };
            callStartTs = null;
            try { callPeer = null; } catch(_){ }
            try { renderDialerState(); } catch(_){ }
            renderCallModal();
            setTimeout(()=>{ if(!callActive){ callPhase='Idle'; try{ renderDialerState(); }catch(_){ } } }, 3000);
          }
        } catch (err) {
          console.warn('call-status:update handler error', err);
          logClient('socket:call-status-error',{ error: err && err.message ? err.message : err }, 'error');
        }
      });
    }
  } catch(e){
    console.warn('socket setup failed',e);
    logClient('socket:init-failed',{ error: e && e.message ? e.message : e }, 'error');
  }
}

// Token + Device
async function fetchToken(){
  try{
    logClient('fetchToken:start');
    statusDiv.textContent='Fetching token…';
    let qs='';
    try{ const a=(typeof AGENT_ID!=='undefined'&&AGENT_ID)||null; if(a) qs='?agent='+encodeURIComponent(a); }catch(_){}
    const res=await fetch('/token'+qs);
    const raw=await res.text();
    console.log('[client] /token status:',res.status,'body:',raw);
    const data=JSON.parse(raw);
    if(!res.ok) throw new Error(`HTTP ${res.status}: ${(data && (data.error||data.detail))||raw}`);
    if(!data||!data.token) throw new Error('No token in response');
    cachedToken=data;
    currentIdentity=data.identity||currentIdentity;
    if(fromSelect && Array.isArray(data.fromNumbers)){
      fromSelect.innerHTML='';
      data.fromNumbers.forEach(entry=>{
        const num=typeof entry==='string'?entry:(entry.number||'');
        const name=typeof entry==='string'?'':(entry.name||'');
        const opt=document.createElement('option');
        opt.value=num;
        opt.textContent = name?`${name} (${num})`:num;
        fromSelect.appendChild(opt);
      });
    }
    logClient('fetchToken:success',{ identity: data.identity, fromNumbers: data.fromNumbers && data.fromNumbers.length });
    return data;
  }catch(e){
    console.error('[client] fetchToken error:',e);
    logClient('fetchToken:error',{ error: e && e.message ? e.message : e }, 'error');
    statusDiv.textContent='Could not fetch token: '+(e.message||e);
    throw e;
  }
}

async function initializeDevice(){
  try {
    logClient('device:init');
    if(!cachedToken) await fetchToken();
    if(typeof Twilio==='undefined') throw new Error('Twilio SDK failed to load');
    device=new Twilio.Device(cachedToken.token,{ codecPreferences:['opus','pcmu'], logLevel:'debug', allowIncomingWhileBusy: true });

    device.on('registered',()=>{ logClient('device:registered'); statusDiv.textContent='Ready to make calls'; callBtn.disabled=false; callPhase='Idle'; try{ renderDialerState(); }catch(_){} });
    device.on('unregistered',()=>{ logClient('device:unregistered'); statusDiv.textContent='Device unregistered'; callBtn.disabled=true; hangupBtn.disabled=true; callPhase='Disconnected'; try{ renderDialerState(); }catch(_){} });
    device.on('error',(e)=>{ console.error('Twilio.Device Error:',e); logClient('device:error',{ message: e && e.message ? e.message : e }, 'error'); statusDiv.textContent='Error: '+(e&&e.message?e.message:String(e)); try { if (typeof window._finishCall === 'function') window._finishCall(activeConnection || null); } catch(_){} });

    device.on('incoming',(connection)=>{
      logClient('device:incoming',{ from: connection.parameters && (connection.parameters.From||connection.parameters.Caller), to: connection.parameters && (connection.parameters.To||connection.parameters.Called), callSid: connection.parameters && connection.parameters.CallSid });
      const from=(connection.parameters && (connection.parameters.From||connection.parameters.Caller))||'Unknown';
      const toNum=(connection.parameters && (connection.parameters.To||connection.parameters.Called))||'';
      const callSid=connection.parameters && connection.parameters.CallSid;
      let entry = null;
      for(const item of incomingQueue){ if(callSid && item.callSid===callSid){ entry=item; break; } }
      if(!entry){ for(const item of incomingQueue){ if(!item.conn && item.from===from){ entry=item; break; } } }
      if(!entry){ entry = (incomingQueue||[]).find(it => !it.conn && it.autoAnswer); }
      if(entry){ entry.conn = connection; entry.callSid = callSid || entry.callSid; if(toNum && !entry.to) entry.to = toNum; }
      else { entry = { conn: connection, from, to: toNum, callSid, autoAnswer:false }; incomingQueue.push(entry); }

      if (entry.autoAnswer && typeof connection.accept === 'function') {
        try { connection.accept(); } catch(e){ console.error('Auto-answer accept failed', e); }
      }

      lastEndedCall = { peer: '', duration: '', timestamp: '', wasActive: false, phase: '' };

      try {
        if (typeof connection.on === 'function') {
          connection.on('accept', () => {
            callPhase = 'Connected';
            callStartTs = Date.now();
            startCallTimer();
            try{ renderDialerState(); }catch(_){ }
            renderCallModal();
          });
          connection.on('ringing', () => {
            callPhase = 'Ringing';
            renderDialerState();
            renderCallModal();
          });
        }
      } catch(_){}

      try{ openFlyout(); activateTab('queue'); beep(); }catch(_){ }
      renderCallModal();
      try{ renderQueue(); updateBadges(); }catch(_){ }
    });

    const finishCall = (conn=null) => {
      logClient('call:finish',{ wasActive: callActive, phase: callPhase, peer: callPeer, duration: callStartTs ? formatDuration(Date.now()-callStartTs) : '' });
      const wasActive = callActive;
      const prevPhase = callPhase;
      const prevPeer = callPeer;
      const prevDuration = callStartTs ? formatDuration(Date.now() - callStartTs) : '';
      callActive=false;
      activeConnection=null;
      callPhase='Disconnected';
      stopCallTimer();
      callStartTs=null;
      isMuted=false;
      lastEndedCall = { peer: prevPeer || '', duration: prevDuration, timestamp: new Date().toISOString(), wasActive, phase: prevPhase };
      if(conn){
        try{ incomingQueue = (incomingQueue||[]).filter(it=> !(it && it.conn && it.conn===conn)); }catch(_){ }
      }
      try{ callPeer=null; }catch(_){ }
      try{ renderDialerState(); }catch(_){ }
      renderCallModal();
      try{ renderQueue(); updateBadges(); }catch(_){ }
      setTimeout(()=>{ if(!callActive){ callPhase='Idle'; try{ renderDialerState(); }catch(_){ } } }, 3000);
    };
    try { window._finishCall = finishCall; } catch(_){}

    device.on('connect',(connection)=>{
      logClient('call:connect',{ callSid: connection && connection.parameters && (connection.parameters.CallSid || connection.parameters.callSid), status: connection && typeof connection.status === 'function' ? connection.status() : undefined });
      callActive=true; activeConnection=connection; callPhase='Connected';
      try{ const p=connection&&connection.parameters||{}; callPeer = callPeer || p.From || p.Caller || p.To || p.Called || callPeer; }catch(_){ }
      try {
        const p=connection && connection.parameters || {};
        const from = p.From || p.Caller || '';
        const to = p.To || p.Called || '';
        const callSid = p.CallSid || p.callSid || '';
        const looksInbound = /^\+/.test(from) && /^client:/.test(to||'client:');
        if (looksInbound && callSid && typeof AGENT_ID !== 'undefined' && AGENT_ID) {
          fetch('/calls/answered', { method:'POST', headers:{ 'Content-Type':'application/json' }, body: JSON.stringify({ callSid, agent: AGENT_ID }) }).catch(()=>{});
        }
      } catch(_){ }
      try{ renderDialerState(); }catch(_){ }
      renderCallModal();
      try {
        if(typeof connection.on==='function'){
          connection.on('accept', () => {
            logClient('connection:accept',{ callSid: connection && connection.parameters && (connection.parameters.CallSid || connection.parameters.callSid) });
            callPhase='Connected';
            if (!callStartTs) {
              callStartTs = Date.now();
              startCallTimer();
            }
            try{ renderDialerState(); }catch(_){ }
            renderCallModal();
          });
          connection.on('disconnect', () => { logClient('connection:disconnect',{ callSid: connection && connection.parameters && (connection.parameters.CallSid || connection.parameters.callSid) }); finishCall(connection); });
          connection.on('cancel', () => { logClient('connection:cancel',{ callSid: connection && connection.parameters && (connection.parameters.CallSid || connection.parameters.callSid) }); finishCall(connection); });
          connection.on('error', (err) => { logClient('connection:error',{ error: err && err.message ? err.message : err }, 'error'); finishCall(connection); });
        }
      } catch(_){ }
      try {
        if (typeof connection.status === 'function' && connection.status() === 'open') {
          callStartTs = Date.now();
          startCallTimer();
        }
      } catch(_){ }
    });

    device.on('disconnect',()=>{ logClient('device:disconnect',{}); finishCall(); });

    device.register();
  }catch(err){ console.error('[client] init error:',err); statusDiv.textContent='Could not fetch token: '+(err&&err.message?err.message:String(err)); }
}

// Modal rendering
function renderCallModal(){ if(!callModalOverlay) return; if(!callActive && incomingQueue.length===0){ hideCallModal(); hideMinimized(); return; } if(!callActive && incomingQueue.length>0 && !incomingQueue[0].conn){ modalMinimized=true; } if(modalMinimized){ hideCallModal(); showMinimized(callActive?'On call':`${incomingQueue.length} call(s)`); return; } hideMinimized(); showCallModal(); if(callActive && activeConnection){ const who=(activeConnection.parameters && (activeConnection.parameters.To||activeConnection.parameters.From))||selectedNumber||''; const statusText = (callPhase==='Connected' ? 'On call' : callPhase); const extra = callStartTs ? ` — ${formatDuration(Date.now()-callStartTs)}` : ''; callModalTitle.textContent='Active Call'; callPartyLine.textContent = statusText ? `${statusText} with ${who}` : `Call with ${who}`; callStateLine.textContent = (isMuted ? 'Muted' : 'Live') + extra; modalAnswerBtn.classList.add('hidden'); modalRejectBtn.classList.add('hidden'); modalMuteBtn.classList.remove('hidden'); modalHangupBtn.classList.remove('hidden'); modalMuteBtn.classList.toggle('muted', !!isMuted); modalMuteBtn.textContent = isMuted ? 'Unmute' : 'Mute'; } else if (callPhase==='Ringing' || callPhase==='Connecting'){ const who = selectedNumber || callPeer || ''; callModalTitle.textContent = callPhase; callPartyLine.textContent = callPhase === 'Ringing' ? `Ringing ${who}` : `Connecting to ${who}`; callStateLine.textContent = 'Waiting for answer…'; modalAnswerBtn.classList.add('hidden'); modalRejectBtn.classList.add('hidden'); modalMuteBtn.classList.add('hidden'); modalMuteBtn.classList.remove('muted'); modalHangupBtn.classList.remove('hidden'); } else if (!callActive && callPhase==='Disconnected' && lastEndedCall.wasActive){ const who = lastEndedCall.peer || selectedNumber || ''; callModalTitle.textContent='Call Ended'; callPartyLine.textContent = who ? `Call with ${who} ended` : 'Call ended'; callStateLine.textContent = lastEndedCall.duration ? `Duration ${lastEndedCall.duration}` : 'Duration not available'; modalAnswerBtn.classList.add('hidden'); modalRejectBtn.classList.add('hidden'); modalMuteBtn.classList.add('hidden'); modalMuteBtn.classList.remove('muted'); modalHangupBtn.classList.add('hidden'); }else{ callModalTitle.textContent='Incoming Call'; const next=incomingQueue[0]; if(next){ const toName= next.toFriendly || getFriendlyNameForNumber(next.to||''); callPartyLine.textContent = toName ? `From ${next.from} to ${toName}` : `From ${next.from}`; callStateLine.textContent = next.conn ? (incomingQueue.length-1>0?`${incomingQueue.length-1} more waiting`: ''): 'Connecting… Tap pill to reopen'; } if(next && next.conn){ modalAnswerBtn.classList.remove('hidden'); modalRejectBtn.classList.remove('hidden'); } else { modalAnswerBtn.classList.add('hidden'); modalRejectBtn.classList.add('hidden'); } modalMuteBtn.classList.add('hidden'); modalMuteBtn.classList.remove('muted'); modalMuteBtn.textContent='Mute'; modalHangupBtn.classList.add('hidden'); }
  // queue list
  queueList.innerHTML=''; incomingQueue.slice(1).forEach(q=>{ const li=document.createElement('li'); const left=document.createElement('div'); const right=document.createElement('div'); const toName=q.toFriendly || getFriendlyNameForNumber(q.to||''); left.textContent = toName ? `${q.from} → ${toName}` : q.from; const btn=document.createElement('button'); btn.className='secondary'; btn.textContent='Answer'; btn.onclick=()=>{ try{ if(activeConnection && activeConnection.disconnect) activeConnection.disconnect(); }catch(e){} callPhase='Connecting'; try{ callPeer = q && q.from ? q.from : callPeer; }catch(_){ } renderDialerState(); try{ openFlyout(); activateTab('keypad'); }catch(_){ } setTimeout(()=>{ try{ q.conn && q.conn.accept(); activeConnection=q.conn; callActive=true; renderCallModal(); }catch(e){} incomingQueue=incomingQueue.filter(x=>x!==q); renderCallModal(); },300); }; right.appendChild(btn); li.appendChild(left); li.appendChild(right); queueList.appendChild(li); }); }

// Modal controls
if(callModalClose) callModalClose.onclick=()=>{ modalMinimized=true; renderCallModal(); };
if(callModalMinimize) callModalMinimize.onclick=()=>{ modalMinimized=true; renderCallModal(); };
if(callMinimized) callMinimized.onclick=()=>{ modalMinimized=false; renderCallModal(); };
if(callModalOverlay){ callModalOverlay.addEventListener('click',(e)=>{ if(e.target===callModalOverlay){ modalMinimized=true; renderCallModal(); } }); }
document.addEventListener('keydown',(e)=>{ if(e.key==='Escape'){ modalMinimized=true; renderCallModal(); } });
if(modalHangupBtn) modalHangupBtn.onclick=()=>{
  try {
    if (activeConnection && typeof activeConnection.disconnect === 'function') {
      activeConnection.disconnect();
      return;
    }
  } catch(_){ }
  try { if (device && typeof device.disconnectAll === 'function') device.disconnectAll(); } catch(_){ }
};
if(modalMuteBtn) modalMuteBtn.onclick=()=>{ try{ if(activeConnection && typeof activeConnection.mute==='function'){ const next=!isMuted; activeConnection.mute(next); isMuted=next; renderDialerState(); renderCallModal(); } }catch(e){ console.warn('mute failed',e);} };
if(modalAnswerBtn) modalAnswerBtn.onclick=()=>{ const next=incomingQueue[0]; if(!next) return; lastEndedCall = { peer: '', duration: '', timestamp: '', wasActive: false, phase: '' }; callPhase='Connecting'; logClient('call:modal-answer',{ from: next && next.from, to: next && next.to, callSid: next && next.callSid }); try{ if(activeConnection && activeConnection.disconnect) activeConnection.disconnect(); }catch(_){ } try{ callPeer = next && next.from ? next.from : callPeer; }catch(_){ }
  if(next.conn && typeof next.conn.accept==='function'){ try{ next.conn.accept(); activeConnection=next.conn; callActive=true; }catch(e){} incomingQueue.shift(); } else { next.autoAnswer = true; /* keep item; it will accept when conn merges */ }
  try{ openFlyout(); activateTab('keypad'); }catch(_){ }
  renderDialerState(); renderCallModal(); };
if(modalRejectBtn) modalRejectBtn.onclick=()=>{ const next=incomingQueue[0]; if(!next) return; try{ next.conn.reject(); }catch(e){} incomingQueue.shift(); renderCallModal(); };

// Conversations
async function initialFetch(){ try{ const r=await fetch('/conversations'); const j=await r.json(); conversations=j.conversations||[]; renderConversationList(); logClient('conversations:initial-load',{ count: conversations.length }); }catch(e){ console.warn('Failed to fetch conversations',e); logClient('conversations:initial-error',{ error: e && e.message ? e.message : e }, 'error'); } }

function renderConversationList(){ if(!conversationListEl) return; conversationListEl.innerHTML=''; const q=(searchInput&&searchInput.value||'').trim().toLowerCase(); (conversations||[]).filter(c=>!q||(c.number||'').toLowerCase().includes(q)).forEach(c=>{ const li=document.createElement('li'); li.className='conversation-item'; li.dataset.number=c.number; const meta=document.createElement('div'); meta.className='conversation-meta'; const title=document.createElement('div'); title.className='conversation-title'; title.textContent=c.number; const sub=document.createElement('div'); sub.className='conversation-sub'; sub.textContent=c.lastText||''; meta.appendChild(title); meta.appendChild(sub); const actions=document.createElement('div'); const btn=document.createElement('button'); btn.className='call-link'; btn.textContent='Call'; btn.addEventListener('click',(e)=>{ e.stopPropagation(); try{ if(typeof window._placeOutboundCall==='function'){ window._placeOutboundCall(c.number); } else { startCall(c.number); } }catch(_){ startCall(c.number); } }); actions.appendChild(btn); li.appendChild(meta); li.appendChild(actions); li.addEventListener('click',()=>selectConversation(c.number)); conversationListEl.appendChild(li); }); }

async function selectConversation(number){ selectedNumber=number; if(selectedNumberEl) selectedNumberEl.textContent=number; if(headerCallBtn) headerCallBtn.disabled=false; try{ const r=await fetch(`/conversations/${encodeURIComponent(number)}`); const j=await r.json(); renderThread(j.events||[]); }catch(e){ console.warn('Failed to fetch conversation',e);} }

function renderThread(events){ if(!threadEl) return; threadEl.innerHTML=''; threadEl._events = (events||[]).slice(); const agentLine = (text)=>{ if(!text) return null; const el=document.createElement('div'); el.className='agent-line'; el.textContent=text; return el; }; (events||[]).forEach(ev=>{ const bubble=document.createElement('div'); const dir=ev.direction==='outbound'?'outbound':'inbound'; bubble.className=`bubble ${dir}`; if(ev.type==='sms'){ const from=ev.from||''; const to=ev.to||''; if(from||to){ const metaLine=document.createElement('div'); metaLine.textContent=`From ${from||'—'} TO ${to||'—'}`; bubble.appendChild(metaLine);} const txt=document.createElement('div'); txt.textContent=ev.body||''; bubble.appendChild(txt); if(ev.direction==='outbound' && ev.agent){ const line=agentLine(`Sent by ${ev.agent}`); if(line) bubble.appendChild(line); } } else if(ev.type==='call'){ const status=ev.status||''; const mins=ev.durationSec!=null?Math.floor(ev.durationSec/60):null; const secs=ev.durationSec!=null?(ev.durationSec%60):null; const dur=ev.durationSec!=null?`${String(mins).padStart(2,'0')}:${String(secs).padStart(2,'0')}`:''; const title=document.createElement('div'); title.textContent=`${ev.direction==='outbound'?'Outbound':'Inbound'} call ${status?`(${status})`:''} ${dur?`• ${dur}`:''}`.trim(); bubble.appendChild(title); const from=ev.from||''; const to=ev.to||''; if(from||to){ const metaFromTo=document.createElement('div'); metaFromTo.textContent=`From ${from||'—'} TO ${to||'—'}`; bubble.appendChild(metaFromTo);} const agentText = ev.direction==='inbound' ? (ev.answeredBy||ev.agent) : ev.agent; if(agentText){ const label = agentLine(ev.direction==='inbound'?`Answered by ${agentText}`:`Placed by ${agentText}`); if(label) bubble.appendChild(label); } if(ev.recordingSid){ const actions=document.createElement('div'); actions.className='record-actions'; const playBtn=document.createElement('button'); playBtn.className='play-btn'; playBtn.textContent='Play recording'; const audio=document.createElement('audio'); audio.controls=true; audio.src=`/recordings/${ev.recordingSid}`; audio.style.display='none'; playBtn.addEventListener('click',()=>{ audio.style.display=audio.style.display==='none'?'block':'none'; if(audio.style.display==='block'){ audio.play().catch(()=>{});} else { try{audio.pause();}catch(_){}} }); const dl=document.createElement('a'); dl.className='download-link'; dl.href=`/recordings/${ev.recordingSid}?download=1`; dl.textContent='Download'; dl.setAttribute('download',`recording-${ev.recordingSid}.mp3`); actions.appendChild(playBtn); actions.appendChild(dl); bubble.appendChild(actions); bubble.appendChild(audio);} } else { bubble.textContent=ev.type||'event'; } const meta=document.createElement('div'); meta.className='meta'; const dt=new Date(ev.timestamp||Date.now()); meta.textContent=dt.toLocaleString(); bubble.appendChild(document.createElement('br')); bubble.appendChild(meta); threadEl.appendChild(bubble); }); threadEl.scrollTop=threadEl.scrollHeight; }

// Call controls
function startCall(number){ try{ if(typeof window._placeOutboundCall==='function'){ window._placeOutboundCall(number); return; } }catch(_){ }
  if(!device) return;
  logClient('call:start',{ number });
  lastEndedCall = { peer: '', duration: '', timestamp: '', wasActive: false, phase: '' };
  phoneNumberInput.value=number;
  const params={ To:number };
  if (typeof AGENT_ID !== 'undefined' && AGENT_ID) params.Agent = AGENT_ID;
  if((!fromSelect||!fromSelect.value) && threadEl && Array.isArray(threadEl._events)){
    const froms=(cachedToken && Array.isArray(cachedToken.fromNumbers))? cachedToken.fromNumbers.map(e=> typeof e==='string'?e:e.number):[];
    for(let i=threadEl._events.length-1;i>=0;i--){
      const ev=threadEl._events[i]||{};
      if(ev.to && froms.includes(ev.to)){
        params.CallerId=ev.to;
        break;
      }
    }
  }
  if(fromSelect && fromSelect.value) params.CallerId=fromSelect.value;
  statusDiv.textContent=`Calling ${params.To}...`;
  const conn=device.connect({ params });
  if(conn){
    activeConnection=conn; callActive=true; callPeer=number; callPhase='Connecting';
    try{ if(typeof window._renderFlyoutDialerState==='function') window._renderFlyoutDialerState(); }catch(_){ }
    if(typeof window._openDialer==='function'){
      try{ window._openDialer(number); }catch(_){ }
    }
    renderCallModal(); hangupBtn.disabled=false;
    try{
      if(typeof conn.on==='function'){
        conn.on('ringing',()=>{ statusDiv.textContent='Ringing…'; callPhase='Ringing'; try{ if(typeof window._renderFlyoutDialerState==='function') window._renderFlyoutDialerState(); }catch(_){ } });
        conn.on('disconnect',()=>{ statusDiv.textContent='Call ended'; callBtn.disabled=false; hangupBtn.disabled=true; activeConnection=null; callActive=false; callPhase='Disconnected'; stopCallTimer(); callPeer=null; try{ if(typeof window._renderFlyoutDialerState==='function') window._renderFlyoutDialerState(); }catch(_){ } renderCallModal(); });
        conn.on('cancel',()=>{ statusDiv.textContent='Call canceled'; callBtn.disabled=false; hangupBtn.disabled=true; activeConnection=null; callActive=false; callPhase='Disconnected'; stopCallTimer(); callPeer=null; try{ if(typeof window._renderFlyoutDialerState==='function') window._renderFlyoutDialerState(); }catch(_){ } renderCallModal(); });
      }
    }catch(e){ console.warn('conn listeners error',e); }
  }
}

hangupBtn.addEventListener('click', async ()=>{ try{ hangupBtn.disabled=true; statusDiv.textContent='Hanging up…'; if(activeConnection){ if(typeof activeConnection.disconnect==='function'){ try{ activeConnection.disconnect(); }catch(e){} } if(typeof activeConnection.cancel==='function'){ try{ activeConnection.cancel(); }catch(e){} } } else if(device && typeof device.disconnectAll==='function'){ device.disconnectAll(); } setTimeout(async ()=>{ if(!callActive) return; try{ const resp=await fetch('/hangup',{ method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({ identity: currentIdentity, callSid: (activeConnection && activeConnection.parameters && activeConnection.parameters.CallSid) || undefined })}); console.log('[client] /hangup status', resp.status); }catch(e){ console.warn('hangup fallback failed',e);} }, 1200); }catch(e){ console.error('hangup error',e);} });

if(logoutBtn) logoutBtn.addEventListener('click', async ()=>{
  if(logoutBtn.disabled) return;
  logoutBtn.disabled = true;
  try { await fetch('/auth/logout', { method:'POST' }); } catch(_) {}
  location.href = '/login.html';
});

// Misc UI listeners
if(searchInput) searchInput.addEventListener('input', renderConversationList);
if(headerCallBtn) headerCallBtn.addEventListener('click', ()=>{
  try {
    if (callActive && activeConnection && typeof activeConnection.disconnect === 'function') {
      activeConnection.disconnect();
      return;
    }
  } catch(_){ }
  if(selectedNumber) startCall(selectedNumber);
});
if(dialCallBtn) dialCallBtn.addEventListener('click', ()=>{ const number=(dialInput&&dialInput.value||'').trim(); if(!number) return; selectedNumber=number; if(selectedNumberEl) selectedNumberEl.textContent=number; startCall(number); });
if(dialSmsBtn) dialSmsBtn.addEventListener('click', async ()=>{ const number=(dialInput&&dialInput.value||'').trim(); if(!number) return; selectedNumber=number; if(selectedNumberEl) selectedNumberEl.textContent=number; if(headerCallBtn) headerCallBtn.disabled=false; await selectConversation(number); if(messageInput) messageInput.focus(); });
if(dialInput) dialInput.addEventListener('keydown',(e)=>{ if(e.key==='Enter'){ dialCallBtn && dialCallBtn.click(); }});
if(sendMessageBtn) sendMessageBtn.addEventListener('click', async ()=>{ const text=(messageInput&&messageInput.value||'').trim(); if(!selectedNumber||!text) return; try{ const body={ to:selectedNumber, body:text }; if(fromSelect && fromSelect.value) body.from=fromSelect.value; if (typeof AGENT_ID !== 'undefined' && AGENT_ID) body.agent = AGENT_ID; const r=await fetch('/messages/send',{ method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify(body)}); if(!r.ok){ console.warn('Send failed', await r.text()); } else { messageInput.value=''; await selectConversation(selectedNumber); } }catch(e){ console.warn('Send error',e);} });
if(messageInput) messageInput.addEventListener('keydown',(e)=>{ if(e.key==='Enter' && !e.shiftKey){ e.preventDefault(); sendMessageBtn && sendMessageBtn.click(); }});

// Boot
(async function bootstrap(){ try{ 
  // ensure signed-in
  try {
    const r = await fetch('/auth/me');
    if (r.status === 401) { location.href = '/login.html'; return; }
    const j = await r.json(); AGENT_ID = j && j.user && j.user.username || null;
  } catch (_) { /* fall through */ }
  setupSocket();
  const loader=(window.twilioSdkReady && typeof window.twilioSdkReady.then==='function')? window.twilioSdkReady : Promise.resolve();
  const tokenPromise = fetchToken().catch(()=>null);
  await loader; if(typeof Twilio==='undefined') throw new Error('Twilio SDK failed to load.');
  await tokenPromise; await initializeDevice(); await initialFetch();
  logClient('bootstrap:ready');
} catch(e){ console.error('[client] bootstrap error:',e); logClient('bootstrap:error',{ error: e && e.message ? e.message : e }, 'error'); statusDiv.textContent='Could not fetch token: '+(e && e.message ? e.message : String(e)); } })();

// =============================
// Flyout Dialer + Recents + Queue
// =============================
(()=>{
  // Elements
  const flyout = document.getElementById('phone-flyout');
  const flyoutClose = document.getElementById('flyout-close');
  const toggleBtn = document.getElementById('mini-phone-toggle');
  const tabsBar = document.querySelector('.flyout-tabs');
  const tabButtons = tabsBar ? Array.from(tabsBar.querySelectorAll('.tab')) : [];
  const paneRecents = document.getElementById('tab-recents');
  const paneKeypad = document.getElementById('tab-keypad');
  const paneVoicemail = document.getElementById('tab-voicemail');
  const paneQueue = document.getElementById('tab-queue');
  const queueUl = document.getElementById('flyout-queue-list');
  const dialDisplay = document.getElementById('flyout-dial-display');
  const dialInput = document.getElementById('flyout-dial-input');
  const keypadKeys = paneKeypad ? Array.from(paneKeypad.querySelectorAll('.dkey')) : [];
  const flyoutCall = document.getElementById('flyout-call');
  const flyoutBackspace = document.getElementById('flyout-backspace');
  const flyoutFromSelect = document.getElementById('flyout-from-select');
  const flyoutMute = document.getElementById('flyout-mute');

  let recents = [];
  let recentsSearch = '';
  let backspaceTimer = null;
  let flyoutOpen = false;
  let fromSynced = false;
  let currentTab = 'recents';
  let kbdBackspaceHold = null;

  // Sync the main "from" select options into the flyout select
  function syncFromOptions(){
    try {
      // If there's no flyout select, consider it synced to avoid loops
      if (!flyoutFromSelect) { fromSynced = true; return; }
      // Clear and mirror options from the primary select
      flyoutFromSelect.innerHTML = '';
      if (fromSelect && fromSelect.options && fromSelect.options.length) {
        Array.from(fromSelect.options).forEach(opt => {
          const o = document.createElement('option');
          o.value = opt.value;
          o.textContent = opt.textContent;
          flyoutFromSelect.appendChild(o);
        });
        // Propagate current value (fallback to first option)
        try {
          const sel = fromSelect.value || (fromSelect.options[0] && fromSelect.options[0].value) || '';
          if (sel) {
            flyoutFromSelect.value = sel;
          }
        } catch(_){}
        // Keep flyout in sync when the main select changes
        try {
          if (fromSelect && !fromSelect._syncedToFlyout) {
            fromSelect.addEventListener('change', () => {
              try { if (flyoutFromSelect) flyoutFromSelect.value = fromSelect.value; } catch(_){}
            });
            fromSelect._syncedToFlyout = true;
          }
        } catch(_){}
      }
      fromSynced = true;
    } catch(_){}
  }

  // Wire keypad interactions for the flyout dialer
  function wireKeypad(){
    try {
      if (Array.isArray(keypadKeys)){
        keypadKeys.forEach(btn => {
          if (!btn || btn._wired) return;
          btn._wired = true;
          btn.addEventListener('click', () => {
            try { beep(); } catch(_){ }
            const d = (btn.dataset && btn.dataset.key) || (btn.textContent||'').trim();
            if (!d) return;
            // If on a live call and API available, send DTMF; always update display
            try { if (callActive && activeConnection && typeof activeConnection.sendDigits === 'function') activeConnection.sendDigits(d); } catch(_){ }
            appendDigit(d);
          });
        });
      }
      if (flyoutBackspace && !flyoutBackspace._wired){
        flyoutBackspace._wired = true;
        flyoutBackspace.addEventListener('click', () => { try { backspaceOnce(); } catch(_){ } });
        flyoutBackspace.addEventListener('mousedown', () => {
          try { if (backspaceTimer) clearInterval(backspaceTimer); } catch(_){ }
          backspaceTimer = setInterval(() => { try { backspaceOnce(); } catch(_){ } }, 100);
        });
        ['mouseup','mouseleave','mouseout','touchend','touchcancel'].forEach(ev => {
          flyoutBackspace.addEventListener(ev, () => { try { if (backspaceTimer) clearInterval(backspaceTimer); backspaceTimer = null; } catch(_){ } });
        });
      }
      if (flyoutCall && !flyoutCall._wired){
        flyoutCall._wired = true;
        flyoutCall.addEventListener('click', () => {
          try {
            if (callActive) {
              if (activeConnection && typeof activeConnection.disconnect === 'function') activeConnection.disconnect();
              return;
            }
            const number = (getDialValue()||'').trim();
            if (!number) return;
            try { if (flyoutFromSelect && fromSelect) fromSelect.value = flyoutFromSelect.value || fromSelect.value; } catch(_){ }
            placeOutboundCall(number, flyoutFromSelect && flyoutFromSelect.value);
          } catch(_){ }
        });
      }
    } catch(_){ }
  }

  function openFlyout(){ if(!flyout) return; flyout.classList.remove('hidden'); // animate
    requestAnimationFrame(()=>flyout.classList.add('open'));
    flyoutOpen = true; activateTab('keypad'); focusDial(); updateBadges(); renderQueue(); attachKbd(); }
  function closeFlyout(){ if(!flyout) return; flyout.classList.remove('open'); setTimeout(()=>{ flyout.classList.add('hidden'); },120); flyoutOpen=false; detachKbd(); }
  function toggleFlyout(){ flyoutOpen? closeFlyout() : openFlyout(); }

  function ensureBadges(btn){ if(!btn) return { badge:null }; let badge = btn.querySelector('.badge'); if(!badge){ badge=document.createElement('span'); badge.className='badge'; btn.appendChild(badge); } return { badge }; }

  function countTodayRecents(){ const now=new Date(); const y=now.getFullYear(), m=now.getMonth(), d=now.getDate(); let c=0; for(const r of recents){ const at=new Date(r.at||0); if(at.getFullYear()===y&&at.getMonth()===m&&at.getDate()===d) c++; } return c; }

  function updateBadges(){ if(!tabsBar) return; const btnRec = tabButtons.find(b=>b && b.dataset && b.dataset.tab==='recents'); const btnQ = tabButtons.find(b=>b && b.dataset && b.dataset.tab==='queue'); if(btnRec){ const {badge}=ensureBadges(btnRec); const c=countTodayRecents(); badge.textContent = c>0? String(c):''; badge.style.display = c>0? 'inline-block':'none'; }
    if(btnQ){ const {badge}=ensureBadges(btnQ); const q = Array.isArray(incomingQueue)? incomingQueue.length : 0; badge.textContent = q>0? String(q):''; badge.style.display = q>0? 'inline-block':'none'; }
  }

  // Relative time like "9 hours ago"
  function relTime(iso){ try{ const then=new Date(iso).getTime(); const now=Date.now(); const s=Math.max(0,Math.floor((now-then)/1000)); if(s<60) return `${s}s ago`; const m=Math.floor(s/60); if(m<60) return `${m}m ago`; const h=Math.floor(m/60); if(h<24) return `${h}h ago`; const d=Math.floor(h/24); return `${d}d ago`; }catch{ return ''; } }

  function initials(text){ const s=String(text||'').replace(/[^A-Za-z0-9+]/g,' ').trim(); if(!s) return '?'; const parts=s.split(/\s+/); const a=(parts[0]||'')[0]||''; const b=(parts[1]||'')[0]||''; return (a+b||a||'?').toUpperCase(); }

  function renderRecents(){ if(!paneRecents) return; paneRecents.innerHTML='';
    const list=document.createElement('div'); list.className='recents-list';
    const rows=(recents||[]).slice().reverse();
    rows.forEach(r=>{
      const row=document.createElement('div'); row.className='recent-item';
      const avatar=document.createElement('div'); avatar.className='avatar'; avatar.textContent=initials(r.displayName||r.number);
      const mid=document.createElement('div'); mid.className='mid';
      const title=document.createElement('div'); title.className='title'; title.textContent=r.displayName||r.number;
      const sub=document.createElement('div'); sub.className='sub'; sub.textContent=String(r.number||'');
      mid.appendChild(title); mid.appendChild(sub);
      const right=document.createElement('div'); right.className='right-meta'; right.textContent=relTime(r.at);
      const icon=document.createElement('span'); icon.className='dir'; icon.innerHTML = (r.direction==='in'? '⬇️' : (r.direction==='out' ? '⬆️' : '⛔️'));
      const actions=document.createElement('button'); actions.className='row-menu'; actions.innerHTML='›';
      actions.addEventListener('click',(e)=>{ e.stopPropagation(); showRowMenu(actions, r); });
      row.appendChild(avatar); row.appendChild(icon); row.appendChild(mid); row.appendChild(right); row.appendChild(actions);
      row.addEventListener('click',()=>{ try{ if(typeof selectConversation==='function'){ selectConversation(r.number); } setDialValue(String(r.number||'')); activateTab('keypad'); openFlyout(); }catch(_){} });
      list.appendChild(row);
    });
    paneRecents.appendChild(list);
  }

  function showRowMenu(anchor, rec){ let menu=anchor._menu; if(!menu){ menu=document.createElement('div'); menu.className='action-menu'; menu.innerHTML='<button data-act="call">Call</button><button data-act="text">Text</button><button data-act="copy">Copy Number</button>'; document.body.appendChild(menu); anchor._menu=menu; }
    const rect=anchor.getBoundingClientRect(); menu.style.left=(rect.right-140)+'px'; menu.style.top=(rect.bottom+4)+'px'; menu.classList.add('open');
    function hide(){ menu.classList.remove('open'); document.removeEventListener('click', hide, true); }
    setTimeout(()=>document.addEventListener('click', hide, true), 0);
    menu.onclick=(e)=>{ const act=e.target && e.target.dataset && e.target.dataset.act; if(act==='call'){ if(rec && rec.number) startCall(rec.number); } else if(act==='text'){ try{ if(typeof selectConversation==='function') selectConversation(rec.number); const mi=document.getElementById('message-input'); if(mi){ mi.focus(); } }catch(_){} } else if(act==='copy'){ try{ navigator.clipboard && navigator.clipboard.writeText(String(rec.number||'')); }catch(_){} } hide(); };
  }

  async function loadRecents(){ try{ const r=await fetch('/recents'); const j=await r.json(); recents=Array.isArray(j.recents)? j.recents:[]; renderRecents(); updateBadges(); }catch(e){ console.warn('[client] Failed to load recents',e);} }

  // Queue pane
  function renderQueue(){ if(!queueUl) return; queueUl.innerHTML=''; (incomingQueue||[]).forEach((q,idx)=>{ const li=document.createElement('li'); const left=document.createElement('div'); const right=document.createElement('div'); left.className='q-left'; right.className='q-right'; const toName = q.toFriendly || getFriendlyNameForNumber(q.to||''); left.textContent = toName ? `${q.from} → ${toName}` : (q.to? `${q.from} → ${q.to}` : q.from);
      if(q.conn && activeConnection === q.conn){ // Active
        const mute=document.createElement('button'); mute.className='secondary'; mute.textContent = isMuted? 'Unmute':'Mute'; mute.onclick=()=>{ try{ if(activeConnection && typeof activeConnection.mute==='function'){ activeConnection.mute(!isMuted); isMuted=!isMuted; renderDialerState(); renderQueue(); } }catch(_){} };
        const hang=document.createElement('button'); hang.className='secondary'; hang.textContent='Hang Up'; hang.onclick=()=>{ try{ if(activeConnection && typeof activeConnection.disconnect==='function') activeConnection.disconnect(); }catch(_){} callPhase='Disconnected'; stopCallTimer(); callStartTs=null; try{ incomingQueue.splice(idx,1); renderQueue(); updateBadges(); }catch(_){} };
        right.appendChild(mute); right.appendChild(hang);
      } else {
        const ans=document.createElement('button'); ans.className='primary'; ans.textContent='Answer'; if(!q.conn){ ans.title='Connecting…'; }
        ans.onclick=()=>{ logClient('call:queue-answer',{ from: q && q.from, to: q && q.to, callSid: q && q.callSid });
          lastEndedCall = { peer: '', duration: '', timestamp: '', wasActive: false, phase: '' };
          try { if(activeConnection && activeConnection.disconnect) activeConnection.disconnect(); } catch(e){ console.warn('Failed to disconnect active call', e); }
          callPhase='Connecting';
          renderDialerState();
          // reflect peer and move to keypad view
          try { callPeer = q && q.from ? q.from : callPeer; } catch(_){}
          try { openFlyout(); activateTab('keypad'); } catch(_){}
          // Delay accepting to allow the old call to hang up, preventing race conditions.
          setTimeout(()=>{
            try {
              if (q.conn && typeof q.conn.accept === 'function') {
                q.conn.accept();
                activeConnection = q.conn;
                callActive = true;
                isMuted = false;
              } else {
                q.autoAnswer = true; // Mark to answer when connection object arrives
              }
            } catch(e) {
              console.error("Failed to answer queued call", e);
            }
            // Once accepted (or marked for accept), remove from queue
            incomingQueue = incomingQueue.filter(item => item !== q);
            // Re-render all relevant UI
            renderQueue();
            updateBadges();
            renderDialerState();
            renderCallModal();
          }, 300);
        };
        const rej=document.createElement('button'); rej.className='secondary'; rej.textContent='Reject'; rej.onclick=()=>{ try{ if(q.conn && typeof q.conn.reject==='function') q.conn.reject(); incomingQueue.splice(idx,1); renderQueue(); updateBadges(); }catch(_){} };
        right.appendChild(ans); right.appendChild(rej);
      }
      li.appendChild(left); li.appendChild(right); queueUl.appendChild(li); }); updateBadges(); }

  function beep(){
    try{
      // Only attempt if a user gesture likely occurred to avoid autoplay errors
      const ua = (navigator && navigator.userActivation && navigator.userActivation.isActive) ? true : false;
      if (!ua) return; // skip if no user gesture
      const Ctx = (window.AudioContext||window.webkitAudioContext);
      if (!Ctx) return;
      const ctx = new Ctx();
      const o=ctx.createOscillator(); const g=ctx.createGain();
      o.type='sine'; o.frequency.value=880; o.connect(g); g.connect(ctx.destination);
      g.gain.setValueAtTime(0.0001, ctx.currentTime);
      g.gain.exponentialRampToValueAtTime(0.05, ctx.currentTime+0.01);
      o.start();
      setTimeout(()=>{ try{ g.gain.exponentialRampToValueAtTime(0.0001, ctx.currentTime+0.01); o.stop(); ctx.close(); }catch(_){ } }, 150);
    }catch(_){ }
  }

  // Tabs
  function activateTab(name){ if(!tabsBar) return; currentTab=name; tabButtons.forEach(btn=>{ btn.classList.toggle('active', btn.dataset.tab===name); }); const panes=[paneRecents,paneKeypad,paneVoicemail,paneQueue]; panes.forEach(p=>{ if(!p) return; const is = (p.id === `tab-${name}`); p.classList.toggle('hidden', !is); }); if(name==='queue') renderQueue(); if(name==='recents') renderRecents(); if(name==='keypad') { focusDial(); renderDialerState(); } }

  // Keypad
  function setDialValue(v){ if(dialDisplay) dialDisplay.textContent = v || ''; if(dialInput) dialInput.value = v || ''; }
  function getDialValue(){ return (dialInput && dialInput.value) || (dialDisplay && dialDisplay.textContent) || ''; }
  function appendDigit(d){ const s=getDialValue(); setDialValue(s + d); }
  function backspaceOnce(){ if(!dialDisplay) return; const s=dialDisplay.textContent||''; dialDisplay.textContent = s.slice(0,-1); }
  function clearDisplay(){ if(dialDisplay) dialDisplay.textContent=''; }
  function focusDial(){ if(dialInput){ try{ dialInput.focus(); }catch(_){} } }

  function renderDialerState(){ if(!flyout) return; flyout.classList.toggle('active-call', !!callActive); if(flyoutCall){ flyoutCall.textContent = callActive? 'Hang Up' : 'Call'; }
    try { if (headerCallBtn) { headerCallBtn.textContent = callActive ? 'Hang Up' : 'Call'; headerCallBtn.disabled = !selectedNumber && !callActive; } } catch(_){ }
    if(flyoutMute){
      if(callActive){
        flyoutMute.classList.remove('hidden');
        const icon = isMuted ? '🔇' : '🎙️';
        const label = isMuted ? 'Unmute' : 'Mute';
        flyoutMute.innerHTML = `<span class="icon">${icon}</span><span class="label">${label}</span>`;
        flyoutMute.classList.toggle('muted', !!isMuted);
      } else {
        flyoutMute.classList.add('hidden');
      }
    }
    const dot=document.getElementById('flyout-status-dot'); const txt=document.getElementById('flyout-status-text');
    if(dot){ dot.className='status-dot'; const phase=(callPhase||'').toLowerCase(); if(phase==='connected') dot.classList.add('state-connected'); else if(phase==='connecting') dot.classList.add('state-connecting'); else if(phase==='ringing') dot.classList.add('state-ringing'); else if(phase==='disconnected') dot.classList.add('state-disconnected'); else dot.classList.add('state-idle'); }
    if(txt){
      const params = activeConnection && activeConnection.parameters || {};
      const peer = callPeer || params.From || params.Caller || params.To || params.Called || selectedNumber || '';
      const phase = (callPhase||'').toLowerCase();
      const dur = (callActive && callStartTs) ? ` ${formatDuration(Date.now()-callStartTs)}` : '';
      let text = 'Idle';
      if (callActive) text = `On Call${peer?` with ${peer}`:''}${dur}`;
      else if (phase==='connecting') text = `Connecting${peer?` to ${peer}`:''}…`;
      else if (phase==='ringing') text = `Ringing${peer?` ${peer}`:''}…`;
      else if (phase==='disconnected') text = 'Disconnected';
      txt.textContent = text;
    }
  }
  // Expose to global so the global call timer can refresh it periodically
  try { window._renderFlyoutDialerState = renderDialerState; } catch(_){}

  async function placeOutboundCall(num, from){
  if(!device) return;
  if(!num) return;
  try {
    const params = { To: num };
    if(from) params.CallerId = from;
    if(AGENT_ID) params.Agent = AGENT_ID;
    callPeer = num;
    callPhase = 'Connecting';
    renderDialerState();
    const conn = device.connect({ params });
    if (conn) {
      activeConnection = conn;
      callActive = true;
      isMuted = false;
      logClient('call:outbound-start',{ to: num, from: params.CallerId || null });
      try {
        if (typeof conn.on === 'function') {
          conn.on('ringing', () => { callPhase = 'Ringing'; renderDialerState(); });
          conn.on('accept', () => {
            callPhase = 'Connected';
            if (!callStartTs) {
              callStartTs = Date.now();
              startCallTimer();
            }
            logClient('connection:accept',{ callSid: conn && conn.parameters && (conn.parameters.CallSid || conn.parameters.callSid) });
            renderDialerState();
            renderQueue();
            renderCallModal();
          });
          conn.on('disconnect', () => { logClient('connection:disconnect',{ callSid: conn && conn.parameters && (conn.parameters.CallSid || conn.parameters.callSid) }); callActive=false; activeConnection=null; isMuted=false; callPhase='Disconnected'; stopCallTimer(); callStartTs=null; callPeer=null; renderDialerState(); renderQueue(); setTimeout(()=>{ if(!callActive){ callPhase='Idle'; renderDialerState(); } }, 1000); });
          conn.on('cancel', () => { logClient('connection:cancel',{ callSid: conn && conn.parameters && (conn.parameters.CallSid || conn.parameters.callSid) }); callActive=false; activeConnection=null; isMuted=false; callPhase='Disconnected'; stopCallTimer(); callStartTs=null; callPeer=null; renderDialerState(); renderQueue(); setTimeout(()=>{ if(!callActive){ callPhase='Idle'; renderDialerState(); } }, 1000); });
          conn.on('error', (err) => { logClient('connection:error',{ callSid: conn && conn.parameters && (conn.parameters.CallSid || conn.parameters.callSid), error: err && err.message ? err.message : err }, 'error'); callActive=false; activeConnection=null; isMuted=false; callPhase='Disconnected'; stopCallTimer(); callStartTs=null; callPeer=null; renderDialerState(); renderQueue(); setTimeout(()=>{ if(!callActive){ callPhase='Idle'; renderDialerState(); } }, 1000); });
        }
      }catch(_){ }
      try {
        if (typeof conn.status === 'function' && conn.status() === 'open' && !callStartTs) {
          callPhase = 'Connected';
          callStartTs = Date.now();
          startCallTimer();
        }
      } catch (_) {}
    }
  } catch (e) {
    console.error('[flyout] placeOutboundCall error', e);
    logClient('call:outbound-error',{ to: num, error: e && e.message ? e.message : e }, 'error');
  }
}

  if(flyoutFromSelect){ flyoutFromSelect.addEventListener('change', ()=>{ try{ if(fromSelect) fromSelect.value = flyoutFromSelect.value; }catch(_){} }); }

  // Open/close + hotkeys
  if(toggleBtn) toggleBtn.addEventListener('click', toggleFlyout);
  if(flyoutClose) flyoutClose.addEventListener('click', closeFlyout);
  document.addEventListener('keydown',(e)=>{ if((e.ctrlKey||e.metaKey) && (e.key==='k' || e.key==='K')){ e.preventDefault(); toggleFlyout(); }});

  // Keyboard for dialer when flyout open and keypad active
  function onKbd(e){ if(!flyoutOpen || currentTab!=='keypad') return; const tgt=e.target; const tag=(tgt && (tgt.tagName||'')).toLowerCase(); const isForm = tag==='input' || tag==='textarea' || (tgt && tgt.isContentEditable); if(isForm && tgt!==dialInput) return; const k=e.key; if(k==='Escape'){ e.preventDefault(); closeFlyout(); return; } if(k==='Enter'){ e.preventDefault(); if(callActive){ try{ if(activeConnection && activeConnection.disconnect) activeConnection.disconnect(); }catch(_){} } else { const number=getDialValue().trim(); if(number){ if(flyoutFromSelect && fromSelect){ try{ fromSelect.value = flyoutFromSelect.value || fromSelect.value; }catch(_){} } placeOutboundCall(number, flyoutFromSelect && flyoutFromSelect.value); } } return; } if(k==='Backspace'){ e.preventDefault(); backspaceOnce(); if(!kbdBackspaceHold){ kbdBackspaceHold=setTimeout(()=>{ setDialValue(''); },600); } return; } if(/^\+|[0-9*#]$/.test(k)){ e.preventDefault(); appendDigit(k); return; } }
  function onKbdUp(e){ if(kbdBackspaceHold){ clearTimeout(kbdBackspaceHold); kbdBackspaceHold=null; } }
  function attachKbd(){ document.addEventListener('keydown', onKbd); document.addEventListener('keyup', onKbdUp); }
  function detachKbd(){ document.removeEventListener('keydown', onKbd); document.removeEventListener('keyup', onKbdUp); if(kbdBackspaceHold){ clearTimeout(kbdBackspaceHold); kbdBackspaceHold=null; } }

  // Tab switching
  tabButtons.forEach(btn=> btn.addEventListener('click', ()=> activateTab(btn.dataset.tab)) );

  // Socket hooks
  if(typeof io!=='undefined'){ try{
    if(!socket) socket = io();
    socket.on('recents:update', (list)=>{ recents = Array.isArray(list)? list:[]; renderRecents(); updateBadges(); });
    socket.on('inbound:ring', (e)=>{ // show incoming immediately
      let exists=false; for(const it of incomingQueue){ if(e && e.callSid && it.callSid===e.callSid){ exists=true; break; } }
      if(!exists){ incomingQueue.push({ conn:null, from:e && e.from, to:e && e.to, toFriendly: e && e.toFriendlyName, callSid: e && e.callSid }); }
      renderQueue();
      updateBadges();
      try{ beep(); }catch(_){ }
      try{ openFlyout(); activateTab('queue'); }catch(_){ }
    });
  }catch(_){}}

  // Boot helpers
  function boot(){ try{ syncFromOptions(); renderRecents(); renderQueue(); wireKeypad(); loadRecents(); activateTab('keypad'); updateBadges(); }catch(e){ console.warn('flyout boot error',e);} }
  // Delay boot slightly to allow token/selects to populate
  setTimeout(boot, 400);
  // Periodically ensure from options synced right after token load
  const syncTimer = setInterval(()=>{ if(fromSelect && fromSelect.options && fromSelect.options.length && !fromSynced){ syncFromOptions(); clearInterval(syncTimer); } }, 300);
  // Light poll to reflect queue and active state changes
  let _qPrev = (incomingQueue||[]).length;
  let _activePrev = !!callActive; let _mutePrev = !!isMuted;
  setInterval(()=>{ const n=(incomingQueue||[]).length; if(n!==_qPrev){ _qPrev=n; renderQueue(); updateBadges(); }
    if(_activePrev!==!!callActive || _mutePrev!==!!isMuted){ _activePrev=!!callActive; _mutePrev=!!isMuted; renderDialerState(); renderQueue(); }
  }, 350);

  try {
    window._openDialer = (num) => {
      openFlyout();
      activateTab('keypad');
      if(typeof num==='string' && num){ setDialValue(num); }
      focusDial();
    };
    window._placeOutboundCall = (num, from) => {
      if(typeof num==='string' && num){ setDialValue(num); }
      if(flyoutFromSelect && fromSelect && from){ try{ flyoutFromSelect.value = from; fromSelect.value = from; }catch(_){ } }
      openFlyout();
      activateTab('keypad');
      const callerFrom = from || (flyoutFromSelect && flyoutFromSelect.value);
      if(typeof num==='string' && num){ placeOutboundCall(num, callerFrom); }
    };
  } catch(_) {}
})();
