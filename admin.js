(() => {
  'use strict';

  const hostEl = document.getElementById('host');
  const tableBody = document.querySelector('#numbers-table tbody');
  const refreshBtn = document.getElementById('refresh');
  const applyBtn = document.getElementById('apply');
  const selectAll = document.getElementById('select-all');
  const statusEl = document.getElementById('status');
  const filterWh = document.getElementById('filter-wh');
  const sortDate = document.getElementById('sort-date');
  const resultsEl = document.getElementById('results');
  const myNumbersEl = document.getElementById('my-numbers');
  const refreshMyBtn = document.getElementById('refresh-my');
  const configInfo = document.getElementById('config-info');

  if (hostEl) hostEl.textContent = window.location.origin;

  let allNumbers = [];

  function status(msg){ if (statusEl) statusEl.textContent = msg || ''; }

  async function loadAdminConfig(){
    try {
      const r = await fetch('/api/admin/config');
      const j = await r.json();
      if (configInfo) configInfo.textContent = `Using TwiML App SID: ${j.twimlAppSid || 'N/A'} · SMS Webhook: ${j.smsUrl || 'N/A'}`;
    } catch { if (configInfo) configInfo.textContent = 'Failed to load admin config.'; }
  }

  function deriveWebhookName(url){
    if (!url) return '';
    try {
      const u = new URL(url);
      if (u.origin === window.location.origin && u.pathname.replace(/\/?$/, '') === '/voice') return 'This App';
      return u.hostname;
    } catch { return ''; }
  }

  function buildWebhookNameOptions(){
    if (!filterWh) return;
    const names = Array.from(new Set(allNumbers.map(n => n.displayWebhookName))).filter(Boolean).sort();
    filterWh.innerHTML = '<option value="">All</option>' + names.map(n => `<option>${n}</option>`).join('');
  }

  function renderNumbers(){
    if (!tableBody) return;
    tableBody.innerHTML = '';
    const f = (filterWh && filterWh.value || '').toLowerCase().trim();
    let list = allNumbers.slice();
    if (f) list = list.filter(n => (n.displayWebhookName || '').toLowerCase() === f);
    const sortVal = (sortDate && sortDate.value) || 'desc';
    list.sort((a,b) => {
      const da = a.purchaseDate ? Date.parse(a.purchaseDate) : 0;
      const db = b.purchaseDate ? Date.parse(b.purchaseDate) : 0;
      return (sortVal === 'asc' ? da - db : db - da);
    });
    list.forEach(n => {
      const tr = document.createElement('tr');
      const tdSel = document.createElement('td');
      const cb = document.createElement('input');
      cb.type = 'checkbox'; cb.dataset.sid = n.sid; tdSel.appendChild(cb);
      const tdSid = document.createElement('td'); tdSid.textContent = n.sid;
      const tdNum = document.createElement('td'); tdNum.textContent = n.phoneNumber;
      const tdName = document.createElement('td');
      const inpName = document.createElement('input'); inpName.type = 'text'; inpName.value = n.friendlyName || ''; inpName.dataset.sid = n.sid; inpName.className = 'inline-input';
      tdName.appendChild(inpName);
      const tdWebhook = document.createElement('td'); tdWebhook.textContent = n.voiceUrl || '';
      const tdWebhookName = document.createElement('td'); tdWebhookName.textContent = n.displayWebhookName || '';
      const tdDate = document.createElement('td'); tdDate.textContent = n.purchaseDate ? new Date(n.purchaseDate).toLocaleString() : '';
      tr.appendChild(tdSel); tr.appendChild(tdSid); tr.appendChild(tdNum); tr.appendChild(tdName); tr.appendChild(tdWebhook); tr.appendChild(tdWebhookName); tr.appendChild(tdDate);
      tableBody.appendChild(tr);
    });
  }

  async function loadNumbers(){
    status('Loading numbers…');
    if (resultsEl) resultsEl.textContent = '';
    try {
      const res = await fetch('/api/numbers');
      const data = await res.json();
      allNumbers = (data.numbers || []).map(n => ({
        ...n,
        displayWebhookName: (n.webhookFriendlyName && n.webhookFriendlyName.trim()) || deriveWebhookName(n.voiceUrl) || '—'
      }));
      buildWebhookNameOptions();
      renderNumbers();
      status('');
    } catch (e) {
      status('Failed to load numbers');
      console.error(e);
    }
  }

  async function applySelection(){
    const selectedCbs = Array.from(document.querySelectorAll('#numbers-table tbody input[type=checkbox]:checked'));
    if (!selectedCbs.length) { status('Select at least one number.'); return; }
    const items = selectedCbs.map(cb => {
      const sid = cb.dataset.sid;
      const nameInput = document.querySelector(`#numbers-table tbody input.inline-input[data-sid="${sid}"]`);
      return { sid, newFriendlyName: nameInput ? nameInput.value.trim() : undefined };
    });
    const body = { items };
    status('Applying…'); if (resultsEl) resultsEl.textContent = '';
    try {
      const res = await fetch('/api/numbers/configure', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) });
      const j = await res.json();
      if (!res.ok) {
        status('Error: ' + (j.error || res.status));
        if (resultsEl) resultsEl.textContent = JSON.stringify(j, null, 2);
        return;
      }
      status('Updated ' + (j.updated || 0) + ' numbers.');
      if (resultsEl) resultsEl.textContent = JSON.stringify(j.results || [], null, 2);
      await loadNumbers();
      await loadMyNumbers();
    } catch (e) {
      status('Network error');
      if (resultsEl) resultsEl.textContent = String(e);
    }
  }

  async function loadMyNumbers(){
    try {
      const res = await fetch('/admin/numbers/selected');
      const list = await res.json();
      if (myNumbersEl) myNumbersEl.textContent = (list && list.length) ? list.join(', ') : 'No numbers selected yet.';
    } catch (e) { if (myNumbersEl) myNumbersEl.textContent = 'Failed to load.'; }
  }

  // Wire up
  if (refreshBtn) refreshBtn.addEventListener('click', loadNumbers);
  if (applyBtn) applyBtn.addEventListener('click', applySelection);
  if (selectAll) selectAll.addEventListener('change', (e) => {
    const checked = e.target.checked;
    document.querySelectorAll('#numbers-table tbody input[type=checkbox]').forEach(cb => cb.checked = checked);
  });
  if (filterWh) filterWh.addEventListener('change', renderNumbers);
  if (sortDate) sortDate.addEventListener('change', renderNumbers);
  if (refreshMyBtn) refreshMyBtn.addEventListener('click', loadMyNumbers);

  // Initial load
  loadAdminConfig();
  loadNumbers();
  loadMyNumbers();
})();
