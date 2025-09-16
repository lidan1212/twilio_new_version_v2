(function(){
  const tbody = document.querySelector('#logs-table tbody');
  const statusEl = document.getElementById('log-status');
  const refreshBtn = document.getElementById('refresh-btn');
  let logs = [];
  const MAX = 2000;

  function formatTs(ts){
    try { return new Date(ts).toLocaleString(); } catch { return ts; }
  }

  function render(){
    if (!tbody) return;
    tbody.innerHTML = '';
    logs.forEach((entry) => addRow(entry, false));
  }

  function addRow(entry, push = true){
    if (!tbody || !entry) return;
    if (push) {
      logs.push(entry);
      if (logs.length > MAX) logs = logs.slice(-MAX);
    }
    const tr = document.createElement('tr');
    const levelCls = entry.level ? `level-${entry.level}` : '';
    tr.innerHTML = `
      <td>${formatTs(entry.ts)}</td>
      <td class="${levelCls}">${entry.level || ''}</td>
      <td>${entry.source || ''}</td>
      <td>${entry.message || ''}</td>
      <td><pre>${entry.data ? JSON.stringify(entry.data, null, 2) : ''}</pre></td>
    `;
    tbody.appendChild(tr);
  }

  async function loadInitial(){
    try {
      if (statusEl) statusEl.textContent = 'Loading logs…';
      const res = await fetch('/debug/app-logs/data');
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const json = await res.json();
      logs = Array.isArray(json.logs) ? json.logs.slice(-MAX) : [];
      render();
      if (statusEl) statusEl.textContent = `Loaded ${logs.length} entries`;
    } catch (e) {
      if (statusEl) statusEl.textContent = `Failed to load logs: ${e && e.message ? e.message : e}`;
    }
  }

  function setupSocket(){
    try {
      const socket = io();
      socket.on('connect', () => {
        if (statusEl) statusEl.textContent = 'Live stream connected';
      });
      socket.on('disconnect', () => {
        if (statusEl) statusEl.textContent = 'Socket disconnected';
      });
      socket.on('logs:init', (list) => {
        if (Array.isArray(list)){
          logs = list.slice(-MAX);
          render();
        }
      });
      socket.on('logs:new', (entry) => {
        addRow(entry);
      });
    } catch (e) {
      if (statusEl) statusEl.textContent = `Socket error: ${e && e.message ? e.message : e}`;
    }
  }

  if (refreshBtn) refreshBtn.addEventListener('click', loadInitial);

  loadInitial();
  setupSocket();
})();
