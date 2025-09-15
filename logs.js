(() => {
  const tbody = document.querySelector('#logs tbody');
  const refreshBtn = document.getElementById('refresh');
  const clearBtn = document.getElementById('clear');
  const levelSel = document.getElementById('level');
  const tagInput = document.getElementById('tag');

  async function loadLogs(){
    const res = await fetch('/api/logs');
    const j = await res.json();
    render(j.logs || []);
  }
  function render(list){
    const level = levelSel.value;
    const tagF = (tagInput.value||'').toLowerCase();
    tbody.innerHTML = '';
    list.filter(e => (!level || e.level === level) && (!tagF || (e.tag||'').toLowerCase().includes(tagF)))
        .slice().reverse()
        .forEach(e => {
      const tr = document.createElement('tr');
      const tdT = document.createElement('td'); tdT.textContent = new Date(e.ts).toLocaleString();
      const tdL = document.createElement('td'); tdL.textContent = e.level; tdL.className = 'level-' + (e.level||'');
      const tdTag = document.createElement('td'); tdTag.textContent = e.tag || ''; tdTag.className = 'tag';
      const tdD = document.createElement('td'); const pre = document.createElement('pre'); pre.textContent = JSON.stringify(e.data || {}, null, 2); tdD.appendChild(pre);
      tr.appendChild(tdT); tr.appendChild(tdL); tr.appendChild(tdTag); tr.appendChild(tdD);
      tbody.appendChild(tr);
    });
  }

  refreshBtn.addEventListener('click', loadLogs);
  clearBtn.addEventListener('click', async () => { await fetch('/api/logs/clear', { method:'POST' }); loadLogs(); });
  levelSel.addEventListener('change', loadLogs);
  tagInput.addEventListener('input', loadLogs);

  loadLogs();
  setInterval(loadLogs, 3000);
})();

