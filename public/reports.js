(function(){
  const startEl = document.getElementById('start');
  const endEl = document.getElementById('end');
  const dirEl = document.getElementById('dir');
  const statusEl = document.getElementById('status');
  const qEl = document.getElementById('q');
  const refreshBtn = document.getElementById('refresh');
  const exportBtn = document.getElementById('export');
  const tbody = document.querySelector('#table tbody');
  const summaryEl = document.getElementById('summary');

  function ymd(d){ const y=d.getFullYear(); const m=String(d.getMonth()+1).padStart(2,'0'); const dd=String(d.getDate()).padStart(2,'0'); return `${y}-${m}-${dd}`; }
  // defaults: last 7 days
  const today = new Date();
  const weekAgo = new Date(Date.now() - 6*24*3600*1000);
  if (startEl) startEl.value = ymd(weekAgo);
  if (endEl) endEl.value = ymd(today);

  function buildQuery(){
    const p = new URLSearchParams();
    if (startEl && startEl.value) p.set('start', startEl.value + 'T00:00:00Z');
    if (endEl && endEl.value) p.set('end', endEl.value + 'T23:59:59Z');
    if (dirEl && dirEl.value) p.set('dir', dirEl.value);
    if (statusEl && statusEl.value) p.set('status', statusEl.value);
    if (qEl && qEl.value) p.set('q', qEl.value.trim());
    return p.toString();
  }

  function fmtDate(d){ try{ const x=new Date(d); const y=x.getUTCFullYear(); const m=String(x.getUTCMonth()+1).padStart(2,'0'); const dd=String(x.getUTCDate()).padStart(2,'0'); return `${y}-${m}-${dd}`;}catch{return '';} }
  function fmtTime(d){ try{ const x=new Date(d); const hh=String(x.getUTCHours()).padStart(2,'0'); const mm=String(x.getUTCMinutes()).padStart(2,'0'); const ss=String(x.getUTCSeconds()).padStart(2,'0'); return `${hh}:${mm}:${ss}`;}catch{return '';} }
  function render(rows){
    tbody.innerHTML = '';
    (rows||[]).forEach(r => {
      const tr = document.createElement('tr');
      const td = (t)=>{ const x=document.createElement('td'); x.textContent=t==null?'':String(t); return x; };
      const date = r.date || (r.timestamp ? fmtDate(r.timestamp) : '');
      const time = r.time || (r.timestamp ? fmtTime(r.timestamp) : '');
      tr.appendChild(td(date));
      tr.appendChild(td(time));
      tr.appendChild(td(r.from));
      tr.appendChild(td(r.to));
      tr.appendChild(td(r.type));
      tr.appendChild(td(r.status));
      tr.appendChild(td(r.agent||''));
      tr.appendChild(td(r.answeredBy||''));
      tr.appendChild(td(r.durationSec!=null? r.durationSec : ''));
      tbody.appendChild(tr);
    });
    if (summaryEl) summaryEl.textContent = `${rows.length} result(s)`;
  }

  async function load(){
    const q = buildQuery();
    const r = await fetch('/reports/calls' + (q ? ('?' + q) : ''));
    const j = await r.json();
    render(j.rows || []);
  }

  function toCSV(rows){
    const header = ['date','time','from','to','type','status','agent','answeredBy','durationSec'];
    const lines = [header.join(',')].concat((rows||[]).map(r => header.map(h => {
      const v = r[h];
      const s = v==null ? '' : String(v);
      return '"' + s.replace(/"/g,'""') + '"';
    }).join(',')));
    return lines.join('\n');
  }

  if (refreshBtn) refreshBtn.addEventListener('click', load);
  [startEl,endEl,dirEl,statusEl,qEl].forEach(el => { if(el) el.addEventListener('change', load); });
  if (exportBtn) exportBtn.addEventListener('click', async ()=>{
    try {
      const q = buildQuery();
      const r = await fetch('/reports/calls' + (q ? ('?' + q) : ''));
      const j = await r.json();
      const csv = toCSV(j.rows||[]);
      const blob = new Blob([csv], { type: 'text/csv;charset=utf-8;' });
      const url = URL.createObjectURL(blob);
      const a = document.createElement('a');
      a.href = url; a.download = 'call-report.csv'; a.click();
      setTimeout(()=> URL.revokeObjectURL(url), 500);
    } catch (e) { console.warn('export failed', e); }
  });

  load();
})();
