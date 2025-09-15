(function(){
  const nameEl = document.getElementById('u-name');
  const passEl = document.getElementById('u-pass');
  const adminEl = document.getElementById('u-admin');
  const createBtn = document.getElementById('u-create');
  const tbody = document.querySelector('#u-table tbody');
  const statusEl = document.getElementById('status');

  function status(s){ if(statusEl) statusEl.textContent = s || ''; }

  async function load(){ try { const r=await fetch('/api/users'); const j=await r.json(); render(j.users||[]); } catch(e){ status('Failed to load users'); } }
  function render(list){ tbody.innerHTML=''; (list||[]).forEach(u=>{ const tr=document.createElement('tr'); const td=(t)=>{ const x=document.createElement('td'); x.textContent=t; return x; };
    tr.appendChild(td(u.username)); tr.appendChild(td(u.isAdmin?'Yes':'No'));
    const act=document.createElement('td');
    const del=document.createElement('button'); del.textContent='Delete'; del.onclick=async()=>{ if(!confirm('Delete user '+u.username+'?')) return; await fetch('/api/users/'+encodeURIComponent(u.username), { method:'DELETE' }); load(); };
    const reset=document.createElement('button'); reset.textContent='Reset Password'; reset.style.marginLeft='8px'; reset.onclick=async()=>{ const np=prompt('New password for '+u.username); if(!np) return; await fetch('/api/users/'+encodeURIComponent(u.username)+'/password', { method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({ password: np }) }); alert('Updated'); };
    act.appendChild(del); act.appendChild(reset); tr.appendChild(act); tbody.appendChild(tr); }); }

  if (createBtn) createBtn.addEventListener('click', async ()=>{
    const username=(nameEl&&nameEl.value||'').trim(); const password=(passEl&&passEl.value||''); const isAdmin=!!(adminEl&&adminEl.checked);
    if(!username||!password){ status('username and password required'); return; }
    status('Creating…');
    const r = await fetch('/api/users', { method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({ username, password, isAdmin }) });
    const j = await r.json(); if(!r.ok){ status(j&&j.error||'Failed'); return; }
    status('Created'); nameEl.value=''; passEl.value=''; adminEl.checked=false; load();
  });

  load();
})();

