(function(){
  const form = document.getElementById('form');
  const user = document.getElementById('username');
  const pw = document.getElementById('password');
  const err = document.getElementById('err');
  form.addEventListener('submit', async (e)=>{
    e.preventDefault(); err.textContent='';
    try {
      const r = await fetch('/auth/login', { method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({ username:user.value.trim(), password: pw.value }) });
      const j = await r.json();
      if (!r.ok) { err.textContent = j && j.error || 'Sign in failed'; return; }
      location.href = '/';
    } catch (e) { err.textContent = 'Network error'; }
  });
})();

