document.addEventListener('DOMContentLoaded', () => {
  const original = document.getElementById('requestForm');
  const form = document.getElementById('mergeOnlyForm');
  const newMode = document.getElementById('modeNew');
  const mergeMode = document.getElementById('modeMerge');
  const type = document.getElementById('merge_only_type');
  const name = document.getElementById('merge_only_name');
  const client = document.getElementById('merge_only_client');
  const sources = document.getElementById('mergeOnlySources');
  const add = document.getElementById('addMergeSource');
  const message = document.getElementById('mergeOnlyMessage');
  let choices = [], choicesVersion = 0, namesVersion = 0, clientsVersion = 0;
  let validName = false, validClient = false;
  function setMode(merge) {
    form.classList.toggle('hidden', !merge); original.classList.toggle('hidden', merge);
    newMode.setAttribute('aria-pressed', String(!merge)); mergeMode.setAttribute('aria-pressed', String(merge));
    newMode.className = merge ? 'add-criteria-button' : 'submit-button';
    mergeMode.className = merge ? 'submit-button' : 'add-criteria-button';
  }
  newMode.addEventListener('click', () => setMode(false));
  mergeMode.addEventListener('click', () => setMode(true));
  function addRow() {
    if (sources.children.length >= 4) return;
    const row = document.createElement('div'); row.className = 'merge-source-row';
    const select = document.createElement('select'); select.required = true;
    select.setAttribute('aria-label', `Previous request ${sources.children.length + 1}`);
    const remove = document.createElement('button'); remove.type = 'button'; remove.className = 'remove-criteria'; remove.setAttribute('aria-label', 'Remove previous request'); remove.title = 'Remove previous request'; remove.innerHTML = '<i class="bi bi-trash" aria-hidden="true"></i>';
    remove.addEventListener('click', () => { if (sources.children.length > 2) { row.remove(); refresh(); } });
    row.append(select, remove); sources.append(row); refresh();
  }
  function refresh() {
    [...sources.children].forEach((row, index) => {
      const select = row.querySelector('select'), selected = select.value;
      select.replaceChildren(new Option(`Select request ${index + 1}`, ''));
      choices.forEach(item => select.add(new Option(item.name + (type.value === 'Doordash' ? ` — ${item.email_only ? 'Email only' : 'ESP-wise'}` : ''), item.name)));
      select.value = selected; row.querySelector('button').disabled = sources.children.length <= 2;
    });
    add.disabled = sources.children.length >= 4;
  }
  add.addEventListener('click', addRow); addRow(); addRow();
  type.addEventListener('change', async () => {
    const version = ++choicesVersion; choices = []; refresh();
    if (!type.value) return;
    try {
      const response = await fetch(`/api/merge-only-sources?request_type=${encodeURIComponent(type.value)}`);
      if (!response.ok) throw new Error('Unable to load previous requests.');
      const data = await response.json(); if (version !== choicesVersion) return;
      choices = data.items; refresh();
    } catch (e) { if (version === choicesVersion) { message.textContent = e.message; message.className = 'message error'; } }
  });
  async function checkName(field, statusId, endpoint, version, currentVersion, setValid) {
    const status = document.getElementById(statusId), value = field.value.trim();
    setValid(false); status.textContent = ''; status.className = 'name-status'; field.classList.remove('error-input');
    if (!/^[A-Za-z0-9_]+$/.test(value)) return;
    status.textContent = 'Checking…'; status.className = 'name-status checking';
    try {
      const parameter = endpoint === '/api/check-client-name' ? 'client_name' : 'name';
      const result = await (await fetch(`${endpoint}?${parameter}=${encodeURIComponent(value)}`)).json();
      if (version !== currentVersion()) return;
      setValid(!!result.available); status.textContent = result.available ? 'Available' : (result.error || 'Already used');
      status.className = `name-status ${result.available ? 'available' : 'taken'}`;
      field.classList.toggle('error-input', !result.available);
    } catch (_) { if (version === currentVersion()) { status.textContent = 'Check failed'; status.className = 'name-status error'; } }
  }
  name.addEventListener('input', () => checkName(name, 'mergeOnlyNameStatus', '/api/check-name', ++namesVersion, () => namesVersion, v => {validName = v;}));
  client.addEventListener('input', () => checkName(client, 'mergeOnlyClientStatus', '/api/check-client-name', ++clientsVersion, () => clientsVersion, v => {validClient = v;}));
  form.addEventListener('submit', async event => {
    event.preventDefault(); const selected = [...sources.querySelectorAll('select')].map(s => s.value);
    if (!validName || !validClient) { message.textContent = 'Use an available request name and client name.'; message.className = 'message error'; return; }
    if (selected.some(s => !s) || new Set(selected.map(s => s.toLowerCase())).size !== selected.length) { message.textContent = 'Select different completed requests for each entry.'; message.className = 'message error'; return; }
    const btn = form.querySelector('[type=submit]'); btn.disabled = true; message.textContent = 'Submitting…';
    try {
      const response = await fetch('/api/submit-merge-only', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({request_name:name.value.trim(), client_name:client.value.trim(), request_type:type.value, sources:selected})});
      const result = await response.json();
      if (!response.ok || !result.ok) throw new Error(result.error || 'Unable to submit.');
      message.className = 'message success'; message.textContent = 'Merge request submitted successfully.';
      form.reset(); choices = []; validName = validClient = false; refresh();
    } catch (e) { message.className = 'message error'; message.textContent = e.message; }
    finally { btn.disabled = false; }
  });
});
