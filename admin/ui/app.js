// Workflow admin UI. Plain script, no framework, no third-party code. Every
// value from the server goes on the page as text (the el helper), never as
// HTML: run errors and labels are written by applications and may hold
// anything. Every call goes to the admin JSON API this page is served
// beside; writes send Content-Type: application/json, which the API needs.
'use strict';

(function () {
  // API is the handler's mount point: this page is at <mount>/ui/.
  const API = location.pathname.replace(/ui\/[^/]*$/, '');
  const STATUSES = ['queued', 'running', 'waiting', 'done', 'failed', 'changed', 'cancelled'];
  const CONFIRM_MS = 3000;
  const main = document.getElementById('main');
  let features = null; // operation -> supported

  function el(tag, attrs, ...children) {
    const n = document.createElement(tag);
    for (const [k, v] of Object.entries(attrs || {})) {
      if (v === undefined || v === null || v === false) continue;
      if (k.startsWith('on')) n.addEventListener(k.slice(2), v);
      else if (k === 'class') n.className = v;
      else if (k === 'value') n.value = v;
      else n.setAttribute(k, v === true ? '' : String(v));
    }
    for (const c of children.flat()) {
      if (c === undefined || c === null || c === false) continue;
      n.append(c instanceof Node ? c : document.createTextNode(String(c)));
    }
    return n;
  }

  async function api(method, path, body) {
    const init = { method, credentials: 'same-origin', headers: { Accept: 'application/json' } };
    if (method !== 'GET') {
      init.headers['Content-Type'] = 'application/json';
      init.body = JSON.stringify(body === undefined ? {} : body);
    }
    const res = await fetch(API + path, init);
    let data = null;
    try { data = await res.json(); } catch (_) { /* not JSON */ }
    if (!res.ok) {
      const err = new Error(data && data.error ? data.error.message : res.status + ' ' + res.statusText);
      err.status = res.status;
      throw err;
    }
    return data;
  }

  let toastTimer = 0;
  function toast(msg, bad) {
    const t = document.getElementById('toast');
    t.textContent = msg;
    t.className = 'toast show' + (bad ? ' bad' : '');
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => { t.className = 'toast'; }, bad ? 7000 : 2500);
  }

  const supported = (op) => features === null || features[op] === true;
  const time = (s) => (s ? new Date(s).toLocaleString() : '');
  const badge = (s) => el('span', { class: 'badge s-' + s }, s);
  const runLink = (id) => el('a', { href: '#/run/' + encodeURIComponent(id), class: 'mono' }, id);

  // button makes an action button; danger buttons ask for a second click.
  function button(label, fn, opts) {
    opts = opts || {};
    const b = el('button', { class: 'btn' + (opts.danger ? ' danger' : '') + (opts.primary ? ' primary' : ''), type: 'button',
      disabled: opts.op && !supported(opts.op), title: opts.op && !supported(opts.op) ? 'this backend cannot do ' + opts.op : null }, label);
    let armed = 0;
    b.addEventListener('click', async () => {
      if (opts.danger && !armed) {
        b.classList.add('armed');
        b.textContent = 'Click again: ' + label;
        armed = setTimeout(() => { armed = 0; b.classList.remove('armed'); b.textContent = label; }, CONFIRM_MS);
        return;
      }
      clearTimeout(armed); armed = 0;
      b.disabled = true;
      try { await fn(); } catch (e) { toast(e.message, true); } finally { b.disabled = false; b.classList.remove('armed'); b.textContent = label; }
    });
    return b;
  }

  function errorBox(title, err) {
    return el('div', { class: 'error-box' }, el('div', { class: 'title' }, title),
      el('pre', { class: 'mono' }, err.message), err.code ? el('div', { class: 'small muted' }, 'codes: ' + err.code) : null);
  }

  function failView(e) {
    main.replaceChildren(errorBox('Could not load this view', { message: e.message }));
  }

  function table(head, rows, rowClass) {
    return el('table', {}, el('thead', {}, el('tr', {}, head.map((h) => el('th', {}, h)))),
      el('tbody', {}, rows.length ? rows.map((r, i) => el('tr', { class: rowClass ? rowClass(i) : null }, r.map((c) => el('td', {}, c))))
        : el('tr', {}, el('td', { colspan: head.length, class: 'muted' }, 'Nothing here.'))));
  }

  // --- views ---

  function params() {
    const h = location.hash.replace(/^#/, '');
    const [path, qs] = h.split('?');
    return { parts: path.split('/').filter(Boolean).map(decodeURIComponent), q: new URLSearchParams(qs || '') };
  }

  async function route() {
    const { parts, q } = params();
    const view = parts[0] || 'changed';
    for (const a of document.querySelectorAll('#nav a')) a.classList.toggle('active', a.dataset.view === view || (view === 'run' && a.dataset.view === 'runs'));
    main.replaceChildren(el('p', { class: 'muted pad' }, 'Loading…'));
    try {
      if (features === null) await loadFeatures();
      switch (view) {
        case 'queues': return await queuesView();
        case 'runs': return await runsView('runs', q, 'Runs');
        case 'failures': return await runsView('failures', q, 'Failures');
        case 'changed': return await runsView('changed', q, 'Changed runs');
        case 'run': return await runView(parts[1]);
        case 'schedules': return await schedulesView();
        case 'system': return await systemView();
        default: main.replaceChildren(el('p', { class: 'pad' }, 'No such view.'));
      }
    } catch (e) { failView(e); }
  }

  async function loadFeatures() {
    try {
      const f = await api('GET', '/features');
      features = {};
      for (const o of f.operations) features[o.operation] = o.supported;
    } catch (_) { features = null; }
  }

  async function runsView(kind, q, title) {
    const qs = new URLSearchParams();
    for (const k of ['flow', 'status', 'label', 'after', 'limit']) for (const v of q.getAll(k)) if (v) qs.append(k, v);
    const page = await api('GET', '/' + kind + (qs.toString() ? '?' + qs : ''));
    const flow = el('input', { placeholder: 'flow', value: q.get('flow') || '' });
    const status = el('select', {}, el('option', { value: '' }, 'any status'), STATUSES.map((s) => el('option', { value: s, selected: q.get('status') === s }, s)));
    const label = el('input', { placeholder: 'label key=value', value: q.get('label') || '' });
    const apply = () => {
      const n = new URLSearchParams();
      if (flow.value) n.set('flow', flow.value);
      if (kind === 'runs' && status.value) n.set('status', status.value);
      if (label.value) n.set('label', label.value);
      location.hash = '#/' + kind + (n.toString() ? '?' + n : '');
    };
    const filters = el('div', { class: 'row' }, flow, kind === 'runs' ? status : null, label, button('Filter', async () => apply()));
    const rows = page.runs.map((r) => [runLink(r.id), r.flow, badge(r.status), 'v' + r.pin, String(r.attempt), r.waitingFor || '',
      r.error ? el('span', { class: 'err-text' }, r.error.message) : '', time(r.created)]);
    const pager = el('div', { class: 'pager' });
    if (q.get('after')) pager.append(el('a', { href: '#/' + kind }, 'First page'));
    if (page.next) {
      const n = new URLSearchParams(q); n.set('after', page.next);
      pager.append(el('a', { href: '#/' + kind + '?' + n }, 'Next page'));
    }
    const intro = kind === 'changed'
      ? el('p', { class: 'muted' }, 'A changed run stopped because the code deployed now no longer makes the calls its history saved. Open one to see the first difference and what to do.')
      : null;
    main.replaceChildren(el('h1', {}, title), intro, filters,
      table(['Run', 'Flow', 'Status', 'Pin', 'Attempt', 'Waiting for', 'Error', 'Created'], rows,
        (i) => (page.runs[i].status === 'changed' || page.runs[i].status === 'failed' ? 'hl' : null)), pager);
  }

  async function runView(id) {
    const r = await api('GET', '/runs/' + encodeURIComponent(id));
    const out = [el('h1', {}, 'Run ', el('span', { class: 'mono' }, r.id), ' ', badge(r.status))];
    if (r.error) out.push(errorBox(r.status === 'changed' ? 'Changed: the code no longer matches this run' : 'Error', r.error));
    if (r.advice) out.push(adviceBox(r));
    out.push(el('div', { class: 'panel' }, el('dl', { class: 'kv' },
      kv('Flow', r.flow), kv('Key', r.key), kv('Pinned to', 'version ' + r.pin), kv('Started on', 'version ' + r.version),
      kv('Generation', r.generation), kv('Attempt', r.attempt), kv('Queue', r.queue), kv('Source', r.source),
      kv('Waiting for', r.waitingFor), kv('Due at', time(r.dueAt)), kv('Node', r.node), kv('Parent', r.parent ? runLink(r.parent) : ''),
      kv('Labels', r.labels ? Object.entries(r.labels).map(([k, v]) => k + '=' + v).join(', ') : ''),
      kv('Created', time(r.created)), kv('Ended', time(r.ended)))));
    out.push(el('div', { class: 'row' },
      button('Resume', async () => { await api('POST', '/runs/' + enc(r.id) + '/resume'); toast('Resumed'); route(); }, { op: 'resume' }),
      button('Cancel', async () => { await api('POST', '/runs/' + enc(r.id) + '/cancel'); toast('Cancelled'); route(); }, { op: 'cancel', danger: true })));
    if (r.input !== undefined) out.push(el('h2', {}, 'Input'), el('pre', { class: 'json mono' }, JSON.stringify(r.input, null, 2)));
    if (r.output !== undefined) out.push(el('h2', {}, 'Output'), el('pre', { class: 'json mono' }, JSON.stringify(r.output, null, 2)));
    out.push(el('h2', {}, 'Calls'));
    if (!r.history) out.push(el('p', { class: 'muted' }, 'This backend cannot show a run\'s calls.'));
    else out.push(callsTable(r.calls || []));
    if (r.untaken && r.untaken.length) out.push(el('p', { class: 'muted' }, 'Signals kept and not taken yet: ' + r.untaken.join(', ')));
    if (r.children && r.children.length) {
      out.push(el('h2', {}, 'Children'), table(['Run', 'Started by'], r.children.map((c) => [runLink(c.run), c.record + (c.detached ? ' (detached)' : '')])));
    }
    if (r.attempts && r.attempts.length) {
      out.push(el('h2', {}, 'Earlier attempts'), table(['Attempt', 'Reset from', 'Status then', 'Ended'], r.attempts.map((a) => [String(a.n), a.from, badge(a.status), time(a.ended)])));
    }
    if (r.events && r.events.length) out.push(el('h2', {}, 'Events'), callsTable(r.events));
    out.push(resetPanel(r), movePanel(r), sendPanel(r));
    main.replaceChildren(...out);
  }

  const enc = encodeURIComponent;
  function kv(k, v) { return v === '' || v === undefined || v === null ? [] : [el('dt', {}, k), el('dd', {}, v)]; }

  function adviceBox(r) {
    const a = r.advice;
    return el('div', { class: 'advice' }, el('div', { class: 'title' }, 'What to do'), el('div', {}, a.summary),
      el('ol', {}, a.steps.map((s) => el('li', { class: s.supported ? '' : 'off' }, el('span', { class: 'step' }, s.title), ': ', s.detail,
        s.supported ? '' : el('span', { class: 'muted' }, ' (this backend cannot do it)')))));
  }

  function callsTable(calls) {
    return table(['Key', 'Kind', 'Action', 'Status', 'Attempt', 'Tries', 'Error', 'Started', 'Ended'],
      calls.map((c) => [el('span', { class: 'mono' }, c.key), c.kind, c.action || '', badge(c.status), String(c.attempt), c.tries ? String(c.tries) : '',
        c.error ? el('span', { class: 'err-text' }, c.error.message) : '', time(c.started || c.at), time(c.ended)]));
  }

  function resetPanel(r) {
    const from = el('select', {}, el('option', { value: '~start' }, 'the start (~start)'), el('option', { value: '~body' }, 'the body of a plain job (~body)'),
      (r.calls || []).filter((c) => c.kind !== 'signal').map((c) => el('option', { value: c.key }, c.key + ' (' + c.kind + ')')));
    const keepDone = el('input', { type: 'checkbox' });
    const dropSignals = el('input', { type: 'checkbox' });
    const plan = el('div');
    const body = () => ({ from: from.value, keepDone: keepDone.checked, dropSignals: dropSignals.checked });
    const preview = button('Preview', async () => {
      const q = new URLSearchParams({ from: from.value });
      if (keepDone.checked) q.set('keep_done', '1');
      if (dropSignals.checked) q.set('drop_signals', '1');
      const p = await api('GET', '/runs/' + enc(r.id) + '/reset-plan?' + q);
      plan.replaceChildren(
        el('p', {}, 'Starts attempt ' + p.attempt + ' from ' + p.from + (p.why ? ' (' + p.why + ')' : '') + '. Kept: ' + (p.kept.length ? p.kept.join(', ') : 'nothing') + '.'),
        table(['Runs again', 'Kind', 'Action', 'Status', 'Key it sends', 'No key'], p.again.map((c) => [el('span', { class: 'mono' }, c.key), c.kind, c.action || '', c.status,
          el('span', { class: 'mono' }, c.newKey || ''), c.noKey ? el('span', { class: 'err-text' }, 'sent again with nothing to dedupe it') : ''])),
        (p.notes || []).map((n) => el('p', { class: 'muted small' }, n)),
        el('div', { class: 'row' }, button('Reset now', async () => {
          await api('POST', '/runs/' + enc(r.id) + '/reset', body()); toast('Reset'); route();
        }, { op: 'reset', danger: true })));
    }, { op: 'plan-reset' });
    return el('div', { class: 'panel' }, el('h2', {}, 'Reset'),
      el('div', { class: 'row' }, 'From', from, el('label', {}, keepDone, ' keep done children'), el('label', {}, dropSignals, ' drop taken signals'), preview), plan);
  }

  function movePanel(r) {
    const v = el('input', { type: 'number', min: '1', value: String(r.pin) });
    return el('div', { class: 'panel' }, el('h2', {}, 'Move to another version'),
      el('div', { class: 'row' }, 'Version', v, button('Move', async () => {
        await api('POST', '/runs/' + enc(r.id) + '/move', { version: Number(v.value) }); toast('Moved'); route();
      }, { op: 'move' })));
  }

  function sendPanel(r) {
    const sig = el('input', { placeholder: 'signal name' });
    const val = el('input', { placeholder: 'value as JSON', class: 'mono' });
    return el('div', { class: 'panel' }, el('h2', {}, 'Send a signal'),
      el('div', { class: 'row' }, sig, val, button('Send', async () => {
        let value = null;
        if (val.value.trim() !== '') { try { value = JSON.parse(val.value); } catch (_) { throw new Error('the value is not JSON'); } }
        await api('POST', '/runs/' + enc(r.id) + '/send', { signal: sig.value, value }); toast('Sent'); route();
      }, { op: 'send' })));
  }

  async function queuesView() {
    const st = await api('GET', '/queues');
    const rows = st.queues.map((q) => [q.name || '(default)', String(q.queued), String(q.running), String(q.waiting), String(q.failed), String(q.changed),
      time(q.oldestDue), q.paused ? 'paused' : '',
      q.paused ? button('Resume', async () => { await api('POST', '/resume', { queue: q.name }); route(); }, { op: 'pause' })
        : button('Pause', async () => { await api('POST', '/pause', { queue: q.name }); route(); }, { op: 'pause', danger: true })]);
    main.replaceChildren(el('h1', {}, 'Queues'),
      table(['Queue', 'Queued', 'Running', 'Waiting', 'Failed', 'Changed', 'Oldest due', 'State', ''], rows),
      st.truncated ? el('p', { class: 'muted small' }, 'Counted the first ' + st.scanned + ' live runs only.') : null);
  }

  async function schedulesView() {
    const d = await api('GET', '/schedules');
    const path = (s) => '/schedules/' + enc(s.flow) + '/' + enc(s.name);
    const rows = d.schedules.map((s) => [s.flow, s.name, el('span', { class: 'mono' }, s.expr), s.zone, s.misfire, time(s.next), time(s.lastTick),
      s.lastRun ? runLink(s.lastRun) : '', s.paused ? 'paused' : '',
      el('span', { class: 'row' },
        button('Run now', async () => { const res = await api('POST', path(s) + '/trigger'); toast('Started ' + res.run); route(); }, { op: 'schedules' }),
        s.paused ? button('Resume', async () => { await api('POST', path(s) + '/resume'); route(); }, { op: 'schedules' })
          : button('Pause', async () => { await api('POST', path(s) + '/pause'); route(); }, { op: 'schedules', danger: true }))]);
    main.replaceChildren(el('h1', {}, 'Schedules'), table(['Flow', 'Name', 'Spec', 'Zone', 'Misfire', 'Next', 'Last tick', 'Last run', 'State', ''], rows));
  }

  async function systemView() {
    const out = [el('h1', {}, 'System')];
    const part = async (title, fn) => {
      out.push(el('h2', {}, title));
      try { out.push(await fn()); } catch (e) { out.push(el('p', { class: 'muted' }, e.message)); }
    };
    await part('Health', async () => {
      const h = await api('GET', '/health');
      return el('div', { class: 'panel' }, h.ok ? 'The backend answers. Its clock: ' + time(h.at) + '.' : 'Not healthy.',
        h.stranded.length ? el('p', { class: 'err-text' }, 'Stranded: ' + h.stranded.map((v) => v.flow + ' v' + v.pin + ': ' + v.runs + ' runs').join('; ')) : '');
    });
    await part('Live runs per version', async () => {
      const d = await api('GET', '/versions');
      return table(['Flow', 'Pinned version', 'Live runs', 'Served', 'Oldest due'], d.versions.map((v) => [v.flow, 'v' + v.pin, String(v.runs),
        v.served ? 'yes' : el('span', { class: 'err-text' }, 'no body registered'), time(v.oldestDue)]));
    });
    await part('Nodes', async () => {
      const d = await api('GET', '/nodes');
      return table(['Node', 'Serves', 'Seen'], d.nodes.map((n) => [n.node, Object.entries(n.flows).map(([f, vs]) => f + ' v' + vs.join(',')).join('; '), time(n.seen)]));
    });
    await part('Pauses', async () => {
      const d = await api('GET', '/pauses');
      return table(['Queue', 'Flow', ''], d.paused.map((p) => [p.queue || '', p.flow || '',
        button('Resume', async () => { await api('POST', '/resume', p); route(); }, { op: 'pause' })]));
    });
    await part('Abilities', async () => {
      const f = await api('GET', '/features');
      return table(['Operation', 'Supported', 'Missing ability'], f.operations.map((o) => [o.operation, o.supported ? 'yes' : 'no', o.missing || '']));
    });
    main.replaceChildren(...out);
  }

  document.getElementById('refresh').addEventListener('click', route);
  window.addEventListener('hashchange', route);
  route();
})();
