// Workflow admin UI. Plain script, no framework, no third-party code. Every
// value from the server goes on the page as text (the el helper), never as
// HTML: run errors and labels are written by applications and may hold
// anything. Every call goes to the admin JSON API this page is served
// beside; writes send Content-Type: application/json, which the API needs.
'use strict';

(function () {
  // apiBase is the handler's mount point from the page's path, which is
  // <mount>/ui/ or <mount>/ui/index.html: "/admin", or "" at the root. It
  // never ends in a slash, since every API path starts with one: a double
  // slash would be redirected by the server, or read as another host.
  // ui_path_test.go reads this line: keep it on one line.
  function apiBase(pathname) { return pathname.replace(/\/ui\/[^/]*$/, ''); }
  const API = apiBase(location.pathname);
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
    for (const c of children.flat(Infinity)) {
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
      err.forward = data && data.error && data.error.forward;
      throw err;
    }
    return data;
  }

  // put shows kids, lists of them too, in place of what node had: the browser's
  // own replaceChildren prints a list as text.
  const put = (node, ...kids) => node.replaceChildren(...el('div', {}, kids).childNodes);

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
      try { await fn(); } catch (e) { if (e.forward) main.prepend(refusalBox(label + ' is refused', e)); else toast(e.message, true); } finally { b.disabled = false; b.classList.remove('armed'); b.textContent = label; }
    });
    return b;
  }

  // errorText is the text of an error in a row, and what it does not know.
  function errorText(err) {
    return err ? [el('span', { class: 'err-text' }, err.message), err.since ? el('span', { class: 'small muted' }, err.since) : ''] : '';
  }

  function errorBox(title, err) {
    return el('div', { class: 'error-box' }, el('div', { class: 'title' }, title),
      el('pre', { class: 'mono' }, err.message), err.since ? el('div', {}, err.since) : null, err.code ? el('div', { class: 'small muted' }, 'codes: ' + err.code) : null);
  }

  // effectsTable is what a run and its family did, and what is known of each.
  function effectsTable(effects, hidden) {
    return el('div', {}, table(['What', 'State', 'By', 'Attempt', 'Run'], effects.map((x) => [el('span', { class: 'mono' }, x.name), x.state, el('span', { class: 'mono' }, x.by || ''),
      x.attempt ? String(x.attempt) : '', x.run ? runLink(x.run) : ''])), hidden ? el('p', { class: 'muted small' }, 'And ' + hidden + ' more, in runs you may not see.') : '');
  }

  // refusalBox shows a refusal; one about a run that gave something back lists
  // what was done and the ways on.
  function refusalBox(title, e) {
    const f = e.forward;
    if (!f) return errorBox(title, { message: e.message });
    const lines = (xs) => el('ul', {}, (xs || []).map((x) => el('li', {}, x)));
    return el('div', { class: 'error-box' }, el('div', { class: 'title' }, title), el('div', {}, f.hidden ? e.message : 'A run only goes forward once something of it was given back.'),
      lines(f.why), el('div', { class: 'title' }, 'What was done'), effectsTable(f.effects || [], f.hidden),
      f.ways && f.ways.length ? [el('div', { class: 'title' }, 'Ways on'), lines(f.ways)] : []);
  }

  function failView(e) {
    put(main, errorBox('Could not load this view', { message: e.message }));
  }

  // table is one table in a box of its own: what is wider than the screen scrolls in there.
  function table(head, rows, rowClass) {
    return el('div', { class: 'wide' }, el('table', {}, el('thead', {}, el('tr', {}, head.map((h) => el('th', {}, h)))),
      el('tbody', {}, rows.length ? rows.map((r, i) => el('tr', { class: rowClass ? rowClass(i) : null }, r.map((c) => el('td', {}, c))))
        : el('tr', {}, el('td', { colspan: head.length, class: 'muted' }, 'Nothing here.')))));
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
    put(main, el('p', { class: 'muted pad' }, 'Loading…'));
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
        default: put(main, el('p', { class: 'pad' }, 'No such view.'));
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
      errorText(r.error), time(r.created)]);
    const pager = el('div', { class: 'pager' });
    if (q.get('after')) {
      const f = new URLSearchParams(q); f.delete('after');
      pager.append(el('a', { href: '#/' + kind + (f.toString() ? '?' + f : '') }, 'First page'));
    }
    if (page.next) {
      const n = new URLSearchParams(q); n.set('after', page.next);
      pager.append(el('a', { href: '#/' + kind + '?' + n }, 'Next page'));
    }
    const intro = kind === 'changed'
      ? el('p', { class: 'muted' }, 'A changed run stopped because the code deployed now no longer makes the calls its history saved. Open one to see the first difference and what to do.')
      : null;
    put(main, el('h1', {}, title), intro, filters, damaged(page),
      table(['Run', 'Flow', 'Status', 'Pin', 'Attempt', 'Waiting for', 'Error', 'Created'], rows,
        (i) => (page.runs[i].status === 'changed' || page.runs[i].status === 'failed' ? 'hl' : null)), pager);
  }

  async function runView(id) {
    const r = await api('GET', '/runs/' + encodeURIComponent(id));
    const out = [el('h1', {}, 'Run ', el('span', { class: 'mono' }, r.id), ' ', badge(r.status))];
    if (r.error) out.push(errorBox(stopTitle(r), r.error));
    if (r.advice) out.push(adviceBox(r));
    if (r.limit) out.push(limitBox(r.limit));
    if (r.cancelWait) out.push(cancelBox(r.cancelWait));
    out.push(el('div', { class: 'panel' }, el('dl', { class: 'kv' },
      kv('Flow', r.flow), kv('Key', r.key), kv('Pinned to', 'version ' + r.pin), kv('Started on', 'version ' + r.version),
      kv('Generation', r.generation), kv('Attempt', r.attempt), kv('Queue', r.queue), kv('Source', r.source),
      kv('Waiting for', r.waitingFor), kv('Due at', time(r.dueAt)), kv('Node', r.node), kv('Parent', r.parent ? runLink(r.parent) : ''),
      kv('Labels', r.labels ? Object.entries(r.labels).map(([k, v]) => k + '=' + v).join(', ') : ''),
      r.bodyUnknown ? kv('Its work', el('span', { class: 'err-text' }, 'may have happened')) : [],
      r.undoBegan ? kv('Undo', el('span', { class: 'err-text' }, 'one began: calls that show as done may have been given back since (undo.Plan tells)')) : [],
      r.parent ? kv('Above', 'a run above may have given back what this one did (undo.Plan of the topmost run tells)') : [],
      kv('Created', time(r.created)), kv('Ended', time(r.ended)))));
    out.push(el('div', { class: 'row' },
      r.job ? null : button('Resume', async () => { await api('POST', '/runs/' + enc(r.id) + '/resume'); toast('Resumed'); route(); }, { op: 'resume' }),
      button('Cancel', async () => { await api('POST', '/runs/' + enc(r.id) + '/cancel'); toast('Cancelled'); route(); }, { op: 'cancel', danger: true })));
    if (r.input !== undefined) out.push(el('h2', {}, 'Input'), el('pre', { class: 'json mono' }, JSON.stringify(r.input, null, 2)));
    if (r.output !== undefined) out.push(el('h2', {}, 'Output'), el('pre', { class: 'json mono' }, JSON.stringify(r.output, null, 2)));
    // The reset panel is made first so the calls pager can add each page it
    // fetches to the panel's "From" list.
    const reset = resetPanel(r);
    out.push(el('h2', {}, 'Calls'));
    if (!r.history) out.push(el('p', { class: 'muted' }, 'This backend cannot show a run\'s calls.'));
    else out.push(callsPager(r, reset.addCalls));
    if (r.untaken && r.untaken.length) out.push(el('p', { class: 'muted' }, 'Signals kept and not taken yet: ' + r.untaken.join(', ')));
    if (r.children && r.children.length) {
      out.push(el('h2', {}, 'Children'), table(['Run', 'Started by'], r.children.map((c) => [runLink(c.run), c.record + (c.detached ? ' (detached)' : '')])));
    }
    if (r.attempts && r.attempts.length) {
      out.push(el('h2', {}, 'Earlier attempts'), table(['Attempt', 'Reset from', 'Status then', 'Ended'], r.attempts.map((a) => [String(a.n), a.from, badge(a.status), time(a.ended)])));
    }
    if (r.events && r.events.length) out.push(el('h2', {}, 'Events'), callsTable(r.events));
    if (r.status !== 'cancelled') out.push(reset.el); // such a run is never reset
    out.push(movePanel(r), sendPanel(r));
    put(main, ...out);
  }

  const enc = encodeURIComponent;
  function kv(k, v) { return v === '' || v === undefined || v === null ? [] : [el('dt', {}, k), el('dd', {}, v)]; }

  function adviceBox(r) {
    const a = r.advice;
    return el('div', { class: 'advice' }, el('div', { class: 'title' }, 'What to do'), el('div', {}, a.summary),
      el('ol', {}, a.steps.map((s) => el('li', { class: s.supported ? '' : 'off' }, el('span', { class: 'step' }, s.title), ': ', s.detail,
        s.supported ? '' : el('span', { class: 'muted' }, ' (this backend cannot do it)')))));
  }

  // limitBox says who holds the full limit a run waits for.
  function limitBox(w) {
    const box = el('div', { class: 'limit ' + (w.forever ? 'error-box' : 'advice') }, el('div', { class: 'title' }, 'Waits at the full limit ' + w.key), el('div', {}, w.summary));
    if (w.holders && w.holders.length) {
      box.append(table(['Held by', 'Flow', 'Status', 'Waits for its child'], w.holders.map((h) => [runLink(h.run), h.flow, badge(h.status), h.above ? 'this run, or one above it' : h.child || ''])));
    }
    const more = w.held - (w.holders || []).length - (w.hidden || 0);
    if (w.hidden) box.append(el('div', { class: 'muted small' }, w.hidden + ' more that you may not see'));
    if (more > 0) box.append(el('div', { class: 'muted small' }, more + ' more not listed'));
    return box;
  }

  // cancelBox says which running calls a cancel waits for.
  function cancelBox(w) {
    return el('div', { class: 'advice' }, el('div', { class: 'title' }, 'Asked to cancel'), el('div', {}, w.summary));
  }

  // stopTitle is what a run's error is about: a changed run stopped over its
  // code, or over a question only an operator answers.
  function stopTitle(r) {
    if (r.status !== 'changed') return 'Error';
    return (r.error.code || '').split('+').includes('unsettled') ? 'Stopped: an operator decides how it goes on' : 'Changed: the code no longer matches this run';
  }

  function callsTable(calls) {
    return table(['Key', 'Kind', 'Action', 'Status', 'Attempt', 'Tries', 'Error', 'Started', 'Ended'],
      calls.map((c) => [el('span', { class: 'mono key' }, c.key), [c.kind, c.compensates ? [', to give back ', el('span', { class: 'mono key' }, c.compensates)] : ''], c.action || '', [badge(c.status), c.doubt ? el('span', { class: 'err-text small' }, ' ' + c.doubt) : ''], String(c.attempt), c.tries ? String(c.tries) : '',
        errorText(c.error), time(c.started || c.at), time(c.ended)]));
  }

  // callsPager shows the first page of a run's calls and fetches the next
  // pages on demand; onMore gets each later page's calls.
  function callsPager(r, onMore) {
    const box = el('div');
    const show = (calls) => box.append(callsTable(calls));
    show(r.calls || []);
    let next = r.callsNext || 0;
    const info = el('p', { class: 'muted small' });
    const more = button('More calls', async () => {
      const d = await api('GET', '/runs/' + enc(r.id) + '?calls_from=' + next);
      show(d.calls || []);
      onMore(d.calls || []);
      next = d.callsNext || 0;
      update();
    });
    const update = () => {
      info.textContent = r.callsTotal ? 'Calls saved: ' + r.callsTotal + '.' : '';
      more.hidden = !next;
    };
    update();
    return el('div', {}, box, el('div', { class: 'row' }, info, more));
  }

  // resetPanel is the reset form; addCalls adds calls to its "From" list as
  // the calls pager loads them, so a call on a later page can be picked.
  function resetPanel(r) {
    const fromOption = (c) => el('option', { value: c.key }, c.key + ' (' + c.kind + ')');
    const resettable = (calls) => calls.filter((c) => c.kind !== 'signal');
    const from = el('select', {}, el('option', { value: '~start' }, 'the start (~start)'), el('option', { value: '~body' }, 'the body of a plain job (~body)'),
      resettable(r.calls || []).map(fromOption));
    const fromNote = el('p', { class: 'muted small' });
    let loaded = (r.calls || []).length;
    const noteMore = () => {
      fromNote.textContent = loaded < (r.callsTotal || 0) ? 'From lists the calls loaded above: load more calls to reset from a later one.' : '';
    };
    const keepDone = el('input', { type: 'checkbox' });
    const dropSignals = el('input', { type: 'checkbox' });
    const plan = el('div');
    // Where to begin is the server's word, not that of a person who reads the calls. A point
    // is filled in only while nobody has touched the form.
    const points = el('div');
    let touched = false;
    const fill = (p) => {
      if (![...from.options].some((o) => o.value === p.from)) from.append(el('option', { value: p.from }, p.from)); // of a later page
      from.value = p.from; keepDone.checked = !!p.keepDone; clear();
    };
    const showPoints = async () => {
      const ps = (await api('GET', '/runs/' + enc(r.id) + '/reset-points')).points || [];
      if (!ps.length) return;
      if (!touched) fill(ps[0]);
      put(points, el('p', {}, ps.length > 1 ? 'This run may begin again at one of these, the best first:' : 'This run may begin again here:'),
        el('ul', {}, ps.map((p) => el('li', {}, button(p.from, () => { touched = true; fill(p); }), ' ', p.why, p.keepDone ? '. Keep done children.' : '.'))));
    };
    if (r.status === 'failed') showPoints().catch((e) => put(points, el('p', { class: 'muted small' }, 'Where to begin is not known: ' + e.message)));
    // The request a preview showed is frozen: Reset now sends exactly it,
    // and any change to the form drops the preview, so a reset never acts on
    // options nobody saw the plan of.
    const clear = () => put(plan);
    for (const f of [from, keepDone, dropSignals]) f.addEventListener('change', () => { touched = true; clear(); });
    const list = (xs) => (xs && xs.length ? xs.join(', ') : '');
    // A refusal can list everything the run did and gave back: it stays on the
    // page, under the form, until the form changes.
    const refused = (title, act) => act().catch((e) => { put(plan, refusalBox(title, e)); });
    const preview = button('Preview', () => refused('No preview of this reset', async () => {
      const frozen = { from: from.value, keepDone: keepDone.checked, dropSignals: dropSignals.checked };
      const q = new URLSearchParams({ from: frozen.from });
      if (frozen.keepDone) q.set('keep_done', '1');
      if (frozen.dropSignals) q.set('drop_signals', '1');
      const p = await api('GET', '/runs/' + enc(r.id) + '/reset-plan?' + q);
      // The server refuses the reset (409) when something the preview shows has
      // changed since, in the run or in a child.
      frozen.seen = p.mark;
      const warn = [], running = p.stillRunning || 0, live = (p.notes || []).slice(0, running);
      if (running) {
        warn.push(el('div', { class: 'error-box' }, el('div', { class: 'title' }, 'Still running'), live.map((n) => el('p', {}, n)),
          running > live.length ? el('p', {}, (running - live.length) + ' of its children, which you may not see. What they do with no key until they have stopped may be done a second time, ' +
            'and nobody is asked: ask someone who may see them to cancel them, or wait until they end, and look again.') : ''));
      }
      if (p.unknown && p.unknown.length) {
        warn.push(el('div', { class: 'error-box' }, el('div', { class: 'title' }, 'Calls of older attempts whose outcome nobody knows'),
          el('div', { class: 'mono' }, p.unknown.join(', '))));
      }
      if (p.raises && p.raises.length) {
        warn.push(el('p', {}, 'Decline count raised for: ', el('span', { class: 'mono' }, p.raises.join(', '))));
      }
      put(plan, el('div', {},
        el('p', {}, 'Starts attempt ' + p.attempt + ' from ' + p.from + '. Kept: ' + (p.kept.length ? p.kept.join(', ') : 'nothing') + '.'),
        warn,
        table(['Runs again', 'Kind', 'Action', 'Status', 'Key it sends', 'Depends on', 'Equal to', 'Signal it takes', 'Warning'],
          p.again.map((c) => [el('span', { class: 'mono' }, c.key), c.kind, c.action || '', c.status + (c.unknown ? ' (outcome unknown)' : ''),
            [el('span', { class: 'mono' }, c.newKey || ''), c.raisesKey ? ' (a new key)' : ''], el('span', { class: 'mono' }, list(c.dependsOn)), el('span', { class: 'mono' }, list(c.equalTo)),
            el('span', { class: 'mono' }, c.signal || ''),
            c.noKey ? el('span', { class: 'err-text' }, 'sent again with nothing to dedupe it') : ''])),
        p.effects || p.effectsHidden ? [el('h3', {}, 'What was done'), effectsTable(p.effects || [], p.effectsHidden)] : [],
        (p.notes || []).slice(live.length).map((n) => el('p', { class: 'muted small' }, n)),
        p.notesHidden ? el('p', { class: 'err-text' }, p.notesHidden + ' more to know before this reset is about runs you may not see: ask someone who may') : '',
        el('div', { class: 'row' }, button('Reset now', async () => {
          await refused('The reset did not go through', async () => {
            await api('POST', '/runs/' + enc(r.id) + '/reset', frozen); toast('Reset'); route();
          });
        }, { op: 'reset', danger: true }))));
    }), { op: 'plan-reset' });
    const addCalls = (calls) => {
      loaded += calls.length;
      from.append(...resettable(calls).map(fromOption));
      noteMore();
    };
    noteMore();
    return {
      el: el('div', { class: 'panel' }, el('h2', {}, 'Reset'), points,
        el('div', { class: 'row' }, 'From', from, el('label', {}, keepDone, ' keep done children'), el('label', {}, dropSignals, ' drop taken signals'), preview), fromNote, plan),
      addCalls,
    };
  }

  function movePanel(r) {
    const v = el('input', { type: 'number', min: '1', value: String(r.pin) });
    return el('div', { class: 'panel' }, el('h2', {}, 'Move to another version'),
      el('div', { class: 'row' }, 'Version', v, button('Move', async () => {
        await api('POST', '/runs/' + enc(r.id) + '/move', { version: Number(v.value) }); toast('Moved'); route();
      }, { op: 'move' })));
  }

  // sendPanel answers what the run waits for, or sends a signal by its name. An answer
  // to a wait on the page carries the id of that wait. When it comes too late it is
  // refused, never taken by the next question, and the page shows how the run stands now.
  function sendPanel(r) {
    const waits = r.waits || [];
    const field = () => el('input', { placeholder: 'value as JSON', class: 'mono' });
    const send = async (signal, val, wait) => {
      if (val.value.trim() === '') throw new Error('Write the value first, null when the signal carries nothing');
      let value;
      try { value = JSON.parse(val.value); } catch (_) { throw new Error('the value is not JSON'); }
      const body = { signal, value };
      if (wait) body.deliveryId = wait.answerId;
      try { await api('POST', '/runs/' + enc(r.id) + '/send', body); } catch (e) { if (e.status === 409) route(); throw e; }
      toast('Sent'); route();
    };
    const answers = waits.map((w) => {
      const val = field();
      return el('div', { class: 'row' }, el('span', { class: 'mono' }, w.signal), el('span', { class: 'muted' }, 'for ' + w.key + (w.until ? ', until ' + time(w.until) : '')),
        val, button('Answer', () => send(w.signal, val, w), { op: 'send' }));
    });
    const sig = el('input', { placeholder: 'signal name' });
    const val = field();
    return el('div', { class: 'panel' }, answers.length ? [el('h2', {}, 'Answer what it waits for'), answers] : [], el('h2', {}, 'Send a signal'),
      el('div', { class: 'row' }, sig, val, button('Send', () => send(sig.value, val, waits.find((w) => w.signal === sig.value)), { op: 'send' })));
  }

  // pauseOf is the pause body of a queue: the default queue has no name.
  const pauseOf = (q) => (q.name ? { queue: q.name } : { default: true });

  // damaged says how many runs of an answer cannot be read.
  function damaged(d) {
    return d.damaged ? el('p', { class: 'muted' }, 'Runs that cannot be read, the log names them: ' + d.damaged) : null;
  }

  async function queuesView() {
    const st = await api('GET', '/queues');
    const rows = st.queues.map((q) => [q.name || '(default)', String(q.queued), String(q.delayed), String(q.running), String(q.waiting), String(q.failed), String(q.changed),
      time(q.oldestDue), q.paused ? 'paused' : '',
      q.paused ? button('Resume', async () => { await api('POST', '/resume', pauseOf(q)); route(); }, { op: 'pause' })
        : button('Pause', async () => { await api('POST', '/pause', pauseOf(q)); route(); }, { op: 'pause', danger: true })]);
    put(main, el('h1', {}, 'Queues'), damaged(st),
      table(['Queue', 'Queued', 'Delayed', 'Running', 'Waiting', 'Failed', 'Changed', 'Oldest due', 'State', ''], rows),
      st.truncated ? el('p', { class: 'muted small' }, 'Counted the first ' + st.scanned + ' live runs only.') : null);
  }

  async function schedulesView() {
    const d = await api('GET', '/schedules');
    const path = (s) => '/schedules/' + enc(s.flow) + '/' + enc(s.name);
    const rows = d.schedules.map((s) => [s.flow, s.name, el('span', { class: 'mono' }, s.expr), s.zone, s.misfire, time(s.next), time(s.lastTick),
      s.lastRun ? runLink(s.lastRun) : '', s.paused ? 'paused' : '',
      el('span', { class: 'row' },
        button('Run now', async () => { await api('POST', path(s) + '/trigger'); toast('Run started'); route(); }, { op: 'schedules' }),
        s.paused ? button('Resume', async () => { await api('POST', path(s) + '/resume'); route(); }, { op: 'schedules' })
          : button('Pause', async () => { await api('POST', path(s) + '/pause'); route(); }, { op: 'schedules', danger: true }))]);
    put(main, el('h1', {}, 'Schedules'),
      (d.damaged || []).length ? el('p', { class: 'muted' }, 'These cannot be read and start nothing, the log says why: ' + d.damaged.join(', ')) : null, table(['Flow', 'Name', 'Spec', 'Zone', 'Misfire', 'Next', 'Last tick', 'Last run', 'State', ''], rows));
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
    await part('Workers', async () => {
      const d = await api('GET', '/nodes');
      return el('div', {}, table(['Worker', 'Serves', 'Last seen'], d.nodes.map((n) => [n.node, Object.entries(n.flows).map(([f, vs]) => f + ' v' + vs.join(',')).join('; '), time(n.seen)])),
        el('p', { class: 'muted small' }, 'A healthy worker writes its time every 15 seconds by default. One that crashed stays in the list until its time is too old.'));
    });
    await part('Pauses', async () => {
      const d = await api('GET', '/pauses');
      return table(['Queue', 'Flow', ''], d.paused.map((p) => [p.default ? '(default)' : p.queue || '', p.flow || '',
        button('Resume', async () => { await api('POST', '/resume', p); route(); }, { op: 'pause' })]));
    });
    await part('Abilities', async () => {
      const f = await api('GET', '/features');
      return table(['Operation', 'Supported', 'Missing ability'], f.operations.map((o) => [o.operation, o.supported ? 'yes' : 'no', o.missing || '']));
    });
    put(main, ...out);
  }

  document.getElementById('refresh').addEventListener('click', route);
  window.addEventListener('hashchange', route);
  route();
})();
