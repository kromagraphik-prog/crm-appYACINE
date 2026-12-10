import http from 'node:http';
import fs from 'node:fs';
import { DatabaseSync } from 'node:sqlite';

const env = process.env;
const KEY = env.API_KEY || 'change-me';
const HOOK = env.N8N_WEBHOOK_URL;
const PORT = env.PORT || 3000;
const LIMIT = Math.max(1, parseInt(env.MEMORY_LIMIT, 10) || 30);

// ---------- n8n : détection souple des variables ----------
const norm = u => { u = (u || '').trim(); if (!u) return ''; if (!/^https?:\/\//i.test(u)) u = 'https://' + u; return u.replace(/\/+$/, '').replace(/\/api\/v1$/i, ''); };
let hookOrigin = ''; try { hookOrigin = HOOK ? new URL(HOOK).origin : ''; } catch {}
const N8N_BASE = norm(env.N8N_API_URL || env.N8N_URL || env.N8N_BASE_URL || env.N8N_HOST || env.N8N_INSTANCE_URL || hookOrigin);
const N8N_KEY = env.N8N_API_KEY || env.N8N_KEY || env.N8N_API_TOKEN || '';

fs.mkdirSync('/data', { recursive: true });
const db = new DatabaseSync('/data/crm.db');
db.exec('PRAGMA busy_timeout=5000');
db.exec(`
CREATE TABLE IF NOT EXISTS contacts(id INTEGER PRIMARY KEY, name TEXT, email TEXT, phone TEXT, company TEXT, source TEXT, tags TEXT, notes TEXT, created TEXT DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS opportunities(id INTEGER PRIMARY KEY, contact_id INTEGER, title TEXT, value REAL DEFAULT 0, stage TEXT DEFAULT 'Nouveau', status TEXT DEFAULT 'open', created TEXT DEFAULT CURRENT_TIMESTAMP, updated TEXT DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS activities(id INTEGER PRIMARY KEY, contact_id INTEGER, text TEXT, created TEXT DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS tasks(id INTEGER PRIMARY KEY, contact_id INTEGER, title TEXT, due TEXT, done INTEGER DEFAULT 0, created TEXT DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS campaigns(id INTEGER PRIMARY KEY, name TEXT, channel TEXT, budget REAL DEFAULT 0, created TEXT DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS invoices(id INTEGER PRIMARY KEY, contact_id INTEGER, type TEXT DEFAULT 'devis', number TEXT, items TEXT, tva REAL DEFAULT 19, total REAL DEFAULT 0, status TEXT DEFAULT 'brouillon', created TEXT DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS links(id INTEGER PRIMARY KEY, title TEXT, url TEXT, category TEXT);
CREATE TABLE IF NOT EXISTS webhook_log(id INTEGER PRIMARY KEY, event TEXT, status TEXT, payload TEXT, created TEXT DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS chat_messages(id INTEGER PRIMARY KEY, agent TEXT, session TEXT, role TEXT, content TEXT, created TEXT DEFAULT CURRENT_TIMESTAMP);
CREATE INDEX IF NOT EXISTS idx_chat ON chat_messages(agent,session,id);
CREATE TABLE IF NOT EXISTS trackers(id INTEGER PRIMARY KEY, name TEXT, workflow_id TEXT, workflow_name TEXT, node TEXT, mode TEXT DEFAULT 'items', cols TEXT DEFAULT '[]', lim INTEGER DEFAULT 50, created TEXT DEFAULT CURRENT_TIMESTAMP);
`);
try { db.exec('ALTER TABLE activities ADD COLUMN type TEXT'); } catch {}

const all = (s, ...p) => db.prepare(s).all(...p), one = (s, ...p) => db.prepare(s).get(...p), run = (s, ...p) => db.prepare(s).run(...p);
const F = {
  contacts: ['name', 'email', 'phone', 'company', 'source', 'tags', 'notes'],
  opportunities: ['contact_id', 'title', 'value', 'stage', 'status'],
  activities: ['contact_id', 'type', 'text'],
  tasks: ['contact_id', 'title', 'due', 'done'],
  campaigns: ['name', 'channel', 'budget'],
  invoices: ['contact_id', 'type', 'number', 'items', 'tva', 'total', 'status'],
  links: ['title', 'url', 'category'],
  trackers: ['name', 'workflow_id', 'workflow_name', 'node', 'mode', 'cols', 'lim']
};
const HAS = ['opportunities', 'activities', 'tasks', 'invoices'];

// ---------- webhook sortant CRM -> n8n ----------
const post = async body => { try { const r = await fetch(HOOK, { method: 'POST', headers: { 'content-type': 'application/json' }, body }); return r.ok ? 'ok' : 'erreur ' + r.status; } catch { return 'échec'; } };
const emit = async (event, data) => {
  const body = JSON.stringify({ event, data, at: new Date().toISOString() });
  const st = HOOK ? await post(body) : 'non configuré';
  run('INSERT INTO webhook_log(event,status,payload) VALUES(?,?,?)', event, st, body);
  run('DELETE FROM webhook_log WHERE id < (SELECT MAX(id)-500 FROM webhook_log)');
};
const act = (cid, type, text) => { if (cid) run('INSERT INTO activities(contact_id,type,text) VALUES(?,?,?)', cid, type, text); };
const prep = b => { const o = { ...b }; if (o.cols !== undefined && typeof o.cols !== 'string') o.cols = JSON.stringify(o.cols); return o; };
const insert = (t, b) => {
  b = prep(b);
  if (t === 'invoices' && !b.number) { const ty = b.type === 'facture' ? 'facture' : 'devis'; b.number = (ty === 'facture' ? 'FAC-' : 'DEV-') + new Date().getFullYear() + '-' + String(one('SELECT COUNT(*) n FROM invoices WHERE type=?', ty).n + 1).padStart(3, '0'); }
  const k = F[t].filter(f => b[f] !== undefined);
  const r = run(`INSERT INTO ${t}(${k.join(',')}) VALUES(${k.map(() => '?').join(',')})`, ...k.map(f => b[f]));
  return one(`SELECT * FROM ${t} WHERE id=?`, r.lastInsertRowid);
};
const update = (t, id, b) => {
  b = prep(b);
  const k = F[t].filter(f => b[f] !== undefined);
  if (k.length) run(`UPDATE ${t} SET ${k.map(f => f + '=?').join(',')}${t === 'opportunities' ? ',updated=CURRENT_TIMESTAMP' : ''} WHERE id=?`, ...k.map(f => b[f]), id);
  return one(`SELECT * FROM ${t} WHERE id=?`, id);
};

// ---------- client n8n ----------
const n8nErr = (m, code = 502) => Object.assign(new Error(m), { code });
const n8n = async (path, params = {}) => {
  if (!N8N_BASE || !N8N_KEY) throw n8nErr('n8n non configuré : définis N8N_URL et N8N_API_KEY dans Coolify', 400);
  const u = new URL(N8N_BASE + '/api/v1' + path);
  for (const [k, v] of Object.entries(params)) if (v !== undefined && v !== null && v !== '') u.searchParams.set(k, v);
  let r;
  try { r = await fetch(u, { headers: { 'X-N8N-API-KEY': N8N_KEY, accept: 'application/json' }, signal: AbortSignal.timeout(45000) }); }
  catch (e) { throw n8nErr('n8n injoignable (' + (e.cause?.code || e.message) + ')'); }
  const t = await r.text();
  if (!r.ok) throw n8nErr('n8n ' + r.status + ' — ' + t.slice(0, 180));
  try { return JSON.parse(t); } catch { throw n8nErr('Réponse n8n invalide'); }
};
const pages = async (path, params, max = 1000) => {
  const out = []; let cursor;
  do { const j = await n8n(path, { ...params, cursor }); out.push(...(j.data || [])); cursor = j.nextCursor; } while (cursor && out.length < max);
  return out;
};
const unflat = s => {
  try {
    const a = JSON.parse(s); if (!Array.isArray(a)) return a;
    const seen = new Map();
    const rev = i => {
      if (seen.has(i)) return seen.get(i);
      const v = a[i];
      if (v && typeof v === 'object') { const o = Array.isArray(v) ? [] : {}; seen.set(i, o); for (const k in v) { const x = v[k]; o[k] = typeof x === 'string' ? rev(+x) : x; } return o; }
      return v;
    };
    return rev(0);
  } catch { return null; }
};
const runData = ex => { let d = ex.data; if (typeof d === 'string') d = unflat(d); return d?.resultData?.runData || null; };
const execError = ex => { let d = ex.data; if (typeof d === 'string') d = unflat(d); const e = d?.resultData?.error; return e ? (e.message || String(e)) : null; };
const nodeItems = (rd, node) => { const out = []; for (const r of rd?.[node] || []) for (const br of r?.data?.main || []) for (const it of br || []) out.push(it?.json ?? {}); return out; };
const status = ex => ex.status || (ex.finished ? 'success' : 'error');
const meta = ex => ({ id: ex.id, workflowId: ex.workflowId, status: status(ex), mode: ex.mode, startedAt: ex.startedAt, stoppedAt: ex.stoppedAt, ms: ex.stoppedAt && ex.startedAt ? new Date(ex.stoppedAt) - new Date(ex.startedAt) : null });
const getPath = (o, p) => String(p).split('.').reduce((a, k) => (a == null ? undefined : a[k]), o);
const flat = (o, pre = '', d = 0, out = {}) => {
  if (o && typeof o === 'object' && d < 4) for (const [k, v] of Object.entries(o)) { const p = pre ? pre + '.' + k : k; if (v && typeof v === 'object') flat(v, p, d + 1, out); else out[p] = v; }
  return out;
};
const show = v => (v === undefined || v === null ? '' : typeof v === 'object' ? JSON.stringify(v) : v);
const day = d => (d ? new Date(d).toISOString().slice(0, 10) : '');
const lastDays = n => { const o = []; for (let i = n - 1; i >= 0; i--) o.push(new Date(Date.now() - i * 864e5).toISOString().slice(0, 10)); return o; };

const overview = async () => {
  const [wf, ex] = await Promise.all([pages('/workflows', { limit: 250 }, 1000), pages('/executions', { limit: 250 }, 750)]);
  const S = {}; const D = Object.fromEntries(lastDays(14).map(d => [d, { d, ok: 0, err: 0 }]));
  for (const x of ex) {
    const w = (S[x.workflowId] ||= { total: 0, success: 0, error: 0, last: null, lastStatus: null, ms: 0, n: 0 });
    const st = status(x); w.total++;
    if (st === 'success') w.success++; else if (['error', 'crashed', 'failed'].includes(st)) w.error++;
    if (!w.last) { w.last = x.startedAt; w.lastStatus = st; }
    const m = meta(x); if (m.ms != null) { w.ms += m.ms; w.n++; }
    const dd = D[day(x.startedAt)]; if (dd) { if (st === 'success') dd.ok++; else if (['error', 'crashed', 'failed'].includes(st)) dd.err++; }
  }
  const workflows = wf.map(w => { const s = S[w.id] || { total: 0, success: 0, error: 0 }; return { id: w.id, name: w.name, active: !!w.active, tags: (w.tags || []).map(t => t.name), updatedAt: w.updatedAt, ...s, avgMs: s.n ? Math.round(s.ms / s.n) : null }; });
  workflows.sort((a, b) => (b.active - a.active) || String(b.last || '').localeCompare(String(a.last || '')));
  return { workflows, days: Object.values(D), executions: ex.length, host: N8N_BASE.replace(/^https?:\/\//, '') };
};

const schema = async wid => {
  const ex = (await n8n('/executions', { workflowId: wid, includeData: 'true', limit: 8 })).data || [];
  const nodes = {};
  for (const x of ex) {
    const rd = runData(x); if (!rd) continue;
    for (const name of Object.keys(rd)) {
      const items = nodeItems(rd, name); const n = (nodes[name] ||= { count: 0, paths: {} });
      n.count = Math.max(n.count, items.length);
      for (const it of items.slice(0, 25)) { const f = flat(it); for (const p of Object.keys(f)) { if (Object.keys(n.paths).length > 250 && !(p in n.paths)) continue; if (!(p in n.paths) || n.paths[p] === '') n.paths[p] = show(f[p]); } }
    }
  }
  for (const n of Object.values(nodes)) n.paths = Object.entries(n.paths).map(([path, sample]) => ({ path, sample: String(sample).slice(0, 80) }));
  return { nodes, sampled: ex.length };
};

const trackerData = async t => {
  const cols = JSON.parse(t.cols || '[]');
  const ex = (await n8n('/executions', { workflowId: t.workflow_id, includeData: 'true', limit: Math.min(100, t.lim || 50) })).data || [];
  const rows = []; const K = { execs: 0, success: 0, error: 0, items: 0 }; const D = Object.fromEntries(lastDays(14).map(d => [d, { d, ok: 0, err: 0 }]));
  for (const x of ex) {
    const m = meta(x), rd = runData(x), items = rd ? nodeItems(rd, t.node) : [];
    K.execs++; K.items += items.length;
    const bad = ['error', 'crashed', 'failed'].includes(m.status);
    if (m.status === 'success') K.success++; else if (bad) K.error++;
    const dd = D[day(m.startedAt)]; if (dd) { if (m.status === 'success') dd.ok++; else if (bad) dd.err++; }
    const base = { id: m.id, at: m.startedAt, st: m.status, ms: m.ms };
    if (t.mode === 'runs') rows.push({ ...base, n: items.length, v: cols.map(c => show(getPath(items[0] || {}, c.path))) });
    else for (const it of items) rows.push({ ...base, v: cols.map(c => show(getPath(it, c.path))) });
  }
  const aggs = cols.map((c, i) => {
    const vals = rows.map(r => r.v[i]);
    if (c.agg === 'sum') return { type: 'sum', value: vals.reduce((a, v) => a + (parseFloat(v) || 0), 0) };
    if (c.agg === 'avg') { const n = vals.map(parseFloat).filter(x => !isNaN(x)); return { type: 'avg', value: n.length ? n.reduce((a, b) => a + b, 0) / n.length : 0 }; }
    if (c.agg === 'count') return { type: 'count', value: vals.filter(v => v !== '').length };
    if (c.agg === 'group') { const g = {}; for (const v of vals) if (v !== '') g[v] = (g[v] || 0) + 1; return { type: 'group', values: Object.entries(g).sort((a, b) => b[1] - a[1]).slice(0, 8) }; }
    return null;
  });
  return { kpis: K, cols, rows: rows.slice(0, 3000), total: rows.length, aggs, days: Object.values(D) };
};

// ---------- OpenAPI pour LibreChat ----------
const spec = base => {
  const S = { type: 'string' }, N = { type: 'number' }, I = { type: 'integer' };
  const body = p => ({ required: true, content: { 'application/json': { schema: { type: 'object', properties: p } } } });
  const idp = [{ name: 'id', in: 'path', required: true, schema: I }];
  const op = (id, summary, x = {}) => ({ operationId: id, summary, responses: { 200: { description: 'ok' } }, ...x });
  const paths = {};
  const res = (path, Name, props) => {
    paths['/api/' + path] = { get: op('list' + Name, 'Lister ' + path, { parameters: [{ name: 'contact_id', in: 'query', schema: I }, { name: 'q', in: 'query', schema: S }] }), post: op('create' + Name, 'Créer ' + path, { requestBody: body(props) }) };
    paths['/api/' + path + '/{id}'] = { put: op('update' + Name, 'Modifier ' + path, { parameters: idp, requestBody: body(props) }) };
  };
  res('contacts', 'Contacts', { name: S, email: S, phone: S, company: S, source: S, tags: S, notes: S });
  res('opportunities', 'Opportunities', { contact_id: I, title: S, value: N, stage: S, status: { type: 'string', description: 'open|won|lost|abandoned' } });
  res('tasks', 'Tasks', { contact_id: I, title: S, due: { type: 'string', description: 'YYYY-MM-DD' }, done: I });
  res('activities', 'Activities', { contact_id: I, type: { type: 'string', description: 'Note|Appel|WhatsApp|Email|RDV' }, text: S });
  res('campaigns', 'Campaigns', { name: S, channel: S, budget: N });
  res('invoices', 'Invoices', { contact_id: I, type: { type: 'string', description: 'devis|facture' }, items: { type: 'string', description: 'une ligne par article: désignation | qté | prix' }, tva: N, total: N, status: S });
  paths['/api/leads'] = { post: op('createLead', 'Créer ou mettre à jour un lead (contact + opportunité)', { requestBody: body({ name: S, email: S, phone: S, company: S, source: S, title: S, value: N }) }) };
  paths['/api/stats'] = { get: op('getStats', 'Statistiques du pipeline') };
  paths['/api/reports'] = { get: op('getReports', 'Rapports : leads par source, gagné par mois') };
  return { openapi: '3.0.0', info: { title: 'CRM', version: '3.0.0' }, servers: [{ url: base }], paths, components: { securitySchemes: { k: { type: 'http', scheme: 'bearer' } } }, security: [{ k: [] }] };
};

// ---------- chat / mémoire ----------
const resolve = (a, s) => { if (s && s !== 'current') return s; const r = one('SELECT session FROM chat_messages WHERE agent=? ORDER BY id DESC LIMIT 1', a); return r ? r.session : 'main'; };
const hist = (a, s, n) => all('SELECT id,role,content,created FROM (SELECT * FROM chat_messages WHERE agent=? AND session=? ORDER BY id DESC LIMIT ?) ORDER BY id', a, s, n);
const addMsg = (a, s, r, c) => run('INSERT INTO chat_messages(agent,session,role,content) VALUES(?,?,?,?)', a, s, r, c);

const readJson = async req => { let s = ''; for await (const c of req) s += c; try { return JSON.parse(s || '{}'); } catch { return {}; } };

http.createServer(async (req, res) => {
  const U = new URL(req.url, 'http://x'), p = U.pathname, q = U.searchParams;
  const send = (c, d) => { res.writeHead(c, { 'content-type': 'application/json' }); res.end(JSON.stringify(d)); };
  try {
    if (p === '/' || p === '/index.html') { res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' }); return res.end(fs.readFileSync('/app/index.html')); }
    if (p === '/health') return send(200, { ok: 1 });
    if (p === '/openapi.json') return send(200, spec(env.PUBLIC_URL || `http://${req.headers.host}`));
    const fm = p.match(/^\/fonts\/(poppins-latin-(?:400|500|600|700)-normal\.woff2)$/);
    if (fm) { try { const f = fs.readFileSync('/app/fonts/node_modules/@fontsource/poppins/files/' + fm[1]); res.writeHead(200, { 'content-type': 'font/woff2', 'cache-control': 'public,max-age=31536000,immutable' }); return res.end(f); } catch { return send(404, {}); } }
    if (!p.startsWith('/api/')) return send(404, {});
    if (req.headers.authorization !== 'Bearer ' + KEY) return send(401, { error: 'unauthorized' });

    const b = req.method === 'GET' || req.method === 'DELETE' ? {} : await readJson(req);
    const [, , r, id, sub] = p.split('/');

    // ----- n8n -----
    if (r === 'n8n') {
      try {
        if (id === 'status') {
          if (!N8N_BASE || !N8N_KEY) return send(200, { configured: false, base: N8N_BASE, hasKey: !!N8N_KEY });
          try { await n8n('/workflows', { limit: 1 }); return send(200, { configured: true, ok: true, base: N8N_BASE }); } catch (e) { return send(200, { configured: true, ok: false, base: N8N_BASE, error: e.message }); }
        }
        if (id === 'overview') return send(200, await overview());
        if (id === 'workflows') return send(200, (await pages('/workflows', { limit: 250 }, 1000)).map(w => ({ id: w.id, name: w.name, active: !!w.active })).sort((a, c) => a.name.localeCompare(c.name)));
        if (id === 'schema') return send(200, await schema(q.get('workflowId')));
        if (id === 'executions' && !sub) {
          const ex = await pages('/executions', { workflowId: q.get('workflowId'), status: q.get('status'), limit: Math.min(250, +q.get('limit') || 50) }, +q.get('limit') || 50);
          return send(200, ex.map(meta));
        }
        if (id === 'executions' && sub) {
          const ex = await n8n('/executions/' + encodeURIComponent(sub), { includeData: 'true' });
          const rd = runData(ex) || {}; const nodes = {};
          for (const name of Object.keys(rd)) { const items = nodeItems(rd, name); nodes[name] = { count: items.length, items: items.slice(0, 100), error: (rd[name].find(x => x.error) || {}).error?.message || null }; }
          return send(200, { ...meta(ex), error: execError(ex), nodes, hasData: !!runData(ex) });
        }
        return send(404, {});
      } catch (e) { return send(e.code || 500, { error: e.message }); }
    }

    // ----- trackers (onglets de suivi n8n) -----
    if (r === 'trackers' && id && sub === 'data' && req.method === 'GET') {
      const t = one('SELECT * FROM trackers WHERE id=?', id); if (!t) return send(404, { error: 'introuvable' });
      try { return send(200, await trackerData(t)); } catch (e) { return send(e.code || 500, { error: e.message }); }
    }

    // ----- CRUD générique -----
    if (F[r]) {
      if (req.method === 'GET') {
        if (r === 'contacts') return send(200, id ? one('SELECT * FROM contacts WHERE id=?', id) || {} : all('SELECT * FROM contacts WHERE name LIKE ?1 OR email LIKE ?1 OR phone LIKE ?1 OR company LIKE ?1 ORDER BY id DESC', `%${q.get('q') || ''}%`));
        if (id) return send(200, one(`SELECT * FROM ${r} WHERE id=?`, id) || {});
        if (HAS.includes(r)) return send(200, all(`SELECT t.*, c.name contact_name FROM ${r} t LEFT JOIN contacts c ON c.id=t.contact_id WHERE (?1 IS NULL OR t.contact_id=?1) ORDER BY t.id DESC`, q.get('contact_id')));
        return send(200, all(`SELECT * FROM ${r} ORDER BY id DESC`));
      }
      if (req.method === 'POST') { const d = insert(r, b); if (r === 'opportunities') act(d.contact_id, 'Système', `Opportunité créée : ${d.title}`); emit(r + '.created', d); return send(200, d); }
      if (req.method === 'PUT' && id) { const d = update(r, id, b); if (r === 'opportunities' && (b.stage || b.status)) act(d.contact_id, 'Système', `Opportunité « ${d.title} » → ${b.stage || b.status}`); emit(r + '.updated', d); return send(200, d); }
      if (req.method === 'DELETE' && id) { run(`DELETE FROM ${r} WHERE id=?`, id); emit(r + '.deleted', { id }); return send(200, { ok: 1 }); }
    }
    if (r === 'leads' && req.method === 'POST') {
      let c = (b.email && one('SELECT * FROM contacts WHERE email=?', b.email)) || (b.phone && one('SELECT * FROM contacts WHERE phone=?', b.phone));
      c = c ? update('contacts', c.id, b) : insert('contacts', b);
      const o = insert('opportunities', { contact_id: c.id, title: b.title || 'Lead ' + (c.name || ''), value: b.value || 0 });
      act(c.id, 'Système', 'Lead reçu' + (b.source ? ' via ' + b.source : ''));
      emit('lead.created', { contact: c, opportunity: o });
      return send(200, { contact: c, opportunity: o });
    }
    if (r === 'webhook_log') {
      if (req.method === 'GET') return send(200, all('SELECT id,event,status,created FROM webhook_log ORDER BY id DESC LIMIT 100'));
      if (id === 'test') { await emit('test', { ok: 1 }); return send(200, { ok: 1 }); }
      if (sub === 'retry') { const w = one('SELECT * FROM webhook_log WHERE id=?', id); if (!w) return send(404, {}); const st = HOOK ? await post(w.payload) : 'non configuré'; run('UPDATE webhook_log SET status=? WHERE id=?', st, id); return send(200, { status: st }); }
    }
    if (r === 'config') {
      const hook = process.env.CHAT_WEBHOOK_URL;
      const agents = (env.AGENTS || '').split(';').map(x => x.trim()).filter(Boolean).map(x => { const i = x.indexOf('='); return i < 0 ? { name: 'Assistant', id: x } : { name: x.slice(0, i).trim() || 'Assistant', id: x.slice(i + 1).trim() }; });
      const a = !agents.length && hook ? [{ name: 'Assistant', id: 'default' }] : agents;
      return send(200, { company: env.COMPANY || 'Mon entreprise', librechat: env.LIBRECHAT_URL || '', hook: !!HOOK, chat: !!(hook || (env.LIBRECHAT_URL && env.LIBRECHAT_API_KEY)), n8n: !!(N8N_BASE && N8N_KEY), agents: a });
    }

    // ----- chat IA + mémoire -----
    if (r === 'chat' && id === 'sessions' && req.method === 'GET') {
      const ag = q.get('agent');
      return send(200, all('SELECT agent,session,COUNT(*) n,MAX(created) last,MAX(id) mid,(SELECT content FROM chat_messages c2 WHERE c2.agent=c.agent AND c2.session=c.session ORDER BY c2.id DESC LIMIT 1) preview FROM chat_messages c' + (ag ? ' WHERE agent=?' : '') + ' GROUP BY agent,session ORDER BY mid DESC LIMIT 300', ...(ag ? [ag] : [])));
    }
    if (r === 'chat' && id === 'history') {
      const agent = q.get('agent') || b.agent || 'default';
      if (req.method === 'GET') { const rows = hist(agent, resolve(agent, q.get('session')), Math.min(1000, +q.get('limit') || 200)); return send(200, rows); }
      if (req.method === 'POST') {
        const s = resolve(agent, b.session || 'main'); const list = Array.isArray(b.messages) ? b.messages : [b]; let n = 0;
        for (const m of list) if (['user', 'assistant'].includes(m.role) && typeof m.content === 'string' && m.content) { addMsg(agent, s, m.role, m.content); n++; }
        return n ? send(200, { ok: 1, saved: n, session: s }) : send(400, { error: 'role et content requis' });
      }
      if (req.method === 'DELETE') { run('DELETE FROM chat_messages WHERE agent=? AND session=?', agent, resolve(agent, q.get('session') || 'main')); return send(200, { ok: 1 }); }
    }
    if (r === 'chat' && req.method === 'POST') {
      const agent = String(b.agent || 'default'), session = String(b.session || 'main');
      const msgs = Array.isArray(b.messages) ? b.messages : []; const lm = msgs[msgs.length - 1];
      if (lm && lm.role === 'user' && lm.content) addMsg(agent, session, 'user', lm.content);
      const ctx = hist(agent, session, LIMIT).map(({ role, content }) => ({ role, content }));
      const wh = process.env.CHAT_WEBHOOK_URL; let reply = '';
      if (wh) {
        const x = await fetch(wh, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ agent, session, messages: ctx, message: lm?.content }), signal: AbortSignal.timeout(180000) });
        const t = await x.text(); let j; try { j = JSON.parse(t); } catch { j = { reply: t }; }
        if (!x.ok) return send(502, { error: 'n8n ' + x.status + ' — vérifie que le workflow est actif (URL Production)' });
        reply = j.reply ?? j.output ?? j.text ?? j.message ?? '';
      } else {
        const base = (env.LIBRECHAT_URL || '').replace(/\/$/, ''), k = env.LIBRECHAT_API_KEY;
        if (!base || !k) return send(400, { error: 'CHAT_WEBHOOK_URL (ou LIBRECHAT_URL et LIBRECHAT_API_KEY) manquant' });
        const x = await fetch(base + '/api/agents/v1/chat/completions', { method: 'POST', headers: { 'content-type': 'application/json', authorization: 'Bearer ' + k }, body: JSON.stringify({ model: agent, messages: ctx, stream: false }), signal: AbortSignal.timeout(180000) });
        const j = await x.json().catch(() => ({}));
        if (!x.ok) return send(502, { error: (j.error && (j.error.message || j.error)) || 'LibreChat ' + x.status });
        reply = j.choices?.[0]?.message?.content || '';
      }
      if (reply) addMsg(agent, session, 'assistant', String(reply));
      return send(200, { reply: String(reply) });
    }

    // ----- stats & rapports -----
    if (r === 'stats') return send(200, { by_status: all('SELECT status, COUNT(*) n, SUM(value) value FROM opportunities GROUP BY status'), by_stage: all("SELECT stage, COUNT(*) n, SUM(value) value FROM opportunities WHERE status='open' GROUP BY stage"), contacts: one('SELECT COUNT(*) n FROM contacts').n });
    if (r === 'reports') return send(200, {
      by_source: all("SELECT COALESCE(NULLIF(c.source,''),'Direct') source, COUNT(DISTINCT c.id) leads, COUNT(DISTINCT CASE WHEN o.status='won' THEN o.id END) won, COALESCE(SUM(CASE WHEN o.status='won' THEN o.value END),0) value FROM contacts c LEFT JOIN opportunities o ON o.contact_id=c.id GROUP BY 1 ORDER BY leads DESC"),
      won_by_month: all("SELECT substr(updated,1,7) m, COUNT(*) n, SUM(value) value FROM opportunities WHERE status='won' GROUP BY m ORDER BY m"),
      totals: one("SELECT (SELECT COUNT(*) FROM contacts) contacts, COUNT(*) opps, SUM(status='won') won, SUM(status='lost') lost, SUM(status='open') open, COALESCE(SUM(CASE WHEN status='won' THEN value END),0) won_value FROM opportunities")
    });
    if (r === 'export') return send(200, Object.fromEntries(Object.keys(F).map(t => [t, all(`SELECT * FROM ${t}`)])));
    send(404, {});
  } catch (e) { if (!res.headersSent) send(500, { error: String(e.message || e) }); }
}).listen(PORT, () => console.log('CRM on ' + PORT + ' | n8n: ' + (N8N_BASE && N8N_KEY ? N8N_BASE : 'non configuré')));
