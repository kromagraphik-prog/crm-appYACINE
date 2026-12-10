import http from 'node:http';
import fs from 'node:fs';
import zlib from 'node:zlib';
import { timingSafeEqual } from 'node:crypto';
import { DatabaseSync } from 'node:sqlite';

const env = process.env;
const KEY = env.API_KEY || '';
if (!KEY || KEY === 'change-me') { console.error('API_KEY manquante : définissez une clé longue et aléatoire.'); process.exit(1); }
const sameKey = v => { const a = Buffer.from(String(v || '')), b = Buffer.from(KEY); return a.length === b.length && timingSafeEqual(a, b); };
const TZ = env.TZ || 'Africa/Algiers';
const HOOK = env.N8N_WEBHOOK_URL;
const PORT = env.PORT || 3000;
const LIMIT = Math.max(1, parseInt(env.MEMORY_LIMIT, 10) || 30);
const INDEX_FILE = env.INDEX_FILE || '/app/index.html';
const LOGO = env.LOGO_URL || '';
const ALERT_DAYS = Math.max(1, parseInt(env.ALERT_DAYS, 10) || 15);

// ---------- agent HTTP keep-alive : réutilise les connexions TCP/TLS vers n8n et LibreChat ----------
let AGENT = null;
try { const { Agent } = await import('undici'); AGENT = new Agent({ connections: 16, keepAliveTimeout: 60000, keepAliveMaxTimeout: 600000 }); console.log('Agent keep-alive actif'); } catch {}
const DISPATCH = AGENT ? { dispatcher: AGENT } : {};

// ---------- n8n : détection souple des variables ----------
const norm = u => { u = (u || '').trim(); if (!u) return ''; if (!/^https?:\/\//i.test(u)) u = 'https://' + u; return u.replace(/\/+$/, '').replace(/\/api\/v1$/i, ''); };
let hookOrigin = ''; try { hookOrigin = HOOK ? new URL(HOOK).origin : ''; } catch {}
const N8N_BASE = norm(env.N8N_API_URL || env.N8N_URL || env.N8N_BASE_URL || env.N8N_HOST || env.N8N_INSTANCE_URL || hookOrigin);
const N8N_KEY = env.N8N_API_KEY || env.N8N_KEY || env.N8N_API_TOKEN || '';

// ---------- base de données : PostgreSQL permanent si POSTGRES_URL, sinon SQLite (volume /data) ----------
const PGURL = env.POSTGRES_URL || env.DATABASE_URL || env.PG_URL || '';
let DIALECT = 'sqlite', pool = null, db = null;
let dataDir = env.DATA_DIR || '/data';
try { fs.mkdirSync(dataDir, { recursive: true }); fs.accessSync(dataDir, fs.constants.W_OK); } catch { console.warn('ATTENTION : ' + dataDir + ' non inscriptible, données NON persistantes (./data)'); dataDir = './data'; fs.mkdirSync(dataDir, { recursive: true }); }
const tsStr = d => { const p = n => String(n).padStart(2, '0'); return d.getUTCFullYear() + '-' + p(d.getUTCMonth() + 1) + '-' + p(d.getUTCDate()) + ' ' + p(d.getUTCHours()) + ':' + p(d.getUTCMinutes()) + ':' + p(d.getUTCSeconds()); };
if (PGURL) {
  let pg;
  try { pg = (await import('pg')).default; } catch { throw new Error('POSTGRES_URL est défini : ajoutez le paquet pg (npm i pg) ou retirez POSTGRES_URL'); }
  pg.types.setTypeParser(20, Number); // COUNT(*) renvoyait une chaîne
  pool = new pg.Pool({ connectionString: PGURL, max: 8, idleTimeoutMillis: 30000, ssl: /sslmode=(require|true)|ssl=true/.test(PGURL) ? { rejectUnauthorized: false } : undefined });
  DIALECT = 'postgres';
  let lastErr = null;
  for (let i = 0; i < 10; i++) {
    try { await pool.query('SELECT 1'); lastErr = null; break; }
    catch (e) { lastErr = e; console.error('PostgreSQL injoignable (' + (i + 1) + '/10) : ' + e.message); await new Promise(r => setTimeout(r, 3000)); }
  }
  if (lastErr) throw new Error('PostgreSQL injoignable : ' + lastErr.message);
}
// opportunities / campaigns / invoices : tables historiques conservées pour compatibilité (plus utilisées par l'UI v3)
const DDL_COMMON = (T, TS, ID, R) => `
CREATE TABLE IF NOT EXISTS contacts(id ${ID}, name TEXT, email TEXT, phone TEXT, company TEXT, source TEXT, tags TEXT, notes TEXT, created ${TS});
CREATE TABLE IF NOT EXISTS opportunities(id ${ID}, contact_id INTEGER, title TEXT, value ${R} DEFAULT 0, stage TEXT DEFAULT 'Nouveau', status TEXT DEFAULT 'open', created ${TS}, updated ${TS});
CREATE TABLE IF NOT EXISTS activities(id ${ID}, contact_id INTEGER, type TEXT, text TEXT, created ${TS});
CREATE TABLE IF NOT EXISTS tasks(id ${ID}, contact_id INTEGER, title TEXT, due TEXT, done INTEGER DEFAULT 0, created ${TS});
CREATE TABLE IF NOT EXISTS campaigns(id ${ID}, name TEXT, channel TEXT, budget ${R} DEFAULT 0, created ${TS});
CREATE TABLE IF NOT EXISTS invoices(id ${ID}, contact_id INTEGER, type TEXT DEFAULT 'devis', number TEXT, items TEXT, tva ${R} DEFAULT 19, total ${R} DEFAULT 0, status TEXT DEFAULT 'brouillon', created ${TS});
CREATE TABLE IF NOT EXISTS links(id ${ID}, title TEXT, url TEXT, category TEXT);
CREATE TABLE IF NOT EXISTS webhook_log(id ${ID}, event TEXT, status TEXT, payload TEXT, created ${TS});
CREATE TABLE IF NOT EXISTS chat_messages(id ${ID}, agent TEXT, session TEXT, role TEXT, content TEXT, created ${TS});
CREATE INDEX IF NOT EXISTS idx_chat ON chat_messages(agent,session,id);
CREATE TABLE IF NOT EXISTS trackers(id ${ID}, name TEXT, workflow_id TEXT, workflow_name TEXT, node TEXT, mode TEXT DEFAULT 'items', cols TEXT DEFAULT '[]', lim INTEGER DEFAULT 50, created ${TS});
CREATE TABLE IF NOT EXISTS tracker_snapshots(id ${ID}, tracker_id INTEGER, kpis TEXT, days TEXT, aggs TEXT, cols TEXT, rows TEXT, total INTEGER DEFAULT 0, created ${TS});
CREATE INDEX IF NOT EXISTS idx_snap ON tracker_snapshots(tracker_id,id);
CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS alerts(id ${ID}, contact_id INTEGER, source TEXT DEFAULT 'system', type TEXT, severity TEXT DEFAULT 'info', title TEXT, message TEXT, meta TEXT DEFAULT '{}', dedupe TEXT, status TEXT DEFAULT 'unread', created ${TS});
CREATE INDEX IF NOT EXISTS idx_alerts ON alerts(status,created);
CREATE TABLE IF NOT EXISTS audit_log(id ${ID}, contact_id INTEGER, entity TEXT, entity_id INTEGER, action TEXT, detail TEXT, created ${TS});
CREATE INDEX IF NOT EXISTS idx_audit ON audit_log(contact_id,id);
CREATE TABLE IF NOT EXISTS contracts(id ${ID}, contact_id INTEGER, name TEXT, type TEXT, insurer TEXT, reference TEXT, premium ${R} DEFAULT 0, start TEXT, expiry TEXT, status TEXT DEFAULT 'actif', notes TEXT, created ${TS});
CREATE TABLE IF NOT EXISTS payments(id ${ID}, contact_id INTEGER, contract_id INTEGER, label TEXT, amount ${R} DEFAULT 0, due TEXT, paid_at TEXT, status TEXT DEFAULT 'en attente', method TEXT, notes TEXT, created ${TS});
CREATE INDEX IF NOT EXISTS idx_pay ON payments(status,due);
`;
if (pool) {
  for (const st of DDL_COMMON('pg', 'TIMESTAMPTZ DEFAULT now()', 'SERIAL PRIMARY KEY', 'DOUBLE PRECISION').split(';').filter(s => s.trim())) await pool.query(st);
} else {
  db = new DatabaseSync(dataDir + '/crm.db');
  db.exec('PRAGMA busy_timeout=5000');
  db.exec(DDL_COMMON('sq', 'TEXT DEFAULT CURRENT_TIMESTAMP', 'INTEGER PRIMARY KEY', 'REAL'));
}
try { await (pool ? pool.query('ALTER TABLE activities ADD COLUMN type TEXT') : db.exec('ALTER TABLE activities ADD COLUMN type TEXT')); } catch {}
try { await (pool ? pool.query('ALTER TABLE alerts ADD COLUMN dedupe TEXT') : db.exec('ALTER TABLE alerts ADD COLUMN dedupe TEXT')); } catch {}

// Adaptateur : mêmes helpers all/one/run pour SQLite et PostgreSQL (async)
const pgSql = s => {
  let max = 0;
  let out = s.replace(/\?(\d+)/g, (m, n) => { max = Math.max(max, +n); return '$' + n; });
  return out.replace(/\?/g, () => '$' + (++max));
};
const normRows = rows => rows.map(r => { const o = {}; for (const k in r) o[k] = r[k] instanceof Date ? tsStr(r[k]) : r[k]; return o; });
const all = async (s, ...p) => pool ? normRows((await pool.query(pgSql(s), p)).rows) : db.prepare(s).all(...p);
const one = async (s, ...p) => (await all(s, ...p))[0];
const run = async (s, ...p) => {
  if (!pool) { const r = db.prepare(s).run(...p); return { changes: r.changes, lastInsertRowid: r.lastInsertRowid }; }
  let q2 = pgSql(s);
  // la table settings n'a pas de colonne id : pas de RETURNING
  if (/^insert/i.test(q2.trim()) && !/insert\s+into\s+settings/i.test(q2)) q2 += ' RETURNING id';
  const r = await pool.query(q2, p);
  return { changes: r.rowCount, lastInsertRowid: r.rows[0] ? r.rows[0].id : null };
};
const F = {
  contacts: ['name', 'email', 'phone', 'company', 'source', 'tags', 'notes'],
  activities: ['contact_id', 'type', 'text'],
  tasks: ['contact_id', 'title', 'due', 'done'],
  contracts: ['contact_id', 'name', 'type', 'insurer', 'reference', 'premium', 'start', 'expiry', 'status', 'notes'],
  payments: ['contact_id', 'contract_id', 'label', 'amount', 'due', 'paid_at', 'status', 'method', 'notes'],
  links: ['title', 'url', 'category'],
  trackers: ['name', 'workflow_id', 'workflow_name', 'node', 'mode', 'cols', 'lim']
};
const FA = { ...F, alerts: ['contact_id', 'source', 'type', 'severity', 'title', 'message', 'meta', 'dedupe', 'status'] };
const HAS = ['activities', 'tasks', 'contracts', 'payments'];

// ---------- cache Redis optionnel (accélère le dashboard n8n ; la persistance reste en SQL) ----------
let RC = null;
if (env.REDIS_URL) {
  try { const { createClient } = await import('redis'); RC = createClient({ url: env.REDIS_URL }); RC.on('error', () => {}); await RC.connect(); console.log('Redis connecté : ' + env.REDIS_URL); }
  catch (e) { console.warn('Redis non disponible : ' + e.message); RC = null; }
}
const TTL = Math.max(5, parseInt(env.REDIS_TTL, 10) || 30);
// Cache mémoire : actif même sans Redis, évite de re-interroger n8n à chaque clic
const MC = new Map();
const cached = async (key, ttl, fn) => {
  const h = MC.get(key);
  if (h && h.e > Date.now()) return h.v;
  let v;
  if (!RC) v = await fn();
  else {
    try { const r = await RC.get(key); if (r) v = JSON.parse(r); } catch {}
    if (v === undefined) { v = await fn(); try { await RC.set(key, JSON.stringify(v), { EX: ttl }); } catch {} }
  }
  MC.set(key, { v, e: Date.now() + ttl * 1000 });
  if (MC.size > 150) MC.delete(MC.keys().next().value);
  return v;
};

// ---------- webhook sortant CRM -> n8n ----------
const post = async body => { try { const r = await fetch(HOOK, { method: 'POST', headers: { 'content-type': 'application/json' }, body, signal: AbortSignal.timeout(10000), ...DISPATCH }); return r.ok ? 'ok' : 'erreur ' + r.status; } catch { return 'échec'; } };
const emit = async (event, data) => {
  try {
    const body = JSON.stringify({ event, data, at: new Date().toISOString() });
    const st = HOOK ? await post(body) : 'non configuré';
    await run('INSERT INTO webhook_log(event,status,payload) VALUES(?,?,?)', event, st, body);
    const m = await one('SELECT MAX(id) m FROM webhook_log');
    if (m && m.m > 500) await run('DELETE FROM webhook_log WHERE id < ?', m.m - 500);
  } catch (e) { console.error('webhook_log : ' + e.message); }
};
const act = async (cid, type, text) => { if (cid) await run('INSERT INTO activities(contact_id,type,text) VALUES(?,?,?)', cid, type, text); };
// Journal d'actions : alimente l'historique complet de la fiche contact
const audit = (contact_id, entity, entity_id, action, detail) => run('INSERT INTO audit_log(contact_id,entity,entity_id,action,detail) VALUES(?,?,?,?,?)', contact_id, entity, entity_id, action, String(detail || '').slice(0, 200));
const REQ = { contacts: ['name'], tasks: ['title'], contracts: ['name'], payments: ['label'], links: ['title', 'url'], trackers: ['name', 'workflow_id', 'node'] };
const bad = m => Object.assign(new Error(m), { code: 400 });
const check = (t, b, partial) => {
  for (const f of REQ[t] || []) if ((!partial || b[f] !== undefined) && !String(b[f] ?? '').trim()) throw bad('Champ obligatoire : ' + f);
  if (t === 'links' && b.url !== undefined && !/^https?:\/\//i.test(b.url)) throw bad('Adresse http(s) requise');
};
const closeAlerts = (kind, id) => run("UPDATE alerts SET status='resolved' WHERE dedupe LIKE ? AND status IN ('unread','read')", kind + ':' + id + ':%');
const prep = b => { const o = { ...b };
  for (const f of ['contact_id', 'contract_id']) if (o[f] === '') o[f] = null;
  for (const f of ['premium', 'amount']) if (o[f] !== undefined) o[f] = Number(o[f]) || 0;
  if (o.done !== undefined) o.done = Number(o.done) ? 1 : 0;
  if (o.cols !== undefined && typeof o.cols !== 'string') o.cols = JSON.stringify(o.cols); return o; };
const insert = async (t, b) => {
  b = prep(b);
  const k = FA[t].filter(f => b[f] !== undefined);
  if (pool) return (await all(`INSERT INTO ${t}(${k.join(',')}) VALUES(${k.map(() => '?').join(',')}) RETURNING *`, ...k.map(f => b[f])))[0];
  const r = await run(`INSERT INTO ${t}(${k.join(',')}) VALUES(${k.map(() => '?').join(',')})`, ...k.map(f => b[f]));
  return one(`SELECT * FROM ${t} WHERE id=?`, r.lastInsertRowid);
};
const update = async (t, id, b) => {
  b = prep(b);
  const k = FA[t].filter(f => b[f] !== undefined);
  if (k.length) await run(`UPDATE ${t} SET ${k.map(f => f + '=?').join(',')} WHERE id=?`, ...k.map(f => b[f]), id);
  return one(`SELECT * FROM ${t} WHERE id=?`, id);
};

// ---------- client n8n ----------
const n8nErr = (m, code = 502) => Object.assign(new Error(m), { code });
const n8n = async (path, params = {}) => {
  if (!N8N_BASE || !N8N_KEY) throw n8nErr('n8n non configuré : définis N8N_URL et N8N_API_KEY dans Coolify', 400);
  const u = new URL(N8N_BASE + '/api/v1' + path);
  for (const [k, v] of Object.entries(params)) if (v !== undefined && v !== null && v !== '') u.searchParams.set(k, v);
  let r;
  try { r = await fetch(u, { headers: { 'X-N8N-API-KEY': N8N_KEY, accept: 'application/json' }, signal: AbortSignal.timeout(45000), ...DISPATCH }); }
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
const flat = (o, pfx = '', m = {}) => { for (const k in o) { const v = o[k]; const p = pfx ? pfx + '.' + k : k; if (v && typeof v === 'object' && !Array.isArray(v)) flat(v, p, m); else if (Array.isArray(v)) m[p] = v.length ? flat(v[0], p + '[]', {}) && v.length + ' élément(s)' : '[]'; else m[p] = v; } return m; };
const show = v => (v === undefined || v === null ? '' : typeof v === 'object' ? JSON.stringify(v) : v);
const day = d => (d ? new Date(d).toISOString().slice(0, 10) : '');
const lastDays = n => { const o = []; for (let i = n - 1; i >= 0; i--) o.push(new Date(Date.now() - i * 864e5).toISOString().slice(0, 10)); return o; };

const overview = async () => {
  const [wf, ex] = await Promise.all([pages('/workflows', { limit: 250 }, 250), pages('/executions', { limit: 250 }, 300)]);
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

// Nombre d'éléments détectés pour chaque node du workflow (dernières exécutions avec données)
const nodeStats = async wid => {
  const ex = (await n8n('/executions', { workflowId: wid, includeData: 'true', limit: 12 })).data || [];
  const nodes = {};
  for (const x of ex) {
    const rd = runData(x); if (!rd) continue;
    for (const name of Object.keys(rd)) {
      const items = nodeItems(rd, name);
      const n = (nodes[name] ||= { count: items.length, runs: 0, max: 0, sum: 0, errors: 0, lastError: null });
      n.runs++; n.count = items.length; n.max = Math.max(n.max, items.length); n.sum += items.length;
      const err = (rd[name].find(e2 => e2.error) || {}).error;
      if (err) { n.errors++; if (!n.lastError) n.lastError = err.message || String(err); }
    }
  }
  const list = Object.entries(nodes).map(([name, n]) => ({ name, count: n.count, runs: n.runs, max: n.max, avg: n.runs ? Math.round(n.sum / n.runs * 10) / 10 : 0, errors: n.errors, lastError: n.lastError })).sort((a, b) => b.runs - a.runs || a.name.localeCompare(b.name));
  return { nodes: list, sampled: ex.length };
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
const getPath = (o, p) => p.split('.').reduce((a, k) => (a == null ? a : (/^\[\d+\]$/.test(k) ? a[+k.slice(1, -1)] : a[k])), o);

// Conservation des statistiques d'exécution et des résultats du node (archivage en base)
const saveSnapshot = async (t, d) => {
  await run('INSERT INTO tracker_snapshots(tracker_id,kpis,days,aggs,cols,rows,total) VALUES(?,?,?,?,?,?,?)', t.id, JSON.stringify(d.kpis), JSON.stringify(d.days), JSON.stringify(d.aggs), JSON.stringify(d.cols), JSON.stringify(d.rows.slice(0, 500)), d.total);
  const m = await one('SELECT MAX(id) m FROM tracker_snapshots WHERE tracker_id=?', t.id);
  if (m) await run('DELETE FROM tracker_snapshots WHERE tracker_id=? AND id < ?', t.id, m.m - 40);
};
const snapAge = s => s ? Date.now() - new Date(String(s).includes('T') ? s : String(s).replace(' ', 'T') + 'Z').getTime() : Infinity;

// ---------- alertes & notifications ----------
const addDays = n => new Intl.DateTimeFormat('en-CA', { timeZone: TZ }).format(Date.now() + n * 864e5);
const todayStr = () => addDays(0);
const notify = async a => {
  if (a.dedupe) { // alerte automatique : une seule fois, même résolue ou supprimée
    const ex = await one('SELECT id FROM alerts WHERE dedupe=? AND status != ?', a.dedupe, a.source === 'n8n' ? 'resolved' : ''); if (ex) return null; }
  const d = await insert('alerts', { contact_id: a.contact_id || null, source: a.source || 'system', type: a.type || 'info', severity: a.severity || 'info', title: a.title, message: a.message || '', meta: JSON.stringify(a.meta || {}), dedupe: a.dedupe || null, status: 'unread' });
  emit('alert.created', d);
  return d;
};
// Détection automatique : tâches à échéance, contrats qui expirent, retards de paiement
const scanAlerts = async () => {
  const T = todayStr(), until = addDays(ALERT_DAYS);
  for (const t of await all('SELECT id,contact_id,title,due FROM tasks WHERE done=0 AND due IS NOT NULL AND due<=?', T))
    await notify({ contact_id: t.contact_id, source: 'system', type: 'task', severity: 'warning', title: 'Tâche à échéance : ' + t.title, message: 'Prévue le ' + t.due, meta: { task_id: t.id }, dedupe: 'task:' + t.id + ':' + t.due });
  for (const c of await all("SELECT id,contact_id,name,expiry FROM contracts WHERE status='actif' AND expiry IS NOT NULL AND expiry<=?", until)) {
    const exp = c.expiry <= T;
    await notify({ contact_id: c.contact_id, source: 'system', type: 'contract', severity: exp ? 'critical' : 'warning', title: (exp ? 'Contrat expiré : ' : 'Contrat à expiration : ') + c.name, message: 'Échéance ' + c.expiry, meta: { contract_id: c.id }, dedupe: 'contract:' + c.id + ':' + c.expiry });
  }
  for (const p of await all("SELECT id,contact_id,label,amount,due FROM payments WHERE status NOT IN ('payé','annulé') AND due IS NOT NULL AND due<?", T))
    await notify({ contact_id: p.contact_id, source: 'system', type: 'payment', severity: 'critical', title: 'Retard de paiement : ' + p.label, message: 'Échéance dépassée depuis le ' + p.due, meta: { payment_id: p.id }, dedupe: 'payment:' + p.id + ':' + p.due });
};
let lastScan = 0;
const maybeScan = async () => { if (Date.now() - lastScan < 60000) return; lastScan = Date.now(); try { await scanAlerts(); } catch (e) { console.error('scanAlerts : ' + e.message); } };
const unreadCount = async () => (await one('SELECT COUNT(*) n FROM alerts WHERE status=\'unread\'')).n;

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
  res('tasks', 'Tasks', { contact_id: I, title: S, due: { type: 'string', description: 'YYYY-MM-DD' }, done: I });
  res('activities', 'Activities', { contact_id: I, type: { type: 'string', description: 'Note|Appel|WhatsApp|Email|RDV' }, text: S });
  res('contracts', 'Contracts', { contact_id: I, name: S, type: S, insurer: S, reference: S, premium: N, start: S, expiry: S, status: { type: 'string', description: 'actif|suspendu|terminé' }, notes: S });
  res('payments', 'Payments', { contact_id: I, contract_id: I, label: S, amount: N, due: { type: 'string', description: 'YYYY-MM-DD' }, status: { type: 'string', description: 'en attente|payé|annulé' }, method: S, notes: S });
  paths['/api/leads'] = { post: op('createLead', 'Créer ou mettre à jour un contact (lead)', { requestBody: body({ name: S, email: S, phone: S, company: S, source: S }) }) };
  paths['/api/hooks/alert'] = { post: op('pushAlert', 'Créer une alerte dans le CRM (échec de workflow, retard de paiement, échéance…)', { requestBody: body({ title: S, message: S, severity: { type: 'string', description: 'info|warning|critical' }, contact_id: I, contact_email: S, contact_phone: S }) }) };
  paths['/api/alerts'] = { get: op('listAlerts', 'Lister les alertes et notifications') };
  paths['/api/stats'] = { get: op('getStats', 'Compteurs du CRM : contacts, tâches dues, alertes non lues, contrats à échéance, retards de paiement') };
  return { openapi: '3.0.0', info: { title: 'CRM', version: '3.0.0' }, servers: [{ url: base }], paths, components: { securitySchemes: { k: { type: 'http', scheme: 'bearer' } } }, security: [{ k: [] }] };
};

// ---------- chat / mémoire ----------
const resolve = async (a, s) => { if (s && s !== 'current') return s; const r = await one('SELECT session FROM chat_messages WHERE agent=? ORDER BY id DESC LIMIT 1', a); return r ? r.session : 'main'; };
const hist = async (a, s, n) => { const rows = await all('SELECT id,role,content,created FROM chat_messages WHERE agent=? AND session=? ORDER BY id DESC LIMIT ?', a, s, n); rows.reverse(); return rows; };
const addMsg = (a, s, r, c) => run('INSERT INTO chat_messages(agent,session,role,content) VALUES(?,?,?,?)', a, s, r, c);

const readJson = async req => { const parts = []; let n = 0;
  for await (const c of req) { n += c.length; if (n > 1e6) throw Object.assign(new Error('Requête trop volumineuse'), { code: 413 }); parts.push(c); }
  try { return JSON.parse(Buffer.concat(parts).toString() || '{}') || {}; } catch { throw Object.assign(new Error('JSON invalide'), { code: 400 }); } };

http.createServer(async (req, res) => {
  const U = new URL(req.url, 'http://x'), p = U.pathname, q = U.searchParams;
  const gz = () => (req.headers['accept-encoding'] || '').includes('gzip');
  const send = (c, d) => {
    const t = typeof d === 'string' ? d : JSON.stringify(d);
    const buf = Buffer.from(t);
    if (gz() && buf.length > 1024) { res.writeHead(c, { 'content-type': 'application/json', 'content-encoding': 'gzip', vary: 'Accept-Encoding' }); return res.end(zlib.gzipSync(buf)); }
    res.writeHead(c, { 'content-type': 'application/json' }); res.end(buf);
  };
  try {
    if (p === '/' || p === '/index.html') {
      const buf = fs.readFileSync(INDEX_FILE);
      if (gz()) { res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'content-encoding': 'gzip', vary: 'Accept-Encoding', 'cache-control': 'no-cache' }); return res.end(zlib.gzipSync(buf)); }
      res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' }); return res.end(buf);
    }
    if (p === '/health') return send(200, { ok: 1, db: DIALECT, redis: !!RC });
    if (p === '/openapi.json') return send(200, spec(env.PUBLIC_URL || `http://${req.headers.host}`));
    const fm = p.match(/^\/fonts\/(poppins-latin-(?:400|500|600|700)-normal\.woff2)$/);
    if (fm) { try { const f = fs.readFileSync('/app/fonts/node_modules/@fontsource/poppins/files/' + fm[1]); res.writeHead(200, { 'content-type': 'font/woff2', 'cache-control': 'public,max-age=31536000,immutable' }); return res.end(f); } catch { return send(404, {}); } }
    if (!p.startsWith('/api/')) return send(404, {});
    const hookRoute = /^\/api\/(hooks|leads)(\/|$)/.test(p);
    if (!sameKey((req.headers.authorization || '').replace(/^Bearer /, '')) && !(hookRoute && sameKey(q.get('key')))) return send(401, { error: 'unauthorized' });

    let b = req.method === 'GET' || req.method === 'DELETE' ? {} : await readJson(req);
    const [, , r, id, sub, sub2] = p.split('/');

    if (id && (F[r] || r === 'alerts') && !/^\d+$/.test(id) && id !== 'read-all') return send(400, { error: 'identifiant invalide' });

    // ----- n8n -----
    if (r === 'n8n') {
      try {
        if (id === 'status') {
          if (!N8N_BASE || !N8N_KEY) return send(200, { configured: false, base: N8N_BASE, hasKey: !!N8N_KEY });
          try { await n8n('/workflows', { limit: 1 }); return send(200, { configured: true, ok: true, base: N8N_BASE }); } catch (e) { return send(200, { configured: true, ok: false, base: N8N_BASE, error: e.message }); }
        }
        if (id === 'overview') return send(200, await cached('n8n:ov:' + N8N_BASE, TTL, overview));
        if (id === 'workflows') return send(200, await cached('n8n:wf:' + N8N_BASE, 60, async () => (await pages('/workflows', { limit: 250 }, 1000)).map(w => ({ id: w.id, name: w.name, active: !!w.active })).sort((a, c) => a.name.localeCompare(c.name))));
        if (id === 'schema') return send(200, await schema(q.get('workflowId')));
        if (id === 'nodes') return send(200, await nodeStats(q.get('workflowId')));
        if (id === 'executions' && !sub) {
          const lim = Math.min(250, +q.get('limit') || 50);
          const ex = await cached('n8n:ex:' + N8N_BASE + ':' + q.get('workflowId') + ':' + q.get('status') + ':' + lim, 15, () => pages('/executions', { workflowId: q.get('workflowId'), status: q.get('status'), limit: lim }, lim));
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

    // ----- trackers (onglets de suivi n8n) + archivages -----
    if (r === 'trackers' && id && sub === 'data' && req.method === 'GET') {
      const t = await one('SELECT * FROM trackers WHERE id=?', id); if (!t) return send(404, { error: 'introuvable' });
      try {
        const force = q.get('force') === '1';
        const last = await one('SELECT id,created FROM tracker_snapshots WHERE tracker_id=? ORDER BY id DESC LIMIT 1', t.id);
        // Snapshot < 60 s : servi depuis l'archive, sans re-interroger n8n (force=1 pour rafraîchir)
        if (!force && last && snapAge(last.created) < 60000) {
          const s = await one('SELECT * FROM tracker_snapshots WHERE tracker_id=? AND id=?', t.id, last.id);
          return send(200, { kpis: JSON.parse(s.kpis || '{}'), cols: JSON.parse(s.cols || '[]'), rows: JSON.parse(s.rows || '[]'), total: s.total, aggs: JSON.parse(s.aggs || '[]'), days: JSON.parse(s.days || '[]'), archived: false });
        }
        const d = await trackerData(t);
        await saveSnapshot(t, d);
        d.archived = true;
        return send(200, d);
      } catch (e) { return send(e.code || 500, { error: e.message }); }
    }
    if (r === 'trackers' && id && sub === 'snapshots' && req.method === 'GET' && !sub2) {
      const l = await all('SELECT id,created,kpis,total FROM tracker_snapshots WHERE tracker_id=? ORDER BY id DESC LIMIT 40', id);
      return send(200, l.map(x => ({ id: x.id, created: x.created, total: x.total, kpis: JSON.parse(x.kpis || '{}') })));
    }
    if (r === 'trackers' && id && sub === 'snapshots' && req.method === 'GET' && sub2) {
      const s = await one('SELECT * FROM tracker_snapshots WHERE tracker_id=? AND id=?', id, sub2);
      if (!s) return send(404, { error: 'introuvable' });
      return send(200, { id: s.id, created: s.created, total: s.total, kpis: JSON.parse(s.kpis || '{}'), days: JSON.parse(s.days || '[]'), aggs: JSON.parse(s.aggs || '[]'), cols: JSON.parse(s.cols || '[]'), rows: JSON.parse(s.rows || '[]') });
    }
    if (r === 'trackers' && id && sub === 'snapshots' && req.method === 'DELETE' && sub2) {
      await run('DELETE FROM tracker_snapshots WHERE tracker_id=? AND id=?', id, sub2);
      return send(200, { ok: 1 });
    }

    // ----- alertes & notifications (remplacent les opportunités) -----
    if (r === 'alerts') {
      if (req.method === 'GET') {
        await maybeScan();
        const st = q.get('status'), sv = q.get('severity');
        const rows = await all('SELECT a.*, c.name contact_name FROM alerts a LEFT JOIN contacts c ON c.id=a.contact_id WHERE a.status<>? AND (CAST(? AS TEXT) IS NULL OR a.status=?) AND (CAST(? AS TEXT) IS NULL OR a.severity=?) ORDER BY a.id DESC LIMIT 300', 'dismissed', st, st, sv, sv);
        return send(200, rows.map(x => ({ ...x, meta: JSON.parse(x.meta || '{}') })));
      }
      if (req.method === 'POST' && id === 'read-all') { await run("UPDATE alerts SET status='read' WHERE status='unread'"); return send(200, { ok: 1 }); }
      if (req.method === 'POST') { const d = await notify(b); return send(200, d); }
      if (req.method === 'PUT' && id) { const d = await update('alerts', id, { status: b.status }); return send(200, d); }
      if (req.method === 'DELETE' && id) { await run("UPDATE alerts SET status='dismissed' WHERE id=?", id); return send(200, { ok: 1 }); }
    }
    if (r === 'notifications' && req.method === 'GET') {
      await maybeScan();
      const count = await unreadCount();
      const items = await all('SELECT a.*, c.name contact_name FROM alerts a LEFT JOIN contacts c ON c.id=a.contact_id WHERE a.status=\'unread\' ORDER BY a.id DESC LIMIT 12');
      return send(200, { count, items: items.map(x => ({ ...x, meta: JSON.parse(x.meta || '{}') })) });
    }
    // Webhook entrant : les workflows n8n poussent leurs alertes ici
    if (r === 'hooks' && req.method === 'POST') {
      const list = Array.isArray(b) ? b : [b];
      const out = [];
      for (const a of list) {
        if (!a || !a.title) { out.push({ error: 'title requis' }); continue; }
        let cid = a.contact_id || null;
        if (!cid && a.contact_email) { const c = await one('SELECT id FROM contacts WHERE email=?', a.contact_email); cid = c?.id || null; }
        if (!cid && a.contact_phone) { const c = await one('SELECT id FROM contacts WHERE phone=?', a.contact_phone); cid = c?.id || null; }
        const d = await notify({ title: a.title, message: a.message, severity: a.severity, type: a.type || 'workflow', source: 'n8n', contact_id: cid, dedupe: a.dedupe, meta: a.meta });
        if (d) out.push(d);
      }
      return send(200, { ok: 1, created: out.length, alerts: out });
    }
    if (r === 'audit' && req.method === 'GET') return send(200, await all('SELECT a.*, c.name contact_name FROM audit_log a LEFT JOIN contacts c ON c.id=a.contact_id ORDER BY a.id DESC LIMIT ?', Math.min(200, +q.get('limit') || 30)));

    // ----- contacts : historique complet -----
    if (r === 'contacts' && id && sub === 'history' && req.method === 'GET') {
      const c = await one('SELECT * FROM contacts WHERE id=?', id); if (!c) return send(404, { error: 'introuvable' });
      const [acts, tks, als, ctr, pms, aud] = await Promise.all([
        all('SELECT id,type,text,created FROM activities WHERE contact_id=? ORDER BY id DESC LIMIT 300', id),
        all('SELECT id,title,due,done,created FROM tasks WHERE contact_id=? ORDER BY id DESC LIMIT 200', id),
        all("SELECT id,type,severity,title,message,status,created FROM alerts WHERE contact_id=? AND status<>'dismissed' ORDER BY id DESC LIMIT 200", id),
        all('SELECT id,name,type,insurer,premium,expiry,status FROM contracts WHERE contact_id=? ORDER BY id DESC LIMIT 100', id),
        all('SELECT id,label,amount,due,paid_at,status,method FROM payments WHERE contact_id=? ORDER BY id DESC LIMIT 200', id),
        all('SELECT id,entity,entity_id,action,detail,created FROM audit_log WHERE contact_id=? ORDER BY id DESC LIMIT 400', id)
      ]);
      return send(200, { contact: c, activities: acts, tasks: tks, alerts: als, contracts: ctr, payments: pms, audit: aud });
    }

    // ----- CRUD générique -----
    if (F[r]) {
      if (req.method === 'GET') {
        if (r === 'contacts') return send(200, id ? (await one('SELECT * FROM contacts WHERE id=?', id)) || {} : await all('SELECT * FROM contacts WHERE LOWER(name) LIKE LOWER(?1) OR LOWER(email) LIKE LOWER(?1) OR phone LIKE ?1 OR LOWER(company) LIKE LOWER(?1) ORDER BY id DESC', `%${q.get('q') || ''}%`));
        if (id) return send(200, (await one(`SELECT * FROM ${r} WHERE id=?`, id)) || {});
        if (HAS.includes(r)) return send(200, await all(`SELECT t.*, c.name contact_name FROM ${r} t LEFT JOIN contacts c ON c.id=t.contact_id WHERE (CAST(?1 AS INTEGER) IS NULL OR t.contact_id=?1) ORDER BY t.id DESC`, q.get('contact_id')));
        return send(200, await all(`SELECT * FROM ${r} ORDER BY id DESC`));
      }
      if (req.method === 'POST') {
        check(r, b);
        const d = await insert(r, b);
        const cid = d.contact_id || (r === 'contacts' ? d.id : null);
        await audit(cid, r, d.id, 'création', d.name || d.title || d.label || (d.type ? d.type + ' · ' : '') + (d.text || ''));
        emit(r + '.created', d);
        return send(200, d);
      }
      if (req.method === 'PUT' && id) {
        check(r, b, true);
        const d = await update(r, id, b);
        if (!d) return send(404, { error: 'introuvable' });
        if (r === 'payments' && ['payé', 'annulé'].includes(d.status)) await closeAlerts('payment', id);
        if (r === 'tasks' && d.done) await closeAlerts('task', id);
        if (r === 'contracts' && d.status !== 'actif') await closeAlerts('contract', id);
        const cid = d.contact_id || (r === 'contacts' ? d.id : null);
        await audit(cid, r, d.id, 'modification', d.name || d.title || d.label || (d.type ? d.type + ' · ' : '') + (d.text || ''));
        emit(r + '.updated', d);
        return send(200, d);
      }
      if (req.method === 'DELETE' && id) {
        const old = await one(`SELECT * FROM ${r} WHERE id=?`, id);
        await run(`DELETE FROM ${r} WHERE id=?`, id);
        if (r === 'contacts') for (const t of ['tasks', 'contracts', 'payments', 'alerts', 'activities']) await run(`UPDATE ${t} SET contact_id=NULL WHERE contact_id=?`, id);
        if (r === 'trackers') await run('DELETE FROM tracker_snapshots WHERE tracker_id=?', id);
        if (['tasks', 'contracts', 'payments'].includes(r)) await closeAlerts(r.slice(0, -1), id);
        if (old) await audit(old.contact_id || (r === 'contacts' ? old.id : null), r, id, 'suppression', old.name || old.title || old.label || old.text || '');
        emit(r + '.deleted', { id });
        return send(200, { ok: 1 });
      }
    }
    if (r === 'leads' && req.method === 'POST') {
      b = Object.fromEntries(Object.entries(b).filter(([, v]) => v !== '' && v != null));
      if (!b.name && !b.email && !b.phone) return send(400, { error: 'name, email ou phone requis' });
      let c = (b.email && await one('SELECT * FROM contacts WHERE email=?', b.email)) || (b.phone && await one('SELECT * FROM contacts WHERE phone=?', b.phone));
      c = c ? await update('contacts', c.id, b) : await insert('contacts', { ...b, name: b.name || b.email || b.phone });
      await act(c.id, 'Système', 'Lead reçu' + (b.source ? ' via ' + b.source : ''));
      await audit(c.id, 'contacts', c.id, 'lead', 'Lead reçu' + (b.source ? ' via ' + b.source : ''));
      await notify({ contact_id: c.id, source: 'system', type: 'lead', severity: 'info', title: 'Nouveau lead : ' + (c.name || c.email || c.phone), message: b.source ? 'Source : ' + b.source : '', meta: { contact_id: c.id }, dedupe: 'lead:' + c.id + ':' + Date.now() });
      emit('lead.created', { contact: c });
      return send(200, { contact: c });
    }
    if (r === 'webhook_log') {
      if (req.method === 'GET') return send(200, await all('SELECT id,event,status,created FROM webhook_log ORDER BY id DESC LIMIT 100'));
      if (id === 'test') { await emit('test', { ok: 1 }); return send(200, { ok: 1 }); }
      if (sub === 'retry') { const w = await one('SELECT * FROM webhook_log WHERE id=?', id); if (!w) return send(404, {}); const st = HOOK ? await post(w.payload) : 'non configuré'; await run('UPDATE webhook_log SET status=? WHERE id=?', st, id); return send(200, { status: st }); }
    }
    if (r === 'stats' && req.method === 'GET') {
      await maybeScan();
      const [tc, td, au, ce, pl] = await Promise.all([
        one('SELECT COUNT(*) n FROM contacts'), one('SELECT COUNT(*) n FROM tasks WHERE done=0 AND due IS NOT NULL AND due<=?', todayStr()),
        unreadCount(), one("SELECT COUNT(*) n FROM contracts WHERE status='actif' AND expiry IS NOT NULL AND expiry<=?", addDays(ALERT_DAYS)),
        one("SELECT COUNT(*) n FROM payments WHERE status NOT IN ('payé','annulé') AND due IS NOT NULL AND due<?", todayStr())
      ]);
      return send(200, { contacts: tc.n, tasks_due: td.n, alerts_unread: au, contracts_expiring: ce.n, payments_late: pl.n });
    }
    if (r === 'branding' && req.method === 'POST') {
      const set = async (k, v) => { if (v === '') await run('DELETE FROM settings WHERE key=?', k); else await run('INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value', k, v); };
      if (b.logo !== undefined) { const v = String(b.logo || '').trim(); if (v.length > 400000) return send(400, { error: 'Logo trop lourd (max ~300 Ko) : utilisez une URL ou une image plus petite.' }); await set('logo', v); }
      if (b.company !== undefined) await set('company', String(b.company || '').trim());
      return send(200, { ok: 1 });
    }
    if (r === 'config') {
      const hook = process.env.CHAT_WEBHOOK_URL;
      const agents = (env.AGENTS || '').split(';').map(x => x.trim()).filter(Boolean).map(x => { const i = x.indexOf('='); return i < 0 ? { name: 'Assistant', id: x } : { name: x.slice(0, i).trim() || 'Assistant', id: x.slice(i + 1).trim() }; });
      const a = !agents.length && hook ? [{ name: 'Assistant', id: 'default' }] : agents;
      const S = Object.fromEntries((await all('SELECT key,value FROM settings')).map(x => [x.key, x.value]));
      return send(200, { company: S.company || env.COMPANY || 'Mon entreprise', logo: S.logo || LOGO, librechat: env.LIBRECHAT_URL || '', hook: !!HOOK, chat: !!(hook || (env.LIBRECHAT_URL && env.LIBRECHAT_API_KEY)), n8n: !!(N8N_BASE && N8N_KEY), agents: a, alertDays: ALERT_DAYS, db: { type: DIALECT, redis: !!RC } });
    }
    if (r === 'chat' && id === 'sessions' && req.method === 'GET') return send(200, await all('SELECT m.agent, m.session, g.n, m.created last, m.content preview FROM chat_messages m JOIN (SELECT COUNT(*) n, MAX(id) mid FROM chat_messages GROUP BY agent, session) g ON g.mid=m.id ORDER BY m.id DESC LIMIT 200'));
    if (r === 'chat' && id === 'history') {
      const agent = q.get('agent') || b.agent || 'default';
      if (req.method === 'GET') { const rows = await hist(agent, await resolve(agent, q.get('session')), Math.min(1000, +q.get('limit') || 200)); return send(200, rows); }
      if (req.method === 'POST') {
        const s = await resolve(agent, b.session || 'main'); const list = Array.isArray(b.messages) ? b.messages : [b]; let n = 0;
        for (const m of list) if (['user', 'assistant'].includes(m.role) && typeof m.content === 'string' && m.content) { await addMsg(agent, s, m.role, m.content); n++; }
        return n ? send(200, { ok: 1, saved: n, session: s }) : send(400, { error: 'role et content requis' });
      }
      if (req.method === 'DELETE') { await run('DELETE FROM chat_messages WHERE agent=? AND session=?', agent, await resolve(agent, q.get('session') || 'main')); return send(200, { ok: 1 }); }
    }
    if (r === 'chat' && req.method === 'POST') {
      const agent = String(b.agent || 'default'), session = String(b.session || 'main');
      const msgs = Array.isArray(b.messages) ? b.messages : []; const lm = msgs[msgs.length - 1];
      if (lm && lm.role === 'user' && lm.content) await addMsg(agent, session, 'user', lm.content);
      const ctx = (await hist(agent, session, LIMIT)).map(({ role, content }) => ({ role, content }));
      const wh = process.env.CHAT_WEBHOOK_URL;
      if (wh) {
        // Webhook n8n : réponse complète en un bloc (le workflow exécute sa logique puis répond)
        const x = await fetch(wh, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ agent, session, messages: ctx, message: lm?.content }), signal: AbortSignal.timeout(180000), ...DISPATCH });
        const t = await x.text(); let j; try { j = JSON.parse(t); } catch { j = { reply: t }; }
        if (!x.ok) return send(502, { error: 'n8n ' + x.status + ' — vérifie que le workflow est actif (URL Production)' });
        const reply = String(j.reply ?? j.output ?? j.text ?? j.message ?? '');
        if (reply) await addMsg(agent, session, 'assistant', reply);
        return send(200, { reply, session });
      }
      const base = (env.LIBRECHAT_URL || '').replace(/\/$/, ''), k = env.LIBRECHAT_API_KEY;
      if (!base || !k) return send(400, { error: 'CHAT_WEBHOOK_URL (ou LIBRECHAT_URL et LIBRECHAT_API_KEY) manquant' });
      // LibreChat : streaming SSE — le texte arrive au fil de la génération (latence perçue minimale)
      let x;
      try { x = await fetch(base + '/api/agents/v1/chat/completions', { method: 'POST', headers: { 'content-type': 'application/json', authorization: 'Bearer ' + k }, body: JSON.stringify({ model: agent, messages: ctx, stream: true }), signal: AbortSignal.timeout(180000), ...DISPATCH }); }
      catch (e) { return send(502, { error: 'LibreChat injoignable (' + (e.cause?.code || e.message) + ')' }); }
      if (!x.ok) { const j = await x.json().catch(() => ({})); return send(502, { error: (j.error && (j.error.message || j.error)) || 'LibreChat ' + x.status }); }
      const ct = x.headers.get('content-type') || '';
      res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache', connection: 'keep-alive' });
      const push = o => res.write('data: ' + JSON.stringify(o) + '\n\n');
      let full = '';
      if (ct.includes('text/event-stream')) {
        const reader = x.body.getReader(); const dec = new TextDecoder(); let buf = '';
        for (;;) {
          const { done, value } = await reader.read(); if (done) break;
          buf += dec.decode(value, { stream: true });
          const lines = buf.split('\n'); buf = lines.pop();
          for (const line of lines) {
            const t = line.trim(); if (!t.startsWith('data:')) continue;
            const pl = t.slice(5).trim(); if (pl === '[DONE]') continue;
            try { const j = JSON.parse(pl); const d = j.choices?.[0]?.delta?.content ?? j.delta?.content ?? j.delta ?? (typeof j.content === 'string' ? j.content : ''); if (d) { full += d; push({ delta: d }); } } catch {}
          }
        }
      } else {
        const j = await x.json().catch(() => ({}));
        full = String(j.choices?.[0]?.message?.content || j.message?.content || '');
        if (full) push({ delta: full });
      }
      if (full) await addMsg(agent, session, 'assistant', full);
      push({ done: true, reply: full, session });
      return res.end();
    }
    if (r === 'export') return send(200, Object.assign(Object.fromEntries(await Promise.all(Object.keys(F).map(async t => [t, await all(`SELECT * FROM ${t}`)]))), { alerts: await all('SELECT * FROM alerts'), chat: await all('SELECT id,agent,session,role,created FROM chat_messages'), settings: await all('SELECT * FROM settings'), snapshots: await all('SELECT id,tracker_id,created,total FROM tracker_snapshots ORDER BY id DESC LIMIT 500') }));
    send(404, {});
  } catch (e) { console.error(p, req.method, e.message); if (!res.headersSent) send(Number.isInteger(e.code) ? e.code : 500, { error: String(e.message || e) }); else if (!res.writableEnded) res.end('data: ' + JSON.stringify({ error: 'Réponse interrompue' }) + '\n\n'); }
}).listen(PORT, () => console.log('CRM v3 on ' + PORT + ' | db: ' + DIALECT + (RC ? ' + redis' : '') + ' | n8n: ' + (N8N_BASE && N8N_KEY ? N8N_BASE : 'non configuré') + ' | alertes: tâches, contrats (' + ALERT_DAYS + 'j), paiements'));
