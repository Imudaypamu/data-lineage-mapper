'use strict';
/**
 * Static data lineage extraction from SQL, PySpark, AWS Glue and dbt sources.
 * extract(text, file) -> { reads: [Dataset], writes: [Dataset] }  Dataset = { name, kind, line, via }
 * build(files) -> graph { nodes, edges } with jobs and datasets
 */

const SQL_KEYWORDS = new Set(['select', 'where', 'lateral', 'unnest', 'values', 'table', 'dual', 'only', 'as', 'with', 'on', 'using', 'set', 'the', 'a', 'an', 'json_table', 'generate_series', 'range']);

function normalize(raw) {
  let n = String(raw || '').trim().replace(/^[`"'[]+|[`"'\]]+$/g, '').replace(/[`"[\]]/g, '');
  if (!n) return null;
  if (/^s3[an]?:\/\//i.test(n)) {
    n = n.replace(/^s3[an]?:\/\//i, 's3://').replace(/\{\{[^}]*\}\}/g, '*').replace(/\{[^}]*\}/g, '*');
    n = n.replace(/\/(?:[\w-]+=[^/]*)(?=\/|$)/g, '').replace(/\/\*+(?=\/|$)/g, '').replace(/\/(part-|_SUCCESS)[^/]*$/, '').replace(/\.(parquet|csv|json|orc|avro|gz|snappy)$/i, '').replace(/\/+$/, '');
    return { name: n, kind: 's3' };
  }
  if (/^(dbfs|abfss?|gs|hdfs|file):\/\//i.test(n) || n.startsWith('/')) return { name: n.replace(/\/+$/, ''), kind: 'path' };
  if (!/^[A-Za-z_][\w$]*(\.[A-Za-z_*][\w$]*){0,2}$/.test(n)) return null;
  return { name: n.toLowerCase(), kind: 'table' };
}

function lineOf(text, idx) { let n = 0; for (let i = text.indexOf('\n'); i !== -1 && i < idx; i = text.indexOf('\n', i + 1)) n++; return n; }

// ------------------------------------------------------------------ SQL
function stripSqlComments(s) { return s.replace(/--[^\n]*/g, (m) => ' '.repeat(m.length)).replace(/\/\*[\s\S]*?\*\//g, (m) => m.replace(/[^\n]/g, ' ')); }

function sqlLineage(sql, baseText, baseOffset, jinja) {
  const text = stripSqlComments(sql);
  const reads = []; const writes = [];
  const id = '([`"\\[]?[A-Za-z_][\\w$]*[`"\\]]?(?:\\.[`"\\[]?[A-Za-z_][\\w$]*[`"\\]]?){0,2})';
  const ctes = new Set(); let m;
  const cteRe = /(?:\bwith\s+(?:recursive\s+)?|,\s*)([A-Za-z_]\w*)\s*(?:\([^)]*\))?\s+as\s*\(/gi;
  while ((m = cteRe.exec(text))) ctes.add(m[1].toLowerCase());
  const push = (arr, raw, idx, via) => { const n = normalize(raw); if (!n || (n.kind === 'table' && (ctes.has(n.name) || SQL_KEYWORDS.has(n.name)))) return; arr.push({ ...n, line: lineOf(baseText, baseOffset + idx), via }); };
  const W = [
    [new RegExp(`\\binsert\\s+(?:overwrite|into)\\s+(?:table\\s+)?${id}`, 'gi'), 'INSERT'],
    [new RegExp(`\\bcreate\\s+(?:or\\s+replace\\s+)?(?:temporary\\s+|temp\\s+|external\\s+|materialized\\s+)*(?:table|view)\\s+(?:if\\s+not\\s+exists\\s+)?${id}`, 'gi'), 'CREATE'],
    [new RegExp(`\\bmerge\\s+into\\s+${id}`, 'gi'), 'MERGE'],
    [new RegExp(`\\bupdate\\s+${id}\\s+set\\b`, 'gi'), 'UPDATE'],
    [new RegExp(`\\bdelete\\s+from\\s+${id}`, 'gi'), 'DELETE'],
    [new RegExp(`\\bcopy\\s+${id}\\s*(?:\\([^)]*\\))?\\s+from\\b`, 'gi'), 'COPY']
  ];
  W.forEach(([re, via]) => { while ((m = re.exec(text))) push(writes, m[1], m.index, via); });
  // LOCATION 's3://' after CREATE TABLE belongs to the created table: record as write
  const locRe = /\blocation\s+'([^']+)'/gi; while ((m = locRe.exec(text))) push(writes, m[1], m.index, 'LOCATION');
  const unl = /\bunload\s*\(\s*'([\s\S]*?)'\s*\)\s*to\s+'([^']+)'/gi; while ((m = unl.exec(text))) { push(writes, m[2], m.index, 'UNLOAD'); const inner = sqlLineage(m[1], baseText, baseOffset + m.index, jinja); reads.push(...inner.reads); }
  const copyFrom = /\bcopy\s+[\w."]+\s*(?:\([^)]*\))?\s+from\s+'([^']+)'/gi; while ((m = copyFrom.exec(text))) push(reads, m[1], m.index, 'COPY');
  const rRe = new RegExp(`\\b(from|join|using)\\s+${id}`, 'gi');
  while ((m = rRe.exec(text))) {
    const before = text.slice(Math.max(0, m.index - 30), m.index);
    if (/delete\s+$/i.test(before) || /\bcopy\s+[\w."]+\s*$/i.test(before)) continue;
    if (m[1].toLowerCase() === 'using' && !/\bmerge\b[\s\S]*$/i.test(text.slice(0, m.index))) continue;
    if (/^\s*\(/.test(text.slice(m.index + m[0].length - m[2].length - 1))) continue;
    push(reads, m[2], m.index + m[0].length - m[2].length, m[1].toUpperCase());
  }
  // S3 table functions / direct paths in Spark SQL: parquet.`s3://...`
  const pathRe = /\b(?:parquet|delta|csv|json|orc)\.`([^`]+)`/gi; while ((m = pathRe.exec(text))) push(reads, m[1], m.index, 'PATH');
  if (jinja) {
    const ref = /\{\{\s*ref\(\s*['"]([^'"]+)['"](?:\s*,\s*['"]([^'"]+)['"])?\s*\)\s*\}\}/g; while ((m = ref.exec(sql))) reads.push({ name: (m[2] || m[1]).toLowerCase(), kind: 'dbt', line: lineOf(baseText, baseOffset + m.index), via: 'ref' });
    const src = /\{\{\s*source\(\s*['"]([^'"]+)['"]\s*,\s*['"]([^'"]+)['"]\s*\)\s*\}\}/g; while ((m = src.exec(sql))) reads.push({ name: `${m[1]}.${m[2]}`.toLowerCase(), kind: 'table', line: lineOf(baseText, baseOffset + m.index), via: 'source' });
  }
  // a table both read and written in the same statement (e.g. MERGE target) stays a write
  return { reads, writes };
}

// ------------------------------------------------------------------ Python (PySpark / Glue)
function pyConstants(text) {
  const c = new Map(); let m;
  const re = /^\s*([A-Za-z_]\w*)\s*=\s*(?:f?r?)(["'])([^"'\n]*)\2\s*$/gm;
  while ((m = re.exec(text))) c.set(m[1], m[3]);
  // second pass: resolve f-strings referencing earlier constants
  for (const [k, v] of c) c.set(k, v.replace(/\{(\w+)\}/g, (_, n) => (c.has(n) ? c.get(n) : `{${n}}`)));
  return c;
}
function pyValue(expr, consts) {
  if (!expr) return null;
  expr = expr.trim();
  let m = expr.match(/^f?r?(["'])([\s\S]*?)\1$/);
  if (m) return m[2].replace(/\{(\w+)\}/g, (_, n) => (consts.has(n) ? consts.get(n) : '*'));
  m = expr.match(/^([A-Za-z_]\w*)$/); if (m && consts.has(m[1])) return consts.get(m[1]);
  m = expr.match(/^([A-Za-z_]\w*)\s*\+\s*f?(["'])([^"']*)\2$/); if (m && consts.has(m[1])) return consts.get(m[1]) + m[3];
  m = expr.match(/^(?:os\.path\.join|posixpath\.join)\(([^)]*)\)$/); if (m) return m[1].split(',').map((x) => pyValue(x, consts) || '*').join('/');
  return null;
}
function argAt(s, open) { let d = 0; for (let i = open; i < s.length; i++) { const ch = s[i]; if (ch === '"' || ch === "'") { const q = s.substr(i, 3) === ch.repeat(3) ? ch.repeat(3) : ch; i = s.indexOf(q, i + q.length); if (i < 0) return s.length; i += q.length - 1; continue; } if ('([{'.includes(ch)) d++; else if (')]}'.includes(ch)) { d--; if (!d) return i; } } return s.length; }

function pythonLineage(text) {
  const code = text.replace(/#[^\n]*/g, (m) => ' '.repeat(m.length));
  const consts = pyConstants(code); const reads = []; const writes = [];
  const add = (arr, raw, idx, via) => { const n = normalize(raw); if (n) arr.push({ ...n, line: lineOf(text, idx), via }); };
  let m;
  // spark.table / read.table
  const rt = /\b(?:spark|session|ss)\s*\.\s*(?:read\s*\.\s*)?table\s*\(\s*([^)]+)\)/g; while ((m = rt.exec(code))) add(reads, pyValue(m[1], consts), m.index, 'spark.table');
  // reader chains: .read ... .parquet(...)/.load(...)/.csv(...)
  const rd = /\.\s*read(?:Stream)?\b([\s\S]{0,400}?)\.\s*(parquet|csv|json|orc|text|load|table|avro|delta)\s*\(/g;
  while ((m = rd.exec(code))) {
    const open = m.index + m[0].length - 1; const close = argAt(code, open); const args = code.slice(open + 1, close);
    const first = args.split(/,(?![^([]*[)\]])/)[0];
    let v = /^\s*\w+\s*=/.test(first) ? (args.match(/\bpath\s*=\s*([^,)]+)/) || [])[1] : first;
    if (!v) v = (m[1].match(/\.option\(\s*["']path["']\s*,\s*([^)]+)\)/) || [])[1];
    if (m[2] === 'table' || m[2] === 'load' && v && !/["'/]/.test(String(pyValue(v, consts) || '')) && /^[\w.]+$/.test(String(pyValue(v, consts)))) { add(reads, pyValue(v, consts), m.index, 'read.' + m[2]); continue; }
    add(reads, pyValue(v, consts), m.index, 'read.' + m[2]);
  }
  // writer chains: .write ... .saveAsTable/.insertInto/.parquet/.save
  const wr = /\.\s*write(?:Stream|To)?\b([\s\S]{0,500}?)\.\s*(saveAsTable|insertInto|parquet|csv|json|orc|save|text|avro|toTable|start|createOrReplace|append|overwritePartitions|create)\s*\(/g;
  while ((m = wr.exec(code))) {
    const open = m.index + m[0].length - 1; const close = argAt(code, open); const args = code.slice(open + 1, close);
    let v = args.trim() ? args.split(/,(?![^([]*[)\]])/)[0] : null;
    if (v && /^\s*\w+\s*=/.test(v)) v = (args.match(/\bpath\s*=\s*([^,)]+)/) || [])[1] || null;
    if (!v) { const o = m[1].match(/\.option\(\s*["']path["']\s*,\s*([^)]+)\)/); v = o ? o[1] : null; }
    if (m[0].includes('writeTo')) { const t = m[0].match(/writeTo\s*\(\s*([^)]+)\)/); v = t ? t[1] : v; }
    add(writes, pyValue(v, consts), m.index, 'write.' + m[2]);
  }
  // spark.sql("...")
  const sq = /\b(?:spark|session|ss|sqlContext)\s*\.\s*sql\s*\(\s*f?r?("""|'''|"|')([\s\S]*?)\1/g;
  while ((m = sq.exec(code))) { const sql = m[2].replace(/\{(\w+)\}/g, (_, n) => consts.get(n) || n); const r = sqlLineage(sql, text, m.index + m[0].indexOf(m[2]), false); reads.push(...r.reads); writes.push(...r.writes); }
  // Glue catalog reads/writes
  const gcat = /(create_dynamic_frame|create_data_frame|write_dynamic_frame|write_data_frame)\s*\.\s*from_catalog\s*\(/g;
  while ((m = gcat.exec(code))) {
    const open = m.index + m[0].length - 1; const args = code.slice(open + 1, argAt(code, open));
    const db = pyValue((args.match(/\bdatabase\s*=\s*([^,)]+)/) || [])[1], consts); const tb = pyValue((args.match(/\btable_name\s*=\s*([^,)]+)/) || [])[1], consts);
    if (db && tb) add(/^write/.test(m[1]) ? writes : reads, `${db}.${tb}`, m.index, 'glue.' + m[1]);
  }
  const gopt = /(create_dynamic_frame|write_dynamic_frame)\s*\.\s*from_options\s*\(/g;
  while ((m = gopt.exec(code))) {
    const open = m.index + m[0].length - 1; const args = code.slice(open + 1, argAt(code, open));
    const paths = [...args.matchAll(/["'](s3[an]?:\/\/[^"']+)["']/g)].map((x) => x[1]);
    const vars = [...args.matchAll(/["'](?:paths|path)["']\s*:\s*\[?\s*([A-Za-z_]\w*)/g)].map((x) => consts.get(x[1])).filter(Boolean);
    paths.concat(vars).forEach((p) => add(/^write/.test(m[1]) ? writes : reads, p, m.index, 'glue.' + m[1]));
  }
  const sink = /setCatalogInfo\s*\(([^)]*)\)/g;
  while ((m = sink.exec(code))) { const db = pyValue((m[1].match(/catalogDatabase\s*=\s*([^,)]+)/) || [])[1], consts); const tb = pyValue((m[1].match(/catalogTableName\s*=\s*([^,)]+)/) || [])[1], consts); if (db && tb) add(writes, `${db}.${tb}`, m.index, 'glue.getSink'); }
  // Delta / Iceberg APIs
  const dt = /DeltaTable\s*\.\s*(forName|forPath)\s*\(\s*\w+\s*,\s*([^)]+)\)/g; while ((m = dt.exec(code))) add(writes, pyValue(m[2], consts), m.index, 'DeltaTable.' + m[1]);
  // boto3 s3 copy/put/download
  const b3 = /\.(put_object|upload_file|copy_object)\s*\(([^)]*)\)/g; while ((m = b3.exec(code))) { const b = pyValue((m[2].match(/Bucket\s*=\s*([^,)]+)/) || [])[1], consts); const k = pyValue((m[2].match(/Key\s*=\s*([^,)]+)/) || [])[1], consts); if (b) add(writes, `s3://${b}/${k || ''}`.replace(/\/[^/]*$/, ''), m.index, 'boto3.' + m[1]); }
  // pandas / awswrangler
  const pdr = /\b(?:pd|pandas|wr\.s3)\s*\.\s*read_(?:parquet|csv|json)\s*\(\s*([^,)]+)/g; while ((m = pdr.exec(code))) add(reads, pyValue(m[1], consts), m.index, 'pandas.read');
  const pdw = /\.\s*to_(?:parquet|csv|json)\s*\(\s*([^,)]+)/g; while ((m = pdw.exec(code))) add(writes, pyValue(m[1], consts), m.index, 'pandas.write');
  return { reads, writes };
}

/** Extract lineage for one file. */
function extract(text, file = '') {
  const ext = (file.match(/\.(\w+)$/) || [, ''])[1].toLowerCase();
  let r;
  if (ext === 'py' || ext === 'ipynb' || ext === 'scala') r = ext === 'ipynb' ? pythonLineage(notebookCode(text)) : pythonLineage(text);
  else if (ext === 'sql' || ext === 'hql' || ext === 'ddl') {
    const isDbt = /\{\{\s*(ref|source|config)\s*\(/.test(text);
    r = sqlLineage(text, text, 0, isDbt);
    if (isDbt) { const model = (file.split(/[\\/]/).pop() || '').replace(/\.sql$/i, '').toLowerCase(); r.writes.push({ name: model, kind: 'dbt', line: 0, via: 'dbt model' }); }
  } else r = { reads: [], writes: [] };
  return { reads: dedupe(r.reads), writes: dedupe(r.writes) };
}
function notebookCode(json) { try { const nb = JSON.parse(json); return (nb.cells || []).filter((c) => c.cell_type === 'code').map((c) => [].concat(c.source).join('')).join('\n\n'); } catch (_) { return ''; } }
function dedupe(list) { const seen = new Map(); list.forEach((d) => { const k = d.kind + ':' + d.name; if (!seen.has(k)) seen.set(k, d); }); return [...seen.values()]; }

/**
 * Build the lineage graph from per-file extractions.
 * files: [{ file, rel, reads, writes }]
 */
function build(files) {
  const nodes = new Map(); const edges = [];
  const ds = (d) => { const id = 'd:' + d.kind + ':' + d.name; if (!nodes.has(id)) nodes.set(id, { id, type: 'dataset', kind: d.kind, name: d.name, producers: [], consumers: [] }); return nodes.get(id); };
  files.forEach((f) => {
    if (!f.reads.length && !f.writes.length) return;
    const jid = 'j:' + f.rel;
    nodes.set(jid, { id: jid, type: 'job', name: f.rel.split('/').pop(), rel: f.rel, file: f.file, reads: f.reads.length, writes: f.writes.length, lang: (f.rel.match(/\.(\w+)$/) || [, ''])[1] });
    const writeNames = new Set(f.writes.map((w) => w.kind + ':' + w.name));
    f.reads.filter((r) => !writeNames.has(r.kind + ':' + r.name) || f.writes.find((w) => w.name === r.name && w.via === 'MERGE')).forEach((r) => { const n = ds(r); n.consumers.push(jid); edges.push({ from: n.id, to: jid, line: r.line, via: r.via }); });
    f.writes.forEach((w) => { const n = ds(w); n.producers.push(jid); edges.push({ from: jid, to: n.id, line: w.line, via: w.via }); });
  });
  const list = [...nodes.values()];
  list.filter((n) => n.type === 'dataset').forEach((n) => { n.role = !n.producers.length ? 'source' : !n.consumers.length ? 'sink' : 'intermediate'; });
  return { nodes: list, edges };
}

/** Upstream / downstream closure from a node id. */
function impact(graph, id) {
  const out = new Map(); const inc = new Map();
  graph.edges.forEach((e) => { (out.get(e.from) || out.set(e.from, []).get(e.from)).push(e.to); (inc.get(e.to) || inc.set(e.to, []).get(e.to)).push(e.from); });
  const walk = (start, adj) => { const seen = new Set(); const q = [start]; const depth = new Map([[start, 0]]); while (q.length) { const n = q.shift(); (adj.get(n) || []).forEach((m) => { if (!seen.has(m) && m !== start) { seen.add(m); depth.set(m, depth.get(n) + 1); q.push(m); } }); } return [...seen].map((x) => ({ id: x, depth: depth.get(x) })); };
  return { upstream: walk(id, inc), downstream: walk(id, out) };
}

function toMermaid(graph) {
  const safe = (id) => 'n' + Buffer.from(id).toString('hex').slice(0, 24);
  const lines = ['flowchart LR'];
  graph.nodes.forEach((n) => lines.push(`  ${safe(n.id)}${n.type === 'job' ? `[["⚙ ${n.name}"]]` : n.kind === 's3' ? `[("${n.name}")]` : `[("${n.name}")]`}`));
  graph.edges.forEach((e) => lines.push(`  ${safe(e.from)} --> ${safe(e.to)}`));
  lines.push('  classDef job fill:#ede9fe,stroke:#6a4ce2;');
  const jobs = graph.nodes.filter((n) => n.type === 'job').map((n) => safe(n.id)); if (jobs.length) lines.push(`  class ${jobs.join(',')} job;`);
  return lines.join('\n');
}
function toDot(graph) {
  const q = (s) => '"' + String(s).replace(/"/g, '\\"') + '"';
  return ['digraph lineage {', '  rankdir=LR; node [fontname="Helvetica"];',
    ...graph.nodes.map((n) => `  ${q(n.id)} [label=${q(n.name)}, shape=${n.type === 'job' ? 'box, style="rounded,filled", fillcolor="#ede9fe"' : 'cylinder'}];`),
    ...graph.edges.map((e) => `  ${q(e.from)} -> ${q(e.to)};`), '}'].join('\n');
}

module.exports = { extract, build, impact, toMermaid, toDot, normalize, sqlLineage, pythonLineage };
