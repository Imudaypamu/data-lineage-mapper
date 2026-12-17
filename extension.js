'use strict';
const vscode = require('vscode');
const path = require('path');
const { extract, build, impact, toMermaid, toDot } = require('./lib/lineage');
const { createPanel, findFiles, readText, relPath, saveText, openUntitled } = require('./lib/panel');

const VIEW = 'lineage.dashboard';
const GLOB = '**/*.{py,sql,hql,ipynb,scala}';
let current = null;
let cache = null; // { files, graph, at }

function cfg() { return vscode.workspace.getConfiguration('lineage'); }

async function scan() {
  const uris = await findFiles(cfg().get('include', GLOB), cfg().get('exclude', undefined) || undefined, cfg().get('maxFiles', 5000));
  const files = [];
  await Promise.all(uris.map(async (uri) => {
    let text; try { text = await readText(uri); } catch (_) { return; }
    if (text.length > 3e6) return;
    const r = extract(text, uri.fsPath);
    if (r.reads.length || r.writes.length) files.push({ file: uri.fsPath, rel: relPath(uri), reads: r.reads, writes: r.writes });
  }));
  files.sort((a, b) => a.rel.localeCompare(b.rel));
  cache = { files, graph: build(files), scanned: uris.length, at: Date.now() };
  return cache;
}

function payload(focus) {
  return { graph: cache.graph, files: cache.files, scanned: cache.scanned, at: cache.at, focus: focus || null };
}

function show(context, focus) {
  const { panel, reused, post } = createPanel(context, {
    viewType: VIEW, title: 'Data Lineage', script: 'app.js',
    initial: {},
    onMessage: async (msg, _p, postMsg) => {
      const p = msg.payload || {};
      if (msg.type === 'ready') { if (!cache) await scan(); postMsg('lineage', payload(current && current.focus)); }
      else if (msg.type === 'rescan') { await scan(); postMsg('lineage', payload(p.focus)); }
      else if (msg.type === 'impact') postMsg('impact', { id: p.id, ...impact(cache.graph, p.id) });
      else if (msg.type === 'export') {
        const g = p.ids ? subgraph(cache.graph, p.ids) : cache.graph;
        if (p.format === 'mermaid') await openUntitled('```mermaid\n' + toMermaid(g) + '\n```\n', 'markdown');
        else if (p.format === 'dot') await saveText(toDot(g), 'lineage.dot', { Graphviz: ['dot', 'gv'] });
        else await saveText(JSON.stringify(g, null, 2), 'lineage.json', { JSON: ['json'] });
      }
    }
  });
  if (!reused) { current = { panel, post, focus }; panel.onDidDispose(() => { current = null; }); }
  else { current.focus = focus; if (cache) post('lineage', payload(focus)); }
}
function subgraph(g, ids) { const set = new Set(ids); return { nodes: g.nodes.filter((n) => set.has(n.id)), edges: g.edges.filter((e) => set.has(e.from) && set.has(e.to)) }; }

class Lens {
  constructor() { this.emitter = new vscode.EventEmitter(); this.onDidChangeCodeLenses = this.emitter.event; }
  provideCodeLenses(doc) {
    if (!cfg().get('codeLens', true) || doc.getText().length > 3e6) return [];
    const r = extract(doc.getText(), doc.fileName);
    if (!r.reads.length && !r.writes.length) return [];
    const top = new vscode.Range(0, 0, 0, 0);
    const lenses = [new vscode.CodeLens(top, { title: `$(git-merge) Lineage: reads ${r.reads.length} · writes ${r.writes.length}`, command: 'lineage.showFile', arguments: [doc.uri] })];
    const seen = new Set();
    r.writes.forEach((w) => { if (seen.has(w.line)) return; seen.add(w.line); lenses.push(new vscode.CodeLens(new vscode.Range(w.line, 0, w.line, 0), { title: `$(arrow-right) writes ${w.name} · show impact`, command: 'lineage.showDataset', arguments: ['d:' + w.kind + ':' + w.name] })); });
    return lenses;
  }
}

function activate(context) {
  const lens = new Lens();
  let timer = null;
  context.subscriptions.push(
    vscode.languages.registerCodeLensProvider([{ language: 'python' }, { language: 'sql' }, { pattern: '**/*.{hql,sql}' }], lens),
    vscode.workspace.onDidSaveTextDocument(() => { if (!current) return; clearTimeout(timer); timer = setTimeout(async () => { await scan(); if (current) current.post('lineage', payload(null)); }, 800); }),
    vscode.commands.registerCommand('lineage.open', () => show(context, null)),
    vscode.commands.registerCommand('lineage.showFile', (uri) => {
      const u = uri && uri.fsPath ? uri : vscode.window.activeTextEditor && vscode.window.activeTextEditor.document.uri;
      show(context, u ? 'j:' + relPath(u) : null);
    }),
    vscode.commands.registerCommand('lineage.showDataset', (id) => show(context, typeof id === 'string' ? id : null)),
    vscode.commands.registerCommand('lineage.exportMermaid', async () => { if (!cache) await scan(); await openUntitled('```mermaid\n' + toMermaid(cache.graph) + '\n```\n', 'markdown'); })
  );
  return { extract, build, scan: async () => (await scan()).graph };
}
function deactivate() {}
module.exports = { activate, deactivate };
