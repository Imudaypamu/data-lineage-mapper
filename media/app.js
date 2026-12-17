/* Data Lineage Mapper dashboard */
(function () {
  const { h, clear, fmt, post, on, badge, hero, btn, kpis, card, empty, table, segmented } = UI;
  const app = document.getElementById('app');
  const KIND = { table: { label: 'Table / view', color: 'var(--s1)' }, s3: { label: 'S3 path', color: 'var(--s2)' }, dbt: { label: 'dbt model', color: 'var(--s3)' }, path: { label: 'File path', color: 'var(--s4)' }, job: { label: 'Job / script', color: 'var(--s7)' } };
  let data = null; let sel = null; let imp = null; let dagEl = null; let side = null; let scope = UI.getState('scope', 'all'); let tabsApi = null;

  on('lineage', (d) => { data = d; sel = d.focus || sel; imp = null; render(); if (sel) post('impact', { id: sel }); });
  on('impact', (r) => { imp = r; if (scope !== 'all' && tabsApi && tabsApi.active === 'graph') { tabsApi.select('graph'); return; } renderSide(); if (dagEl && dagEl.api && dagEl.api.select) { try { dagEl.api.select(sel); } catch (_) { /* node not in view */ } } });

  const node = (id) => data.graph.nodes.find((n) => n.id === id);
  const label = (n) => n.type === 'job' ? n.name : n.name.length > 42 ? '…' + n.name.slice(-41) : n.name;

  function render() {
    clear(app);
    if (!data) { app.appendChild(h('div', { class: 'boot' }, h('span', { class: 'spinner' }), h('div', { class: 'mt-8' }, 'Scanning workspace…'))); return; }
    const g = data.graph; const ds = g.nodes.filter((n) => n.type === 'dataset'); const jobs = g.nodes.filter((n) => n.type === 'job');
    app.appendChild(hero({ icon: '🧬', title: 'Data Lineage Mapper', subtitle: `${data.files.length} files with lineage out of ${data.scanned} scanned · ${new Date(data.at).toLocaleTimeString()}`,
      meta: ['SQL', 'PySpark', 'AWS Glue', 'dbt', 'Redshift COPY/UNLOAD'],
      actions: [btn('⟳ Rescan', () => post('rescan', { focus: sel })), btn('Mermaid', () => post('export', { format: 'mermaid', ids: scopeIds() })), btn('DOT', () => post('export', { format: 'dot', ids: scopeIds() })), btn('JSON', () => post('export', { format: 'json' }), { kind: 'primary' })] }));
    if (!g.nodes.length) { app.appendChild(h('div', { class: 'grid' }, card(null, empty('🧬', 'No lineage found', 'Open a folder containing SQL, PySpark, AWS Glue or dbt files. Reads and writes are detected from spark.table/read/write, spark.sql, Glue from_catalog/from_options/getSink, INSERT/CREATE/MERGE/COPY/UNLOAD and dbt ref()/source().'), { span: 12 }))); return; }
    app.appendChild(kpis([
      { label: 'Datasets', value: fmt.num(ds.length), foot: Object.entries(ds.reduce((a, n) => { a[n.kind] = (a[n.kind] || 0) + 1; return a; }, {})).map(([k, v]) => `${v} ${KIND[k].label.toLowerCase()}`).join(' · ') },
      { label: 'Jobs', value: fmt.num(jobs.length), foot: Object.entries(jobs.reduce((a, n) => { a[n.lang] = (a[n.lang] || 0) + 1; return a; }, {})).map(([k, v]) => `${v} .${k}`).join(' · ') },
      { label: 'Lineage edges', value: fmt.num(g.edges.length), foot: 'reads + writes' },
      { label: 'Sources', value: fmt.num(ds.filter((n) => n.role === 'source').length), foot: 'read, never written here' },
      { label: 'Sinks', value: fmt.num(ds.filter((n) => n.role === 'sink').length), foot: 'written, never read here' },
      { label: 'Multi-writer datasets', value: fmt.num(ds.filter((n) => new Set(n.producers).size > 1).length), status: ds.some((n) => new Set(n.producers).size > 1) ? 'warning' : 'good', foot: 'possible write conflicts' }
    ]));
    const host = h('div'); app.appendChild(host);
    tabsApi = UI.tabs(host, [
      { id: 'graph', label: 'Lineage graph', render: renderGraph },
      { id: 'datasets', label: 'Datasets', count: ds.length, render: renderDatasets },
      { id: 'jobs', label: 'Jobs', count: jobs.length, render: renderJobs }
    ], { key: 'main' });
  }

  function scopeIds() {
    if (scope === 'all' || !sel || !imp) return null;
    return [sel].concat(scope !== 'down' ? imp.upstream.map((x) => x.id) : []).concat(scope !== 'up' ? imp.downstream.map((x) => x.id) : []);
  }

  function renderGraph(el) {
    const g = data.graph; const ids = scopeIds(); const set = ids ? new Set(ids) : null;
    const nodes = g.nodes.filter((n) => !set || set.has(n.id)); const edges = g.edges.filter((e) => !set || (set.has(e.from) && set.has(e.to)));
    const grid = h('div', { class: 'grid' }); el.appendChild(grid);
    const graph = { nodes: nodes.map((n) => ({ id: n.id, label: (n.type === 'job' ? '⚙ ' : '') + label(n), sub: n.type === 'job' ? `${n.rel} · ${n.reads} in / ${n.writes} out` : `${KIND[n.kind].label} · ${n.role}`, color: n.type === 'job' ? KIND.job.color : KIND[n.kind].color, flag: n.type === 'dataset' && new Set(n.producers).size > 1 ? 'warning' : null, title: n.name })), edges: edges.map((e) => ({ from: e.from, to: e.to, label: e.via })) };
    dagEl = Charts.dag(graph, { direction: 'LR', height: 600, nodeWidth: 230, onNodeClick: (n) => { sel = n.id; post('impact', { id: n.id }); }, ariaLabel: 'Data lineage graph' });
    const tools = [h('span', { class: 'muted', style: { fontSize: '12px' } }, 'Show'), segmented([{ label: 'Everything', value: 'all' }, { label: 'Upstream', value: 'up' }, { label: 'Downstream', value: 'down' }, { label: 'Both', value: 'both' }], scope, (v) => { scope = v; UI.setState('scope', v); if (v !== 'all' && !sel) UI.toast('Select a node first'); tabsApi.select('graph'); })];
    grid.appendChild(card('Lineage graph', [Charts.legend(Object.entries(KIND).map(([, v]) => ({ label: v.label, color: v.color }))), dagEl], { span: 8, hint: 'sources → jobs → targets · click a node for impact analysis', tools }));
    side = h('div', { class: 'span-4 stack', style: { gap: '16px' } }); grid.appendChild(side);
    renderSide();
    if (sel) requestAnimationFrame(() => { try { dagEl.api.focus(sel); } catch (_) { /* node filtered out */ } });
  }

  function renderSide() {
    if (!side) return; clear(side);
    const n = sel && node(sel);
    if (!n) { side.appendChild(card('Impact analysis', h('div', { class: 'muted' }, 'Click a dataset or job to see everything upstream (what it depends on) and downstream (what breaks if it changes).'))); topLists(); return; }
    const head = h('div', { class: 'stack', style: { gap: '6px' } }, h('div', { class: 'row' }, h('span', { class: 'swatch-dot', style: { background: n.type === 'job' ? KIND.job.color : KIND[n.kind].color } }), h('b', { class: 'mono', style: { wordBreak: 'break-all' } }, n.name)),
      h('div', { class: 'row wrap', style: { gap: '6px' } }, h('span', { class: 'pill' }, n.type === 'job' ? 'Job' : KIND[n.kind].label), n.role ? h('span', { class: 'pill' }, n.role) : null, n.file ? btn('Open file', () => post('openFile', { file: n.file }), { sm: true }) : null));
    side.appendChild(card('Selected', head));
    if (!imp || imp.id !== sel) { side.appendChild(card('Impact', h('div', { class: 'boot' }, h('span', { class: 'spinner' })))); return; }
    const list = (items) => items.length ? h('div', { class: 'list' }, items.sort((a, b) => a.depth - b.depth).map((x) => { const m = node(x.id); return h('div', { class: 'list-item clickable', onclick: () => { sel = x.id; post('impact', { id: x.id }); if (dagEl) try { dagEl.api.focus(x.id); } catch (_) { /* hidden */ } } },
      h('span', { class: 'swatch-dot', style: { background: m.type === 'job' ? KIND.job.color : KIND[m.kind].color } }), h('span', { class: 'mono ellipsis', style: { flex: 1 } }, m.name), h('span', { class: 'subtle' }, 'hop ' + x.depth)); })) : h('div', { class: 'muted' }, 'None');
    const dsDown = imp.downstream.filter((x) => x.id.startsWith('d:')); const jobsDown = imp.downstream.filter((x) => x.id.startsWith('j:'));
    side.appendChild(card(`Downstream impact (${dsDown.length} datasets · ${jobsDown.length} jobs)`, list(imp.downstream.slice())));
    side.appendChild(card(`Upstream dependencies (${imp.upstream.length})`, list(imp.upstream.slice())));
  }
  function topLists() {
    const ds = data.graph.nodes.filter((n) => n.type === 'dataset');
    side.appendChild(card('Most-consumed datasets', Charts.hbars(ds.map((n) => ({ label: label(n), value: new Set(n.consumers).size, color: KIND[n.kind].color, title: n.name, onClick: () => { sel = n.id; post('impact', { id: n.id }); } })).filter((x) => x.value).sort((a, b) => b.value - a.value).slice(0, 8), { fmt: fmt.num, valueLabel: 'Consumers' })));
  }

  function renderDatasets(el) {
    const ds = data.graph.nodes.filter((n) => n.type === 'dataset');
    const jobName = (id) => (node(id) || {}).name || id;
    el.appendChild(h('div', { class: 'grid' }, card(null, table(ds.map((n) => ({ ...n, nProd: new Set(n.producers).size, nCons: new Set(n.consumers).size })), [
      { key: 'name', label: 'Dataset', render: (r) => h('span', { class: 'row', style: { gap: '6px' } }, h('span', { class: 'swatch-dot', style: { background: KIND[r.kind].color } }), h('span', { class: 'mono' }, r.name)) },
      { key: 'kind', label: 'Type', fmt: (v) => KIND[v].label },
      { key: 'role', label: 'Role', render: (r) => badge(r.role === 'source' ? 'info' : r.role === 'sink' ? 'good' : 'info', r.role) },
      { key: 'nProd', label: 'Writers', num: true, render: (r) => r.nProd > 1 ? badge('warning', String(r.nProd)) : String(r.nProd) },
      { key: 'nCons', label: 'Readers', num: true },
      { key: 'producers', label: 'Written by', sortable: false, render: (r) => h('span', { class: 'muted' }, [...new Set(r.producers)].map(jobName).join(', ') || '—') },
      { key: 'consumers', label: 'Read by', sortable: false, render: (r) => h('span', { class: 'muted' }, [...new Set(r.consumers)].map(jobName).join(', ') || '—') }
    ], { onRowClick: (r) => { sel = r.id; tabsApi.select('graph'); post('impact', { id: r.id }); }, sort: { key: 'nCons', dir: 'desc' }, placeholder: 'Filter datasets…' }), { span: 12, flush: true })));
  }

  function renderJobs(el) {
    el.appendChild(h('div', { class: 'grid' }, card(null, table(data.files, [
      { key: 'rel', label: 'File', render: (r) => h('span', { class: 'mono' }, r.rel) },
      { key: 'reads', label: 'Reads', sortValue: (r) => r.reads.length, render: (r) => h('div', { class: 'mono', style: { fontSize: '11.5px' } }, r.reads.map((d) => h('div', { title: d.via }, d.name))) },
      { key: 'writes', label: 'Writes', sortValue: (r) => r.writes.length, render: (r) => h('div', { class: 'mono', style: { fontSize: '11.5px' } }, r.writes.map((d) => h('div', { title: d.via }, d.name))) },
      { key: 'how', label: 'Detected via', sortable: false, render: (r) => h('span', { class: 'subtle' }, [...new Set(r.reads.concat(r.writes).map((d) => d.via))].join(', ')) }
    ], { onRowClick: (r) => post('openFile', { file: r.file, line: (r.writes[0] || r.reads[0] || { line: 0 }).line }), placeholder: 'Filter jobs…' }), { span: 12, flush: true })));
  }

  render();
  post('ready');
})();
