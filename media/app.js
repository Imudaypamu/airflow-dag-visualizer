/* Airflow DAG Visualizer dashboard */
(function () {
  const { h, clear, fmt, post, on, badge, hero, btn, kpis, card, empty, table, segmented } = UI;
  const app = document.getElementById('app');
  const INIT = window.__INITIAL__ || {};
  const CAT = {
    sensor: { label: 'Sensor', color: 'var(--s4)' }, python: { label: 'Python / TaskFlow', color: 'var(--s1)' }, aws: { label: 'AWS', color: 'var(--s2)' },
    spark: { label: 'Spark / EMR', color: 'var(--s8)' }, sql: { label: 'SQL', color: 'var(--s3)' }, shell: { label: 'Bash / Container', color: 'var(--s6)' },
    branch: { label: 'Branch', color: 'var(--s5)' }, trigger: { label: 'Trigger / SubDAG', color: 'var(--s7)' }, empty: { label: 'Empty', color: 'var(--ink-3)' }, other: { label: 'Other', color: 'var(--ink-2)' }
  };
  let data = null; let dIdx = 0; let ws = null; let tabsApi = null; let dagEl = null; let detail = null; let scanning = false;

  on('dag', (p) => {
    const keepTab = p.live && tabsApi ? tabsApi.active : null;
    const prevId = data && data.dags[dIdx] ? data.dags[dIdx].dagId : null;
    data = p; dIdx = Math.max(0, p.dags.findIndex((d) => d.dagId === (p.focus || (p.live ? prevId : null))));
    render(keepTab);
  });
  on('workspace', (w) => { ws = w; scanning = false; if (tabsApi && tabsApi.active === 'workspace') tabsApi.select('workspace'); else if (!data) render(); });
  on('showTab', (t) => { if (tabsApi) tabsApi.select(t.tab); });

  const dag = () => data.dags[dIdx];
  const st = (s) => s >= 90 ? 'good' : s >= 70 ? 'warning' : s >= 50 ? 'serious' : 'critical';
  const openLine = (line) => data.file && post('openFile', { file: data.file, line });

  function render(keepTab) {
    clear(app);
    const d = data && data.dags.length ? dag() : null;
    app.appendChild(hero({ icon: '🌬', title: 'Airflow DAG Visualizer', subtitle: d ? `${data.name} · ${d.dagId}` : 'Static analysis of Airflow DAG files: graph, critical path and best-practice checks',
      meta: d ? [d.schedule ? 'schedule ' + d.schedule : 'no schedule', ...(d.tags || []).slice(0, 4).map((t) => '#' + t)] : [],
      actions: [btn('⟳ All DAGs in workspace', () => { scanning = true; ws = null; post('scan'); if (d) tabsApi.select('workspace'); else render(); }, { kind: 'primary' })] }));
    if (!d) { tabsApi = null; return renderNoDag(); }
    if (data.dags.length > 1) app.appendChild(h('div', { class: 'row mt-16' }, h('span', { class: 'muted' }, 'DAG'), segmented(data.dags.map((x, i) => ({ label: x.dagId, value: i })), dIdx, (v) => { dIdx = v; render(); })));
    const s = d.stats; const crit = d.findings.filter((f) => f.severity === 'critical').length;
    app.appendChild(kpis([
      { label: 'DAG health', value: d.score + '/100', status: st(d.score), foot: `${d.findings.length} findings · ${crit} critical` },
      { label: 'Tasks', value: fmt.num(s.tasks), foot: `${s.groups} task groups${s.mapped ? ' · ' + s.mapped + ' mapped' : ''}` },
      { label: 'Dependencies', value: fmt.num(s.edges), foot: `${s.roots} roots · ${s.leaves} leaves` },
      { label: 'Depth', value: fmt.num(s.depth), foot: 'longest chain of tasks' },
      { label: 'Max parallelism', value: fmt.num(s.width), foot: 'widest level of the graph' }
    ]));
    const host = h('div'); app.appendChild(host);
    tabsApi = UI.tabs(host, [
      { id: 'graph', label: 'Graph', render: renderGraph },
      { id: 'tasks', label: 'Tasks', count: d.tasks.length, render: renderTasks },
      { id: 'checks', label: 'Checks', count: d.findings.length, render: renderChecks },
      { id: 'workspace', label: 'Workspace', count: ws ? ws.dags.length : undefined, render: renderWorkspace }
    ], { key: 'main', active: keepTab || INIT.tab || undefined });
    INIT.tab = null;
  }

  function renderNoDag() {
    if (ws || scanning || INIT.tab === 'workspace') { const b = h('div'); app.appendChild(b); renderWorkspace(b); return; }
    app.appendChild(h('div', { class: 'grid' }, card(null, empty('🌬', 'Open a DAG file', 'Run "Airflow: Visualize DAG" in a Python DAG file, click the CodeLens above a DAG definition, or load a sample.',
      h('div', { class: 'row', style: { justifyContent: 'center' } }, btn('Sample: lakehouse pipeline', () => post('loadSample', { name: 'sales_lakehouse_dag.py' }), { kind: 'primary' }), btn('Sample: TaskFlow', () => post('loadSample', { name: 'clickstream_taskflow_dag.py' })))), { span: 12 })));
  }

  function renderGraph(el) {
    const d = dag(); const crit = new Set(d.critical);
    const worst = (id) => { const f = d.findings.filter((x) => x.task === id); return f.find((x) => x.severity === 'critical') ? 'critical' : f.find((x) => x.severity === 'serious') ? 'serious' : f.find((x) => x.severity === 'warning') ? 'warning' : null; };
    const grid = h('div', { class: 'grid' }); el.appendChild(grid);
    if (!d.tasks.length) { grid.appendChild(card(null, empty('∅', 'No tasks found', 'This DAG has no recognisable operators or @task functions.'), { span: 12 })); return; }
    const graph = {
      nodes: d.tasks.map((t) => ({ id: t.id, label: t.group ? t.taskId : t.id, sub: (t.group ? `▣ ${t.group} · ` : '') + t.operator.replace('taskflow.', '@task.').replace('@task.python', '@task') + (t.mapped ? ' · mapped' : ''), color: (CAT[t.category] || CAT.other).color, flag: worst(t.id),
        rows: [{ k: 'Operator', v: t.operator }, { k: 'Category', v: CAT[t.category].label }, { k: 'Line', v: t.line + 1 }].concat(crit.has(t.id) ? [{ k: 'Critical path', v: 'yes' }] : []) })),
      edges: d.edges.map((e) => ({ from: e.from, to: e.to }))
    };
    dagEl = Charts.dag(graph, { direction: 'LR', height: 560, nodeWidth: 200, onNodeClick: (n) => showTask(n.id), ariaLabel: 'Airflow DAG graph' });
    const counts = {}; d.tasks.forEach((t) => { counts[t.category] = (counts[t.category] || 0) + 1; });
    const legend = Charts.legend(Object.entries(CAT).filter(([k]) => counts[k]).map(([k, v]) => ({ label: `${v.label} (${counts[k]})`, color: v.color })));
    grid.appendChild(card('Task graph', [legend, dagEl], { span: 9, hint: 'left → right · click a task · scroll to zoom', tools: [btn('Highlight critical path', () => { if (d.critical.length) { dagEl.api.focus(d.critical[d.critical.length - 1]); showTask(d.critical[d.critical.length - 1]); } }, { sm: true })] }));
    const side = h('div', { class: 'span-3 stack', style: { gap: '16px' } }); grid.appendChild(side);
    detail = h('div'); side.appendChild(card('Task details', detail)); showTask(null);
    side.appendChild(card('Critical path', h('ol', { style: { margin: 0, paddingLeft: '18px', fontSize: '12.5px' } }, d.critical.map((id) => h('li', { class: 'mono', style: { cursor: 'pointer', padding: '2px 0' }, onclick: () => { dagEl.api.focus(id); showTask(id); } }, id))), { hint: `${d.critical.length} tasks` }));
    grid.appendChild(card('Operator mix', Charts.hbars(Object.entries(counts).sort((a, b) => b[1] - a[1]).map(([k, v]) => ({ label: CAT[k].label, value: v, color: CAT[k].color })), { fmt: fmt.num, valueLabel: 'Tasks' }), { span: 4 }));
    const lv = {}; Object.values(d.levels).forEach((l) => { lv[l] = (lv[l] || 0) + 1; });
    grid.appendChild(card('Parallelism by level', Charts.columns({ categories: Object.keys(lv).map((k) => 'L' + (+k + 1)), series: [{ name: 'Tasks', values: Object.values(lv), color: 'var(--s1)' }] }, { height: 200 }), { span: 8, hint: 'tasks that can run concurrently at each depth' }));
  }

  function showTask(id) {
    if (!detail) return; clear(detail);
    const d = dag(); const t = d.tasks.find((x) => x.id === id);
    if (!t) { detail.appendChild(h('div', { class: 'muted' }, 'Click a task in the graph.')); return; }
    const up = d.edges.filter((e) => e.to === id).map((e) => e.from); const down = d.edges.filter((e) => e.from === id).map((e) => e.to);
    detail.appendChild(h('div', { class: 'row' }, h('span', { class: 'swatch-dot', style: { background: CAT[t.category].color } }), h('b', { class: 'mono' }, t.id)));
    const kv = h('div', { class: 'kv mt-12' });
    [['Operator', t.operator], ['Group', t.group], ['Retries', t.retries], ['Trigger rule', t.triggerRule], ['Mode', t.mode], ['Timeout', t.timeout], ['Pool', t.pool], ['Callable', t.callable], ['Upstream', up.join(', ') || 'none'], ['Downstream', down.join(', ') || 'none']]
      .filter((r) => r[1]).forEach(([k, v]) => { kv.appendChild(h('div', { class: 'k' }, k)); kv.appendChild(h('div', { class: 'v mono' }, String(v))); });
    detail.appendChild(kv);
    const f = d.findings.filter((x) => x.task === id); if (f.length) detail.appendChild(h('div', { class: 'mt-12' }, UI.findingsList(f)));
    detail.appendChild(h('div', { class: 'mt-12' }, btn('Go to source', () => openLine(t.line), { sm: true })));
  }

  function renderTasks(el) {
    const d = dag(); const crit = new Set(d.critical);
    el.appendChild(h('div', { class: 'grid' }, card(null, table(d.tasks.map((t) => ({ ...t, up: d.edges.filter((e) => e.to === t.id).length, down: d.edges.filter((e) => e.from === t.id).length, level: d.levels[t.id] !== undefined ? d.levels[t.id] + 1 : null })), [
      { key: 'id', label: 'Task', render: (r) => h('span', { class: 'mono', style: { fontWeight: 600 } }, r.id, crit.has(r.id) ? h('span', { class: 'pill', style: { marginLeft: '6px' } }, 'critical path') : null) },
      { key: 'operator', label: 'Operator', render: (r) => h('span', { class: 'row', style: { gap: '6px' } }, h('span', { class: 'swatch-dot', style: { background: CAT[r.category].color } }), r.operator) },
      { key: 'group', label: 'Group', fmt: (v) => v || '—' },
      { key: 'level', label: 'Level', num: true }, { key: 'up', label: 'Upstream', num: true }, { key: 'down', label: 'Downstream', num: true },
      { key: 'retries', label: 'Retries', fmt: (v) => v || '—' }, { key: 'line', label: 'Line', num: true, fmt: (v) => v + 1 }
    ], { onRowClick: (r) => openLine(r.line), sort: { key: 'level', dir: 'asc' }, placeholder: 'Filter tasks…' }), { span: 12, flush: true })));
  }

  function renderChecks(el) {
    const d = dag();
    const grid = h('div', { class: 'grid' }); el.appendChild(grid);
    grid.appendChild(card('DAG health', Charts.gauge(d.score, { caption: 'Based on Airflow best practices: scheduling, sensors, retries, parse-time work and graph shape.' }), { span: 4 }));
    grid.appendChild(card(`Findings (${d.findings.length})`, UI.findingsList(d.findings.map((f) => ({ ...f, location: `line ${f.line + 1}${f.task ? ' · ' + f.task : ''}` })), { onClick: (f) => openLine(f.line), emptyTitle: 'No issues', emptyText: 'This DAG follows the checked best practices.' }), { span: 8 }));
  }

  function renderWorkspace(el) {
    if (!ws) { if (!scanning) { scanning = true; post('scan'); } el.appendChild(h('div', { class: 'boot' }, h('span', { class: 'spinner' }), h('div', { class: 'mt-8' }, 'Scanning Python files for DAGs…'))); return; }
    if (!ws.dags.length) { el.appendChild(empty('🌬', 'No DAGs found', `Scanned ${ws.files} Python files.`)); return; }
    const D = ws.dags;
    el.appendChild(kpis([
      { label: 'DAGs', value: fmt.num(D.length), foot: `in ${new Set(D.map((d) => d.rel)).size} files` },
      { label: 'Tasks', value: fmt.num(D.reduce((a, d) => a + d.stats.tasks, 0)) },
      { label: 'Average health', value: Math.round(D.reduce((a, d) => a + d.score, 0) / D.length) + '/100', status: st(D.reduce((a, d) => a + d.score, 0) / D.length) },
      { label: 'With critical issues', value: fmt.num(D.filter((d) => d.critical).length), status: D.some((d) => d.critical) ? 'critical' : 'good' }
    ]));
    el.appendChild(h('div', { class: 'grid' }, card('All DAGs', table(D, [
      { key: 'dagId', label: 'DAG', render: (r) => h('div', null, h('div', { style: { fontWeight: 600 } }, r.dagId), h('div', { class: 'subtle mono' }, `${r.rel}:${(r.line || 0) + 1}`)) },
      { key: 'schedule', label: 'Schedule', render: (r) => r.schedule ? h('code', null, r.schedule) : h('span', { class: 'subtle' }, '—') },
      { key: 'tasks', label: 'Tasks', num: true, sortValue: (r) => r.stats.tasks, render: (r) => fmt.num(r.stats.tasks) },
      { key: 'depth', label: 'Depth', num: true, sortValue: (r) => r.stats.depth || 0, render: (r) => String(r.stats.depth || 0) },
      { key: 'tags', label: 'Tags', sortable: false, render: (r) => h('span', null, (r.tags || []).map((t) => h('span', { class: 'pill', style: { marginRight: '4px' } }, t))) },
      { key: 'score', label: 'Health', num: true, render: (r) => r.error ? badge('critical', 'parse error') : badge(st(r.score), r.score + '/100') }
    ], { onRowClick: (r) => post('openDag', { file: r.file, dagId: r.dagId }), placeholder: 'Filter DAGs…' }), { span: 12, flush: true })));
  }

  render();
  post('ready');
})();
