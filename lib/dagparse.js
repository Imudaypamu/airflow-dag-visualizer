'use strict';
/**
 * Static Airflow DAG parser (no Python needed).
 * Understands: with DAG(...) / DAG(...) / @dag, classic operators & sensors, TaskFlow (@task, @task.<kind>, .override),
 * >> / << chains with lists, chain(), cross_downstream(), set_upstream/set_downstream, TaskGroup blocks.
 */

// ------------------------------------------------------------------ lexical helpers
/** Replace comments with spaces (keeps offsets); strings are kept. */
function stripComments(src) {
  let out = ''; let i = 0;
  while (i < src.length) {
    const c = src[i];
    if (c === '#') { while (i < src.length && src[i] !== '\n') { out += ' '; i++; } continue; }
    if (c === '"' || c === "'") {
      const triple = src.substr(i, 3) === c.repeat(3);
      const q = triple ? c.repeat(3) : c; let j = i + q.length;
      while (j < src.length && src.substr(j, q.length) !== q) { if (src[j] === '\\') j++; if (!triple && src[j] === '\n') break; j++; }
      j += q.length; out += src.slice(i, j); i = j; continue;
    }
    out += c; i++;
  }
  return out;
}
/** Index of the matching close bracket for the open bracket at `open`. */
function matchClose(src, open) {
  let depth = 0;
  for (let i = open; i < src.length; i++) {
    const c = src[i];
    if (c === '"' || c === "'") { const triple = src.substr(i, 3) === c.repeat(3); const q = triple ? c.repeat(3) : c; i += q.length; while (i < src.length && src.substr(i, q.length) !== q) { if (src[i] === '\\') i++; i++; } i += q.length - 1; continue; }
    if (c === '(' || c === '[' || c === '{') depth++;
    else if (c === ')' || c === ']' || c === '}') { depth--; if (depth === 0) return i; }
  }
  return src.length - 1;
}
/** Split at top-level occurrences of a separator regex (outside brackets/strings). */
function splitTop(s, sepRe) {
  const parts = []; let depth = 0; let cur = ''; let i = 0;
  while (i < s.length) {
    const c = s[i];
    if (c === '"' || c === "'") { const j = matchString(s, i); cur += s.slice(i, j); i = j; continue; }
    if ('([{'.includes(c)) depth++; else if (')]}'.includes(c)) depth--;
    if (depth === 0) { sepRe.lastIndex = 0; const m = sepRe.exec(s.slice(i)); if (m && m.index === 0) { parts.push({ text: cur, sep: m[0] }); cur = ''; i += m[0].length; continue; } }
    cur += c; i++;
  }
  parts.push({ text: cur, sep: null });
  return parts;
}
function matchString(s, i) { const c = s[i]; const triple = s.substr(i, 3) === c.repeat(3); const q = triple ? c.repeat(3) : c; let j = i + q.length; while (j < s.length && s.substr(j, q.length) !== q) { if (s[j] === '\\') j++; j++; } return j + q.length; }
/** Logical statements: joins lines inside brackets and backslash continuations. Returns [{text, start, indent}] */
function statements(src) {
  const out = []; let depth = 0; let start = 0; let i = 0;
  while (i < src.length) {
    const c = src[i];
    if (c === '"' || c === "'") { i = matchString(src, i); continue; }
    if ('([{'.includes(c)) depth++; else if (')]}'.includes(c)) depth = Math.max(0, depth - 1);
    if (c === '\n' && depth === 0 && src[i - 1] !== '\\') { push(start, i); start = i + 1; }
    i++;
  }
  push(start, src.length);
  function push(a, b) { const t = src.slice(a, b); if (!t.trim()) return; const indent = t.match(/^[ \t]*/)[0].replace(/\t/g, '    ').length; out.push({ text: t.trim(), start: a + t.match(/^\s*/)[0].length, end: b, indent }); }
  return out;
}
/** kwarg string value from an argument list text. */
function kwarg(args, name) {
  const m = args.match(new RegExp(`\\b${name}\\s*=\\s*(?:f?r?["']([^"']*)["']|([A-Za-z_][\\w.]*(?:\\([^)]*\\))?|\\d+(?:\\.\\d+)?))`));
  return m ? (m[1] !== undefined ? m[1] : m[2]) : null;
}
function firstPosString(args) { const m = args.match(/^\s*f?r?["']([^"']+)["']/); return m ? m[1] : null; }
const lineAt = (src, off) => { let n = 0; for (let i = src.indexOf('\n'); i !== -1 && i < off; i = src.indexOf('\n', i + 1)) n++; return n; };

// ------------------------------------------------------------------ categories
function category(op) {
  if (!op) return 'other';
  if (/^taskflow/.test(op)) return op === 'taskflow.branch' ? 'branch' : op === 'taskflow.sensor' ? 'sensor' : 'python';
  if (/Sensor|Wait/.test(op)) return 'sensor';
  if (/Branch|ShortCircuit/.test(op)) return 'branch';
  if (/Empty|Dummy|Latest/.test(op)) return 'empty';
  if (/Trigger|ExternalTask|SubDag/.test(op)) return 'trigger';
  if (/Spark|Databricks|Emr|Dataproc|Livy/.test(op)) return 'spark';
  if (/Glue|S3|Lambda|Athena|Redshift|Batch|Ecs|Sagemaker|StepFunction|Sns|Sqs|Dynamo|Aws|Kinesis|Ec2|CloudFormation/.test(op)) return 'aws';
  if (/Sql|SQL|Postgres|MySql|Snowflake|BigQuery|Mssql|Oracle|Trino|Hive|Presto|Dbt/.test(op)) return 'sql';
  if (/Bash|Ssh|SSH|Docker|Kubernetes|Pod/.test(op)) return 'shell';
  if (/Python|Virtualenv|External/.test(op)) return 'python';
  return 'other';
}

// ------------------------------------------------------------------ main parser
function parse(src, fileName = '') {
  const code = stripComments(src);
  const stmts = statements(code);
  const dags = []; const tasks = []; const varMap = new Map(); const groups = []; const issues = [];
  const edges = new Set(); const deferred = [];
  const blockEnd = (st) => { const idx = stmts.indexOf(st); for (let k = idx + 1; k < stmts.length; k++) if (stmts[k].indent <= st.indent) return stmts[k].start; return code.length; };
  const groupAt = (off) => groups.filter((g) => off > g.start && off < g.end).sort((a, b) => b.start - a.start)[0] || null;
  const dagAt = (off) => dags.filter((d) => d.blockStart !== null && off > d.blockStart && off < d.blockEnd).sort((a, b) => b.blockStart - a.blockStart)[0] || null;

  // ---- DAG definitions
  for (const st of stmts) {
    let m = st.text.match(/^with\s+(?:models\.)?DAG\s*\(/);
    const assign = st.text.match(/^([A-Za-z_]\w*)\s*=\s*(?:models\.)?DAG\s*\(/);
    if (m || assign) {
      const open = code.indexOf('(', st.start + st.text.indexOf('DAG'));
      const args = code.slice(open + 1, matchClose(code, open));
      const asVar = m ? (code.slice(matchClose(code, open) + 1, st.end).match(/^\s*as\s+(\w+)/) || [])[1] : assign[1];
      dags.push(dagInfo(args, asVar || null, st, m ? st.start : null, m ? blockEnd(st) : null, 'classic'));
    }
  }
  // @dag decorated functions
  const decoRe = /@dag\s*(\(([\s\S]*?)\))?\s*\n\s*def\s+(\w+)\s*\(/g; let dm;
  while ((dm = decoRe.exec(code))) {
    const defOff = dm.index + dm[0].lastIndexOf('def');
    const st = stmts.find((s) => s.start === defOff) || stmts.find((s) => s.start >= defOff);
    const args = dm[1] ? code.slice(dm.index + dm[0].indexOf('(') + 1, matchClose(code, dm.index + dm[0].indexOf('('))) : '';
    const d = dagInfo(args, null, st, defOff, st ? blockEnd(st) : code.length, 'decorator');
    if (!d.dagId) d.dagId = dm[3];
    d.funcName = dm[3];
    dags.push(d);
  }
  function dagInfo(args, asVar, st, blockStart, blockEnd, style) {
    return {
      dagId: kwarg(args, 'dag_id') || firstPosString(args), varName: asVar, style, line: lineAt(code, st ? st.start : 0), start: st ? st.start : 0,
      blockStart, blockEnd, schedule: kwarg(args, 'schedule') || kwarg(args, 'schedule_interval') || kwarg(args, 'timetable'), usesScheduleInterval: /\bschedule_interval\s*=/.test(args),
      startDate: (args.match(/start_date\s*=\s*([^,\n]+(?:\([^)]*\))?)/) || [])[1] || null, catchup: kwarg(args, 'catchup'), tags: (args.match(/tags\s*=\s*\[([^\]]*)\]/) || [, ''])[1].split(',').map((x) => x.trim().replace(/^["']|["']$/g, '')).filter(Boolean),
      maxActiveRuns: kwarg(args, 'max_active_runs'), defaultArgs: (args.match(/default_args\s*=\s*(\w+|\{)/) || [])[1] || null, description: kwarg(args, 'description'), args, tasks: [], edges: []
    };
  }

  // ---- TaskGroups
  for (const st of stmts) {
    const m = st.text.match(/^with\s+TaskGroup\s*\(/);
    if (!m) continue;
    const open = code.indexOf('(', st.start); const close = matchClose(code, open); const args = code.slice(open + 1, close);
    const v = (code.slice(close + 1, st.end).match(/^\s*as\s+(\w+)/) || [])[1];
    groups.push({ id: kwarg(args, 'group_id') || firstPosString(args) || v || 'group', varName: v, start: st.start, end: blockEnd(st), tasks: [] });
  }
  groups.forEach((g) => { const parent = groups.filter((p) => p !== g && g.start > p.start && g.start < p.end).sort((a, b) => b.start - a.start)[0]; g.parent = parent || null; });
  const groupPath = (g) => { const p = []; for (let x = g; x; x = x.parent) p.unshift(x.id); return p.join('.'); };

  // ---- classic operators
  const opRe = /\b([A-Z]\w*(?:Operator|Sensor|Trigger|Task)|[A-Z]\w*(?:Operator|Sensor)Async)\s*\(/g; let om;
  while ((om = opRe.exec(code))) {
    const name = om[1];
    if (/^(DAG|TaskGroup|BaseOperator)$/.test(name)) continue;
    const before = code.slice(Math.max(0, om.index - 120), om.index);
    if (/class\s+\w*$/.test(before) || /def\s+\w*$/.test(before) || /import\s[\w\s,]*$/.test(before)) continue;
    const open = om.index + om[0].length - 1; const close = matchClose(code, open); const args = code.slice(open + 1, close);
    const tid = kwarg(args, 'task_id');
    if (!tid && !/task_id/.test(args)) continue;
    const v = (before.match(/([A-Za-z_]\w*)\s*=\s*$/) || [])[1] || null;
    const g = groupAt(om.index);
    const t = addTask({ taskId: tid || '(dynamic)', operator: name, varName: v, start: om.index, end: close + 1, args, group: g, dagVar: kwarg(args, 'dag') });
    if (/\.(expand|partial)\s*\(/.test(code.slice(close + 1, close + 20)) || /\.partial\s*\($/.test(before)) t.mapped = true;
    opRe.lastIndex = open + 1;
  }
  function addTask(t) {
    const g = t.group; const fullId = g ? `${groupPath(g)}.${t.taskId}` : t.taskId;
    const task = { id: fullId, taskId: t.taskId, operator: t.operator, category: category(t.operator), varName: t.varName, line: lineAt(code, t.start), start: t.start, end: t.end, group: g ? groupPath(g) : null, args: t.args || '', dag: null, dagVar: t.dagVar || null,
      retries: t.args ? kwarg(t.args, 'retries') : null, triggerRule: t.args ? kwarg(t.args, 'trigger_rule') : null, mode: t.args ? kwarg(t.args, 'mode') : null, timeout: t.args ? kwarg(t.args, 'timeout') || kwarg(t.args, 'execution_timeout') : null, pool: t.args ? kwarg(t.args, 'pool') : null, callable: t.args ? kwarg(t.args, 'python_callable') : null };
    tasks.push(task); if (g) g.tasks.push(task);
    if (t.varName) varMap.set(t.varName, [task]);
    return task;
  }

  // ---- TaskFlow decorated functions
  const tfFns = new Map();
  const tfRe = /@task(?:\.(\w+))?\s*(\(([^()]*(?:\([^()]*\)[^()]*)*)\))?\s*\n\s*(?:async\s+)?def\s+(\w+)\s*\(/g; let tm;
  while ((tm = tfRe.exec(code))) tfFns.set(tm[4], { kind: tm[1] || 'python', taskId: tm[3] ? kwarg(tm[3], 'task_id') : null, args: tm[3] || '', line: lineAt(code, tm.index), start: tm.index });
  const tgFns = new Map(); const tgRe = /@task_group\s*(\(([^)]*)\))?\s*\n\s*def\s+(\w+)\s*\(/g; let gm;
  while ((gm = tgRe.exec(code))) tgFns.set(gm[3], { groupId: gm[2] ? kwarg(gm[2], 'group_id') || firstPosString(gm[2]) : gm[3], start: gm.index });
  const callCount = new Map();
  const tfNames = [...tfFns.keys()];
  /** Parse a TaskFlow call expression at text offset; returns task list (instance). */
  function tfCall(text, base) {
    if (!tfNames.length) return null;
    const re = new RegExp(`^\\s*(${tfNames.join('|')})(?:\\.override\\s*\\(([^)]*)\\))?(?:\\.(?:partial\\([^)]*\\)\\.)?(expand(?:_kwargs)?))?\\s*\\(`);
    const m = text.match(re); if (!m) return null;
    const fn = tfFns.get(m[1]); const n = (callCount.get(m[1]) || 0) + 1; callCount.set(m[1], n);
    const overrideId = m[2] ? kwarg(m[2], 'task_id') : null;
    const baseId = overrideId || fn.taskId || m[1];
    const tid = overrideId || n === 1 ? baseId : `${baseId}__${n - 1}`;
    const open = m[0].length - 1; const close = matchClose(text, open); const inner = text.slice(open + 1, close);
    // skip calls inside the decorated function definitions themselves
    const g = groupAt(base);
    const task = addTask({ taskId: tid, operator: 'taskflow.' + fn.kind, varName: null, start: base + text.indexOf(m[1]), end: base + close + 1, args: fn.args, group: g });
    task.callable = m[1]; if (m[3]) task.mapped = true;
    // arguments: nested taskflow calls and references to task vars
    splitTop(inner, /,/g).forEach((p) => {
      const a = p.text.replace(/^\s*\w+\s*=(?!=)/, '');
      const nested = tfCall(a, base + open + 1 + inner.indexOf(p.text));
      if (nested) nested.forEach((up) => addEdge(up, task));
      else (a.match(/\b[A-Za-z_]\w*\b/g) || []).forEach((id) => { const ts = varMap.get(id); if (ts) ts.forEach((up) => addEdge(up, task)); });
    });
    return [task];
  }
  function addEdge(a, b) { if (a && b && a !== b) edges.add(`${a.id}\u0000${b.id}`); }

  // statements: taskflow invocations, assignments, dependencies
  const isDecoratedDefBody = (off) => [...tfFns.values()].some((f) => { const st = stmts.find((s) => s.start > f.start && /^(async\s+)?def\s/.test(s.text)); return st && off > st.start && off < blockEnd(st); });
  for (const st of stmts) {
    if (/^(@|def |async def |class |import |from |return\b)/.test(st.text) && !/^return\s+\w+\s*\(/.test(st.text)) continue;
    if (isDecoratedDefBody(st.start)) continue;
    // task group function invocation: my_group() -> treat tasks inside function as a group (best effort)
    let text = st.text; let base = st.start;
    const asg = text.match(/^([A-Za-z_]\w*)\s*=\s*(?![=])/);
    if (asg) {
      const rhs = text.slice(asg[0].length); const rb = base + asg[0].length;
      const tf = tfCall(rhs, rb);
      if (tf) { varMap.set(asg[1], tf); if (!/>>|<</.test(rhs)) continue; }
      const list = rhs.match(/^\[([\s\S]*)\]$/);
      if (list) { const items = splitTop(list[1], /,/g).flatMap((p) => resolve(p.text.trim(), rb)); if (items.length) varMap.set(asg[1], items); continue; }
      if (varMap.has(rhs.trim())) { varMap.set(asg[1], varMap.get(rhs.trim())); continue; }
      if (!/>>|<</.test(rhs)) continue;
      text = rhs; base = rb;
    }
    if (/>>|<</.test(text)) { chainExpr(text, base); continue; }
    let m;
    if ((m = text.match(/^(?:\w+\.)?chain\s*\(/))) { const open = text.indexOf('('); const parts = splitTop(text.slice(open + 1, matchClose(text, open)), /,/g).map((p) => resolve(p.text.trim(), base)); for (let k = 1; k < parts.length; k++) link(parts[k - 1], parts[k]); continue; }
    if ((m = text.match(/^(?:\w+\.)?cross_downstream\s*\(/))) { const open = text.indexOf('('); const parts = splitTop(text.slice(open + 1, matchClose(text, open)), /,/g).map((p) => resolve(p.text.trim().replace(/^\w+\s*=/, ''), base)); if (parts.length >= 2) parts[0].forEach((a) => parts[1].forEach((b) => addEdge(a, b))); continue; }
    if ((m = text.match(/^([A-Za-z_]\w*)\.set_(downstream|upstream)\s*\(\s*([\s\S]*)\)$/))) { const a = resolve(m[1], base); const b = resolve(m[3], base); if (m[2] === 'downstream') link(a, b); else link(b, a); continue; }
    if (tfNames.length) tfCall(text, base);
  }
  function resolve(expr, base) {
    expr = expr.trim(); if (!expr) return [];
    const lm = expr.match(/^\[([\s\S]*)\]$/) || expr.match(/^\(([\s\S]*,[\s\S]*)\)$/);
    if (lm) return splitTop(lm[1], /,/g).flatMap((p) => resolve(p.text, base));
    if (varMap.has(expr)) return varMap.get(expr);
    const g = groups.find((x) => x.varName === expr);
    if (g) return [{ group: g }];
    const tf = tfCall(expr, base); if (tf) return tf;
    const om2 = expr.match(/^([A-Z]\w*)\s*\(/);
    if (om2) { const off = code.indexOf(expr.slice(0, 60), base); const t = tasks.find((x) => x.start === off || (off >= 0 && x.start >= off && x.start < off + expr.length)); if (t) return [t]; }
    const tid = tasks.find((t) => t.varName === expr.replace(/\(\)$/, ''));
    return tid ? [tid] : [];
  }
  function roots(g) { const ids = new Set(g.tasks.map((t) => t.id)); const inc = new Set([...edges].map((e) => e.split('\u0000')).filter(([a, b]) => ids.has(a) && ids.has(b)).map(([, b]) => b)); return g.tasks.filter((t) => !inc.has(t.id)); }
  function leaves(g) { const ids = new Set(g.tasks.map((t) => t.id)); const out = new Set([...edges].map((e) => e.split('\u0000')).filter(([a, b]) => ids.has(a) && ids.has(b)).map(([a]) => a)); return g.tasks.filter((t) => !out.has(t.id)); }
  function link(a, b) { deferred.push([a, b]); }
  function chainExpr(text, base) {
    const parts = splitTop(text, />>|<</g);
    const ops = parts.map((p) => resolve(p.text, base));
    for (let k = 0; k < parts.length - 1; k++) { if (parts[k].sep === '>>') link(ops[k], ops[k + 1]); else link(ops[k + 1], ops[k]); }
  }
  // resolve group links after intra-group edges are known
  deferred.forEach(([a, b]) => {
    const A = a.flatMap((x) => (x.group && !x.id ? leaves(x.group) : [x]));
    const B = b.flatMap((x) => (x.group && !x.id ? roots(x.group) : [x]));
    A.forEach((x) => B.forEach((y) => addEdge(x, y)));
  });

  // ---- assign tasks to DAGs
  const edgeList = [...edges].map((e) => { const [from, to] = e.split('\u0000'); return { from, to }; });
  if (!dags.length && tasks.length) dags.push({ dagId: (fileName.split(/[\\/]/).pop() || 'dag').replace(/\.py$/, ''), style: 'implicit', line: 0, start: 0, blockStart: null, tasks: [], edges: [], tags: [], args: '' });
  tasks.forEach((t) => {
    let d = t.dagVar ? dags.find((x) => x.varName === t.dagVar) : null;
    if (!d) d = dagAt(t.start);
    if (!d) d = dags.find((x) => x.funcName && t.start > x.blockStart && t.start < x.blockEnd);
    if (!d) d = dags[dags.length === 1 ? 0 : 0];
    t.dag = d.dagId; d.tasks.push(t);
  });
  const byId = new Map(tasks.map((t) => [t.id, t]));
  edgeList.forEach((e) => { const d = dags.find((x) => x.dagId === byId.get(e.from).dag); if (d) d.edges.push(e); });
  dags.forEach((d) => Object.assign(d, analyzeDag(d, code)));
  return { dags, file: fileName };
}

// ------------------------------------------------------------------ graph analysis + lint
function analyzeDag(d, code) {
  const ids = d.tasks.map((t) => t.id); const out = new Map(ids.map((i) => [i, []])); const inc = new Map(ids.map((i) => [i, []]));
  d.edges.forEach((e) => { if (out.has(e.from) && inc.has(e.to)) { out.get(e.from).push(e.to); inc.get(e.to).push(e.from); } });
  // cycle detection + topo levels
  const indeg = new Map(ids.map((i) => [i, inc.get(i).length])); const q = ids.filter((i) => !indeg.get(i)); const level = new Map(q.map((i) => [i, 0])); const order = [];
  while (q.length) { const n = q.shift(); order.push(n); out.get(n).forEach((m) => { level.set(m, Math.max(level.get(m) || 0, level.get(n) + 1)); indeg.set(m, indeg.get(m) - 1); if (!indeg.get(m)) q.push(m); }); }
  const cyclic = ids.filter((i) => !order.includes(i));
  const depth = order.length ? Math.max(...order.map((i) => level.get(i))) + 1 : 0;
  const widths = {}; order.forEach((i) => { const l = level.get(i); widths[l] = (widths[l] || 0) + 1; });
  // longest path (critical path by task count)
  const dist = new Map(); const prev = new Map();
  order.forEach((n) => { if (!dist.has(n)) dist.set(n, 1); out.get(n).forEach((m) => { if ((dist.get(n) + 1) > (dist.get(m) || 0)) { dist.set(m, dist.get(n) + 1); prev.set(m, n); } }); });
  let end = null; dist.forEach((v, k) => { if (!end || v > dist.get(end)) end = k; });
  const critical = []; for (let n = end; n; n = prev.get(n)) critical.unshift(n);
  const findings = lint(d, code, { out, inc, cyclic });
  const W = { critical: 25, serious: 12, warning: 5, info: 1 };
  return { stats: { tasks: ids.length, edges: d.edges.length, depth, width: Math.max(0, ...Object.values(widths)), roots: ids.filter((i) => !inc.get(i).length).length, leaves: ids.filter((i) => !out.get(i).length).length, groups: new Set(d.tasks.map((t) => t.group).filter(Boolean)).size, mapped: d.tasks.filter((t) => t.mapped).length },
    levels: Object.fromEntries(level), critical, cyclic, findings, score: Math.max(0, 100 - findings.reduce((a, f) => a + (W[f.severity] || 0), 0)) };
}

function lint(d, code, g) {
  const F = []; const add = (severity, code2, title, detail, fix, line, task) => F.push({ severity, code: code2, title, detail, fix, line, task: task || null });
  const seen = new Map();
  d.tasks.forEach((t) => {
    if (seen.has(t.id)) add('critical', 'AF001', `Duplicate task_id "${t.id}"`, 'Airflow refuses to load DAGs with duplicate task ids.', 'Give every task a unique task_id.', t.line, t.id); seen.set(t.id, t);
    if (t.taskId !== '(dynamic)' && !/^[\w.-]+$/.test(t.taskId)) add('critical', 'AF002', `Invalid task_id "${t.taskId}"`, 'task_id may only contain letters, digits, dashes, dots and underscores.', 'Rename the task.', t.line, t.id);
    if (t.category === 'sensor' && t.operator !== 'taskflow.sensor') {
      if (t.mode !== 'reschedule' && !/Async|deferrable\s*=\s*True/.test(t.operator + t.args)) add('warning', 'AF010', `Sensor ${t.id} occupies a worker slot`, 'Sensors in the default "poke" mode hold a worker slot for their whole wait.', 'Use mode="reschedule" or deferrable=True.', t.line, t.id);
      if (!t.timeout) add('warning', 'AF011', `Sensor ${t.id} has no timeout`, 'The default sensor timeout is 7 days.', 'Set timeout= (seconds) and soft_fail where appropriate.', t.line, t.id);
    }
    if (/SubDagOperator/.test(t.operator)) add('warning', 'AF012', 'SubDagOperator is deprecated', 'SubDAGs are removed in Airflow 3 and deadlock-prone.', 'Use TaskGroups.', t.line, t.id);
    if (/DummyOperator/.test(t.operator)) add('info', 'AF013', 'DummyOperator is deprecated', 'Renamed to EmptyOperator in Airflow 2.4.', 'Use airflow.operators.empty.EmptyOperator.', t.line, t.id);
    if (/provide_context\s*=/.test(t.args)) add('warning', 'AF014', 'provide_context is obsolete', 'Context is always passed in Airflow 2.', 'Remove provide_context=True.', t.line, t.id);
    if (t.callable && /^lambda/.test(t.callable)) add('info', 'AF015', `Lambda callable in ${t.id}`, 'Lambdas make tasks hard to test and log.', 'Use a named function or @task.', t.line, t.id);
    if (/password\s*=\s*["'][^"']+["']|aws_secret_access_key|AKIA[0-9A-Z]{16}/.test(t.args)) add('critical', 'AF016', `Hard-coded secret in ${t.id}`, 'Credentials are visible in the DAG source and the UI.', 'Use Airflow Connections or a secrets backend.', t.line, t.id);
    if (!g.inc.get(t.id).length && !g.out.get(t.id).length && d.tasks.length > 1) add('warning', 'AF020', `Task ${t.id} has no dependencies`, 'Isolated tasks run in parallel with everything, which is often unintended.', 'Wire it into the DAG with >> / <<.', t.line, t.id);
  });
  if (g.cyclic.length) add('critical', 'AF003', 'Cycle detected', `Tasks ${g.cyclic.join(', ')} form a cycle; the DAG will fail to import.`, 'Remove the back edge.', d.line);
  const block = d.args || '';
  if (d.usesScheduleInterval) add('warning', 'AF030', 'schedule_interval is deprecated', 'Deprecated in Airflow 2.4 and removed in Airflow 3.', 'Use schedule=.', d.line);
  if (d.startDate && /(datetime\.now|datetime\.utcnow|pendulum\.now|days_ago)\s*\(/.test(d.startDate)) add('serious', 'AF031', 'Dynamic start_date', 'A start_date computed at parse time moves every parse; runs may never be scheduled.', 'Use a fixed date, e.g. pendulum.datetime(2024, 1, 1, tz="UTC").', d.line);
  if (d.style !== 'implicit' && d.catchup === null && !/catchup/.test(block)) add('info', 'AF032', 'catchup not set', 'catchup defaults to True (configurable), which can trigger many backfill runs on deploy.', 'Set catchup=False unless you want backfills.', d.line);
  if (d.style !== 'implicit' && !d.tags.length) add('info', 'AF033', 'No tags', 'Tags make DAGs searchable in the UI.', 'Add tags=["team", "domain"].', d.line);
  if (d.style !== 'implicit' && !d.defaultArgs && !d.tasks.some((t) => t.retries)) add('info', 'AF034', 'No retries configured', 'Neither default_args nor tasks set retries; transient failures fail the run.', 'Add default_args={"retries": 2, "retry_delay": timedelta(minutes=5)}.', d.line);
  if (/^\s*(?:\w+\s*=\s*)?Variable\.get\s*\(/m.test(code.split('\n').filter((l) => !/^\s/.test(l)).join('\n'))) add('serious', 'AF040', 'Variable.get at module level', 'Runs a metadata-DB query on every DAG parse (every 30 s per scheduler).', 'Use Jinja templates ({{ var.value.x }}) or read the variable inside the task.', d.line);
  if (/^(?:import\s+(pandas|numpy|tensorflow|torch|sklearn)|from\s+(pandas|numpy|tensorflow|torch|sklearn)\b)/m.test(code)) add('info', 'AF041', 'Heavy top-level import', 'Heavy libraries imported at module level slow down DAG parsing.', 'Import inside the task callable.', d.line);
  if (d.tasks.length > 200) add('warning', 'AF050', `Large DAG (${d.tasks.length} tasks)`, 'Very large DAGs slow the scheduler and UI.', 'Split into multiple DAGs with Datasets or TriggerDagRunOperator.', d.line);
  return F;
}

module.exports = { parse, category, stripComments, statements, splitTop };
