'use strict';
const vscode = require('vscode');
const path = require('path');
const { parse } = require('./lib/dagparse');
const { createPanel, findFiles, readText, relPath } = require('./lib/panel');

const VIEW = 'airflowDag.dashboard';
const SEV = { critical: vscode.DiagnosticSeverity.Error, serious: vscode.DiagnosticSeverity.Warning, warning: vscode.DiagnosticSeverity.Warning, info: vscode.DiagnosticSeverity.Information };
let current = null;

function cfg() { return vscode.workspace.getConfiguration('airflowDag'); }
const isDagFile = (doc) => doc.languageId === 'python' && /\b(DAG\s*\(|@dag\b)/.test(doc.getText());

function payloadFor(text, file) {
  const r = parse(text, file || '');
  r.dags.forEach((d) => { delete d.args; d.tasks.forEach((t) => { t.args = t.args.length > 600 ? t.args.slice(0, 600) + '…' : t.args; }); });
  return { file, name: file ? path.basename(file) : 'Untitled', dags: r.dags };
}

function refresh(doc, coll) {
  if (!cfg().get('diagnostics', true) || !isDagFile(doc)) { coll.delete(doc.uri); return; }
  const r = parse(doc.getText(), doc.fileName); const diags = [];
  const minRank = { critical: 0, serious: 1, warning: 2, info: 3 }[cfg().get('minSeverity', 'warning')];
  r.dags.forEach((d) => d.findings.forEach((f) => {
    if ({ critical: 0, serious: 1, warning: 2, info: 3 }[f.severity] > minRank) return;
    const line = doc.lineAt(Math.min(f.line, doc.lineCount - 1));
    const dg = new vscode.Diagnostic(new vscode.Range(line.lineNumber, line.firstNonWhitespaceCharacterIndex, line.lineNumber, line.text.length), `${f.title}: ${f.detail}`, SEV[f.severity]);
    dg.source = 'Airflow DAG'; dg.code = f.code; diags.push(dg);
  }));
  coll.set(doc.uri, diags);
}

class Lens {
  provideCodeLenses(doc) {
    if (!cfg().get('codeLens', true) || !isDagFile(doc)) return [];
    return parse(doc.getText(), doc.fileName).dags.filter((d) => d.style !== 'implicit').map((d) => new vscode.CodeLens(new vscode.Range(d.line, 0, d.line, 0), {
      title: `$(type-hierarchy) Visualize "${d.dagId}" · ${d.stats.tasks} tasks · score ${d.score}`, command: 'airflowDag.visualize', arguments: [doc.uri, d.dagId]
    }));
  }
}

async function scanWorkspace() {
  const files = await findFiles(cfg().get('dagsGlob', '**/*.py'), undefined, cfg().get('maxFiles', 3000));
  const dags = [];
  await Promise.all(files.map(async (uri) => {
    let text; try { text = await readText(uri); } catch (_) { return; }
    if (text.length > 2e6 || !/\b(DAG\s*\(|@dag\b)/.test(text)) return;
    try {
      parse(text, uri.fsPath).dags.filter((d) => d.style !== 'implicit').forEach((d) => dags.push({ file: uri.fsPath, rel: relPath(uri), dagId: d.dagId, line: d.line, schedule: d.schedule, tags: d.tags, stats: d.stats, score: d.score, findings: d.findings.length,
        critical: d.findings.filter((f) => f.severity === 'critical').length, operators: [...new Set(d.tasks.map((t) => t.category))] }));
    } catch (e) { dags.push({ file: uri.fsPath, rel: relPath(uri), dagId: path.basename(uri.fsPath), error: e.message, stats: { tasks: 0 }, score: 0 }); }
  }));
  dags.sort((a, b) => a.dagId.localeCompare(b.dagId));
  return { dags, files: files.length };
}

function show(context, payload, focusDag, tab) {
  const { panel, reused, post } = createPanel(context, {
    viewType: VIEW, title: 'Airflow DAG', script: 'app.js',
    initial: { tab: tab || null },
    onMessage: async (msg, _p, postMsg) => {
      const p = msg.payload || {};
      if (msg.type === 'ready') { if (current && current.pending) { postMsg('dag', current.pending); current.pending = null; } }
      else if (msg.type === 'scan') postMsg('workspace', await scanWorkspace());
      else if (msg.type === 'openDag') { const text = await readText(vscode.Uri.file(p.file)); postMsg('dag', { ...payloadFor(text, p.file), focus: p.dagId }); }
      else if (msg.type === 'loadSample') { const f = path.join(context.extensionPath, 'samples', p.name); postMsg('dag', payloadFor(await readText(vscode.Uri.file(f)), f)); }
    }
  });
  const data = payload ? { ...payload, focus: focusDag || null } : null;
  if (!reused) { current = { panel, post, pending: data }; panel.onDidDispose(() => { current = null; }); }
  else { if (data) post('dag', data); if (tab) post('showTab', { tab }); }
}

function activate(context) {
  const coll = vscode.languages.createDiagnosticCollection('airflowDag');
  const run = (d) => refresh(d, coll);
  vscode.workspace.textDocuments.forEach(run);
  let timer = null;
  const lens = new Lens();
  context.subscriptions.push(coll,
    vscode.workspace.onDidOpenTextDocument(run),
    vscode.workspace.onDidChangeTextDocument((e) => { clearTimeout(timer); timer = setTimeout(() => { run(e.document); if (current && cfg().get('liveUpdate', true) && current.file === e.document.fileName) current.post('dag', { ...payloadFor(e.document.getText(), e.document.fileName), live: true }); }, 500); }),
    vscode.workspace.onDidCloseTextDocument((d) => coll.delete(d.uri)),
    vscode.languages.registerCodeLensProvider({ language: 'python' }, lens),
    vscode.commands.registerCommand('airflowDag.visualize', async (uri, dagId) => {
      const doc = uri && uri.fsPath ? await vscode.workspace.openTextDocument(uri) : vscode.window.activeTextEditor && vscode.window.activeTextEditor.document;
      if (!doc) { show(context, null, null, 'workspace'); return; }
      const p = payloadFor(doc.getText(), doc.uri.scheme === 'file' ? doc.fileName : null);
      if (!p.dags.length || !p.dags.some((d) => d.tasks.length)) vscode.window.showWarningMessage('Airflow DAG Visualizer: no DAG or tasks found in this file.');
      show(context, p, typeof dagId === 'string' ? dagId : null, 'graph');
      if (current) current.file = doc.fileName;
    }),
    vscode.commands.registerCommand('airflowDag.workspace', () => show(context, null, null, 'workspace')),
    vscode.commands.registerCommand('airflowDag.openSample', async () => {
      const f = path.join(context.extensionPath, 'samples', 'sales_lakehouse_dag.py');
      show(context, payloadFor(await readText(vscode.Uri.file(f)), f), null, 'graph');
    })
  );
  return { parse };
}
function deactivate() {}
module.exports = { activate, deactivate };
