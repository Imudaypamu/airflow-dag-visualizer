'use strict';
const fs = require('fs');
const path = require('path');
const { test, run, assert } = require('./harness');
const { parse } = require('../lib/dagparse');
const S = (f) => fs.readFileSync(path.join(__dirname, '..', 'samples', f), 'utf8');
const has = (d, a, b) => d.edges.some((e) => e.from === a && e.to === b);

test('classic DAG: operators, lists, task groups, set_downstream', () => {
  const r = parse(S('sales_lakehouse_dag.py'), 'sales_lakehouse_dag.py');
  assert.strictEqual(r.dags.length, 1);
  const d = r.dags[0];
  assert.strictEqual(d.dagId, 'sales_lakehouse_nightly');
  assert.strictEqual(d.schedule, '30 2 * * *');
  assert.strictEqual(d.tasks.length, 12, d.tasks.map((t) => t.id).join());
  assert.ok(d.tasks.find((t) => t.id === 'raw_to_curated.clean_orders'));
  assert.ok(has(d, 'start', 'wait_for_orders') && has(d, 'start', 'wait_for_customers'));
  assert.ok(has(d, 'wait_for_orders', 'raw_to_curated.clean_orders') && has(d, 'wait_for_customers', 'raw_to_curated.clean_customers'));
  assert.ok(has(d, 'raw_to_curated.clean_orders', 'raw_to_curated.crawl_curated'));
  assert.ok(has(d, 'raw_to_curated.crawl_curated', 'spark_aggregates.submit_daily_agg'));
  assert.ok(has(d, 'spark_aggregates.watch_daily_agg', 'load_redshift'));
  assert.ok(has(d, 'dq_row_count', 'notify'));
  assert.strictEqual(d.stats.depth, 9);
  assert.deepStrictEqual(d.critical.slice(0, 2), ['start', 'wait_for_orders']);
  const codes = d.findings.map((f) => f.code);
  ['AF030', 'AF040', 'AF010', 'AF011', 'AF020', 'AF032'].forEach((c) => assert.ok(codes.includes(c), c + ' missing: ' + codes));
  assert.ok(!d.findings.some((f) => f.code === 'AF010' && f.task === 'wait_for_customers'));
  assert.strictEqual(d.tasks.find((t) => t.id === 'raw_to_curated.clean_orders').category, 'aws');
});

test('TaskFlow DAG: data dependencies, override, branch', () => {
  const r = parse(S('clickstream_taskflow_dag.py'), 'clickstream_taskflow_dag.py');
  const d = r.dags[0];
  assert.strictEqual(d.dagId, 'clickstream_hourly');
  assert.strictEqual(d.style, 'decorator');
  const ids = d.tasks.map((t) => t.id).sort();
  assert.deepStrictEqual(ids, ['extract_app', 'extract_web', 'has_data', 'load', 'merge', 'skip', 'transform']);
  assert.ok(has(d, 'extract_web', 'merge') && has(d, 'extract_app', 'merge'));
  assert.ok(has(d, 'merge', 'transform') && has(d, 'transform', 'has_data'));
  assert.ok(has(d, 'has_data', 'load') && has(d, 'has_data', 'skip') && has(d, 'transform', 'load'));
  assert.strictEqual(d.tasks.find((t) => t.id === 'has_data').category, 'branch');
  assert.ok(!d.findings.some((f) => f.severity === 'critical'), JSON.stringify(d.findings));
});

test('chain, cross_downstream, << and cycles', () => {
  const src = `
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.models.baseoperator import chain, cross_downstream
with DAG("x", schedule=None, start_date=datetime(2024,1,1), catchup=False, tags=["t"]) as dag:
    a = EmptyOperator(task_id="a")
    b = EmptyOperator(task_id="b")
    c = EmptyOperator(task_id="c")
    d = EmptyOperator(task_id="d")
    e = EmptyOperator(task_id="e")
    chain(a, [b, c], d)
    cross_downstream([b, c], [e])
    a << e  # cycle a -> b -> e -> a
`;
  const d = parse(src).dags[0];
  assert.strictEqual(d.dagId, 'x');
  assert.ok(has(d, 'a', 'b') && has(d, 'a', 'c') && has(d, 'b', 'd') && has(d, 'c', 'd'));
  assert.ok(has(d, 'b', 'e') && has(d, 'c', 'e') && has(d, 'e', 'a'));
  assert.ok(d.findings.some((f) => f.code === 'AF003'));
});

test('multiple DAGs in one file and duplicate ids', () => {
  const src = `
from airflow import DAG
from airflow.operators.bash import BashOperator
dag1 = DAG("one", schedule="@daily", start_date=datetime.now())
dag2 = DAG(dag_id="two", schedule="@daily")
t1 = BashOperator(task_id="t", bash_command="x", dag=dag1)
t2 = BashOperator(task_id="t", bash_command="x", dag=dag2)
t3 = BashOperator(task_id="t", bash_command="x", dag=dag2)
`;
  const r = parse(src);
  assert.strictEqual(r.dags.length, 2);
  assert.strictEqual(r.dags[0].tasks.length, 1);
  assert.strictEqual(r.dags[1].tasks.length, 2);
  assert.ok(r.dags[0].findings.some((f) => f.code === 'AF031'));
  assert.ok(r.dags[1].findings.some((f) => f.code === 'AF001'));
});

run();
