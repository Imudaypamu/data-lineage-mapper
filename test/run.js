'use strict';
const fs = require('fs');
const path = require('path');
const { test, run, assert } = require('./harness');
const { extract, build, impact, toMermaid, toDot, normalize } = require('../lib/lineage');
const ROOT = path.join(__dirname, '..', 'samples', 'lakehouse');
const walk = (d) => fs.readdirSync(d, { withFileTypes: true }).flatMap((e) => (e.isDirectory() ? walk(path.join(d, e.name)) : [path.join(d, e.name)]));
const files = walk(ROOT).map((f) => ({ file: f, rel: path.relative(ROOT, f).replace(/\\/g, '/'), ...extract(fs.readFileSync(f, 'utf8'), f) }));
const F = (rel) => files.find((f) => f.rel === rel);
const names = (l) => l.map((d) => d.name).sort();

test('normalize S3 paths and tables', () => {
  assert.deepStrictEqual(normalize('s3a://b/x/dt=2024-01-01/part-0000.parquet'), { name: 's3://b/x', kind: 's3' });
  assert.deepStrictEqual(normalize('`Raw_DB`.`Orders`'), { name: 'raw_db.orders', kind: 'table' });
  assert.strictEqual(normalize('s3://b/{{ ds }}/x/').name, 's3://b/x');
});

test('Glue jobs', () => {
  assert.deepStrictEqual(names(F('glue_jobs/ingest_orders.py').reads), ['s3://acme-landing/orders']);
  assert.deepStrictEqual(names(F('glue_jobs/ingest_orders.py').writes), ['raw_db.orders']);
  assert.deepStrictEqual(names(F('glue_jobs/ingest_customers.py').reads), ['s3://acme-landing/crm/customers']);
  assert.deepStrictEqual(names(F('glue_jobs/ingest_customers.py').writes), ['raw_db.customers']);
});

test('PySpark job: spark.table, f-string paths, spark.sql', () => {
  const f = F('spark/build_sales_mart.py');
  assert.deepStrictEqual(names(f.reads), ['raw_db.customers', 'raw_db.orders', 's3://acme-curated/reference/fx_rates']);
  assert.deepStrictEqual(names(f.writes), ['mart.daily_sales', 's3://acme-curated/sales_agg']);
});

test('SQL: COPY, CTE exclusion, INSERT', () => {
  const f = F('sql/redshift_load.sql');
  assert.deepStrictEqual(names(f.reads), ['dim.region_managers', 'mart_rs.daily_sales', 's3://acme-curated/sales_agg']);
  assert.deepStrictEqual(names(f.writes), ['mart_rs.daily_sales', 'reporting.sales_kpis']);
});

test('dbt models: ref and source', () => {
  const f = F('dbt/models/customer_ltv.sql');
  assert.deepStrictEqual(names(f.reads), ['raw_db.customers', 'stg_orders']);
  assert.deepStrictEqual(names(f.writes), ['customer_ltv']);
});

test('graph, impact analysis and exports', () => {
  const g = build(files);
  const raw = g.nodes.find((n) => n.id === 'd:table:raw_db.orders');
  assert.strictEqual(raw.role, 'intermediate');
  assert.strictEqual(g.nodes.find((n) => n.id === 'd:s3:s3://acme-landing/orders').role, 'source');
  const imp = impact(g, 'd:s3:s3://acme-landing/orders');
  const down = imp.downstream.map((x) => x.id);
  assert.ok(down.includes('d:table:reporting.sales_kpis'), JSON.stringify(down));
  assert.ok(down.includes('d:dbt:customer_ltv'));
  const up = impact(g, 'd:table:reporting.sales_kpis').upstream.map((x) => x.id);
  assert.ok(up.includes('d:s3:s3://acme-landing/crm/customers'));
  assert.ok(toMermaid(g).startsWith('flowchart LR'));
  assert.ok(toDot(g).includes('rankdir=LR'));
});

run();
