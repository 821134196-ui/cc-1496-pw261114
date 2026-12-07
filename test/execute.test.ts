import test from 'node:test';
import assert from 'node:assert/strict';

import { InMemoryScanner } from '../src/scanner.ts';
import { executeQuery } from '../src/execute.ts';
import { WorkerPool } from '../src/worker-pool.ts';
import { oracleAggregate, reconcileAggregates, verifyShardSelection } from '../src/verify.ts';
import { filterBatch } from '../src/filter.ts';
import { makeShards } from '../src/split.ts';
import { DENSE_PROMOTE_DENSITY, density, normalizeSelection } from '../src/selection.ts';
import type { Cell, Predicate, Query } from '../src/types.ts';

const opts = { splitRows: 8, maxParts: 6 };

function q(filter: Predicate[], aggs: Query['aggs'], groupBy: Query['groupBy']): Query {
  return { filter, aggs, groupBy };
}

const baseAggs: Query['aggs'] = [
  { op: 'count', column: null, alias: 'n' },
  { op: 'sum', column: 'v', alias: 's' },
  { op: 'min', column: 'v', alias: 'mn' },
  { op: 'max', column: 'v', alias: 'mx' },
  { op: 'avg', column: 'v', alias: 'av' },
];

// 96 rows, column v = 0..95 with some nulls, groups cycling a..d.
function denseRows(): Cell[][] {
  const out: Cell[][] = [];
  for (let i = 0; i < 96; i++) {
    const g = i % 4 === 0 ? null : ['a', 'a', 'b', 'c', 'd'][i % 5];
    out.push([i === 40 ? null : i, g]);
  }
  return out;
}

// Same row count, but only ~5% survive any usual filter.
function sparseRows(): Cell[][] {
  const out: Cell[][] = [];
  for (let i = 0; i < 96; i++) out.push([i, i % 4 === 0 ? 'a' : i % 7 === 0 ? 'b' : 'z']);
  return out;
}

async function threadedVref(scanner: InMemoryScanner, query: Query, pool: WorkerPool | null) {
  if (pool === null) return executeQuery(scanner, query, opts, null);
  const ref = await executeQuery(scanner, query, opts, null);
  const th = await executeQuery(scanner, query, opts, pool);
  assert.equal(th.result.keys.length, ref.result.keys.length, 'group count');
  assert.deepEqual(th.result.values, ref.result.values, 'threaded and reference values diverged');
  assert.equal(th.rowsSelected, ref.rowsSelected);
  return th;
}

test('dense hit set: grouped aggregates match the oracle row by row', async () => {
  const rows = denseRows();
  const scanner = InMemoryScanner.fromData(['v', 'g'], rows, 32);
  const query = q([], baseAggs, ['g']);
  const exec = await threadedVref(scanner, query, null);
  const oracle = oracleAggregate([...scanner.batches()], query);
  assert.deepEqual(reconcileAggregates(oracle, exec.result), []);
  // Dense path should have selected all 96 rows and split oversized batches.
  assert.equal(exec.rowsScanned, 96);
  assert.equal(exec.rowsSelected, 96);
  assert.equal(exec.shardsCreated, 12); // 3 batches of 32, each split into 4 shards of 8
  for (const t of exec.result.trace) {
    assert.equal(t.shardSelected, t.rowCount, `shard ${t.batchId} should keep every row`);
  }
});

test('sparse hit set: bitmap is retained, aggregates still correct', async () => {
  const rows = sparseRows();
  const scanner = InMemoryScanner.fromData(['v', 'g'], rows, 48);
  const query = q([{ column: 'g', op: 'eq', value: 'a' }], baseAggs, ['g']);
  const exec = await threadedVref(scanner, query, null);
  const oracle = oracleAggregate([...scanner.batches()], query);
  assert.deepEqual(reconcileAggregates(oracle, exec.result), []);
  assert.equal(exec.rowsSelected, 24); // every 4th row
  // With 24/96 hits, the filter output should still be represented as a bitmap
  // by the density policy.
  for (const batch of scanner.batches()) {
    const sel = filterBatch(batch, query.filter);
    const norm = normalizeSelection(sel);
    assert.ok(density(sel) < DENSE_PROMOTE_DENSITY, `expected sparse batch ${batch.id}`);
    assert.equal(norm.kind, 'bitmap');
  }
});

test('compaction policy reaches the worker filter output', async () => {
  const { runFilterTask } = await import('../src/worker-pool.ts');
  const batch = InMemoryScanner.fromData(['v', 'g'], denseRows(), 96).batches().next().value!;
  const denseTask = {
    kind: 'filter' as const, taskId: 1, batch, predicates: [] as Predicate[], compact: true,
  };
  const denseDone = runFilterTask(denseTask);
  assert.equal(denseDone.selection.kind, 'dense');
  const sparseBatch = InMemoryScanner.fromData(['v', 'g'], sparseRows(), 96).batches().next().value!;
  const sparseTask = {
    kind: 'filter' as const, taskId: 2, batch: sparseBatch,
    predicates: [{ column: 'g', op: 'eq' as const, value: 'a' }], compact: false,
  };
  const sparseDone = runFilterTask(sparseTask);
  assert.equal(sparseDone.selection.kind, 'bitmap');
  // Same task with compaction enabled must still select the same rows.
  const compactedSparse = runFilterTask({ ...sparseTask, compact: true });
  assert.equal(compactedSparse.selected, sparseDone.selected);
});

test('dense vs sparse decide compaction differently', () => {
  const dense = filterBatch(InMemoryScanner.fromData(['v', 'g'], denseRows(), 96).batches().next().value!, []);
  const sparse = filterBatch(
    InMemoryScanner.fromData(['v', 'g'], sparseRows(), 96).batches().next().value!,
    [{ column: 'g', op: 'eq', value: 'a' }],
  );
  assert.equal(normalizeSelection(dense).kind, 'dense', 'all rows -> compacted');
  assert.equal(normalizeSelection(sparse).kind, 'bitmap', 'few rows -> bitmap kept');
  assert.ok(density(dense) >= DENSE_PROMOTE_DENSITY);
  assert.ok(density(sparse) < DENSE_PROMOTE_DENSITY);
});

test('shard selections in the trace agree with a direct filter per shard', async () => {
  const scanner = InMemoryScanner.fromData(['v', 'g'], denseRows(), 32);
  const query = q([{ column: 'g', op: 'in' as never, value: 'a' }], []);
  void query;
  const pred: Predicate[] = [{ column: 'g', op: 'eq', value: 'b' }];
  const qq = q(pred, [{ op: 'count', column: null, alias: 'n' }], ['g']);
  const exec = await threadedVref(scanner, qq, null);
  for (const batch of scanner.batches()) {
    const parent = filterBatch(batch, pred);
    const shards = makeShards(batch, parent, 4);
    for (const s of shards) assert.deepEqual(verifyShardSelection(s, pred), []);
  }
  assert.equal(exec.rowsSelected, 14); // values 2,7,...,92 where g == 'b'
});

test('duplicate keys across shards merge into one correct group', async () => {
  const rows: Cell[][] = [];
  for (let i = 0; i < 40; i++) rows.push([i, 'k']);
  const scanner = InMemoryScanner.fromData(['v', 'g'], rows, 10);
  const query = q([], baseAggs, ['g']);
  const exec = await threadedVref(scanner, query, null);
  assert.equal(exec.result.keys.length, 1);
  const oracle = oracleAggregate([...scanner.batches()], query);
  assert.deepEqual(reconcileAggregates(oracle, exec.result), []);
  assert.equal(exec.result.values[0][0], 40);
});

test('empty batch and zero rows still produce a grand total row', async () => {
  const scanner = InMemoryScanner.fromData(['v', 'g'], [], 10);
  const query = q([], baseAggs, []);
  const exec = await threadedVref(scanner, query, null);
  assert.equal(exec.result.keys.length, 1);
  assert.deepEqual(exec.result.values[0], [0, 0, null, null, null]);
  assert.equal(exec.rowsScanned, 0);
  assert.equal(exec.shardsCreated, 1);
});

test('all-null column: count(*) counts, value aggregates are null', async () => {
  const rows: Cell[][] = [[null, 'x'], [null, 'y'], [null, 'x']];
  const scanner = InMemoryScanner.fromData(['v', 'g'], rows, 3);
  const query = q([], baseAggs, ['g']);
  const exec = await threadedVref(scanner, query, null);
  const oracle = oracleAggregate([...scanner.batches()], query);
  assert.deepEqual(reconcileAggregates(oracle, exec.result), []);
  for (const vals of exec.result.values) {
    assert.equal(typeof vals[0], 'number'); // count(*) is per-group row count
    assert.equal(vals[1], 0); // sum over all-null values is 0
    assert.equal(vals[2], null); // min over all-null values is null
    assert.equal(vals[3], null);
    assert.equal(vals[4], null); // avg with zero non-null rows is null
  }
});

test('null key becomes its own group', async () => {
  const rows: Cell[][] = [[1, 'a'], [2, null], [3, 'a'], [4, null]];
  const scanner = InMemoryScanner.fromData(['v', 'g'], rows, 4);
  const query = q([], [{ op: 'sum', column: 'v', alias: 's' }], ['g']);
  const exec = await threadedVref(scanner, query, null);
  const oracle = oracleAggregate([...scanner.batches()], query);
  assert.deepEqual(reconcileAggregates(oracle, exec.result), []);
  const nullGroup = exec.result.keys.findIndex((k) => k[0] === null);
  assert.ok(nullGroup >= 0);
  assert.equal(exec.result.values[nullGroup][0], 6);
});

test('threaded and reference paths agree across several split configs', async () => {
  const pool = new WorkerPool(4);
  try {
    const scanner = InMemoryScanner.fromData(['v', 'g'], denseRows(), 17);
    const preds: Predicate[][] = [
      [],
      [{ column: 'v', op: 'ge', value: 20 }],
      [{ column: 'v', op: 'lt', value: 10 }, { column: 'g', op: 'eq', value: 'a' }],
    ];
    for (const maxParts of [1, 2, 3, 6]) {
      for (const filter of preds) {
        const query = q(filter, baseAggs, ['g']);
        const localOpts = { ...opts, maxParts };
        const th = await executeQuery(scanner, query, localOpts, pool);
        const ref = await executeQuery(scanner, query, localOpts, null);
        assert.deepEqual(th.result.values, ref.result.values, `maxParts=${maxParts}`);
        assert.deepEqual(th.result.keys, ref.result.keys, `maxParts=${maxParts}`);
        assert.equal(th.rowsSelected, ref.rowsSelected);
      }
    }
  } finally {
    await pool.close();
  }
});

test('threaded and reference agree on empty input', async () => {
  const pool = new WorkerPool(2);
  try {
    const scanner = InMemoryScanner.fromData(['v', 'g'], [], 10);
    const query = q([], baseAggs, ['g']);
    const th = await executeQuery(scanner, query, opts, pool);
    const ref = await executeQuery(scanner, query, opts, null);
    assert.deepEqual(th.result.keys, ref.result.keys);
    assert.deepEqual(th.result.values, ref.result.values);
    assert.deepEqual(th.result.keys, []);
  } finally {
    await pool.close();
  }
});

test('per-shard partial groups match a shard-local oracle', async () => {
  const scanner = InMemoryScanner.fromData(['v', 'g'], denseRows(), 24);
  const query = q([{ column: 'v', op: 'ge', value: 10 }], [
    { op: 'count', column: null, alias: 'n' },
    { op: 'sum', column: 'v', alias: 's' },
  ], ['g']);
  const exec = await threadedVref(scanner, query, null);
  const { verifyShardGroups } = await import('../src/verify.ts');
  // Rebuild the shard objects used by the executor from the trace coordinates.
  for (const batch of scanner.batches()) {
    const parent = filterBatch(batch, query.filter);
    const shards = makeShards(batch, parent, 3);
    for (const s of shards) {
      const t = exec.result.trace.find(
        (x) => x.batchId === s.batch.id && x.childIndex === s.childIndex,
      );
      assert.ok(t, `trace missing ${s.batch.id}`);
      assert.deepEqual(verifyShardGroups(s, query, t.groups), []);
    }
  }
});
