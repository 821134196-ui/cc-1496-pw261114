import test from 'node:test';
import assert from 'node:assert/strict';

import { aggregateRows, encodeKey, decodeKey, finalizeValue, newState, mergeStates, fromPartialGroups, mergeGroupMaps, toPartialGroups } from '../src/aggregator.ts';
import { InMemoryScanner } from '../src/scanner.ts';
import type { AggSpec, Query } from '../src/types.ts';

const specs: AggSpec[] = [
  { op: 'count', column: null, alias: 'n' },
  { op: 'sum', column: 'v', alias: 's' },
  { op: 'min', column: 'v', alias: 'mn' },
  { op: 'max', column: 'v', alias: 'mx' },
  { op: 'avg', column: 'v', alias: 'av' },
];

test('key encoding is collision-free across types and roundtrips', () => {
  assert.equal(encodeKey([1]), encodeKey([1]));
  assert.notEqual(encodeKey([1]), encodeKey(['1']));
  assert.notEqual(encodeKey([null]), encodeKey(['null']));
  assert.notEqual(encodeKey(['a|b']), encodeKey(['a', 'b']));
  for (const keys of [[1], ['1'], [null], ['a|b'], ['a', 'b'], [1, 'x'], ['', 0]]) {
    assert.deepEqual(decodeKey(encodeKey(keys)), keys);
  }
});

test('duplicate key tuples collapse into one group', () => {
  const scanner = InMemoryScanner.fromData(['g', 'v'], [['a', 1], ['a', 2], ['b', 3], ['a', 4]], 10);
  const batch = scanner.batches().next().value!;
  const groups = aggregateRows(batch, [0, 1, 2, 3], ['g'], specs);
  assert.equal(groups.size, 2);
  const a = groups.get(encodeKey(['a']))!;
  assert.equal(a.states[0].count, 3);
  assert.equal(a.states[1].sum, 1 + 2 + 4);
});

test('null values are skipped by every aggregate', () => {
  const scanner = InMemoryScanner.fromData(['g', 'v'], [['a', null], ['a', 5], ['a', null]], 10);
  const batch = scanner.batches().next().value!;
  const groups = aggregateRows(batch, [0, 1, 2], ['g'], specs);
  const g = groups.get(encodeKey(['a']))!;
  assert.equal(g.states[0].count, 3, 'count(*) counts all rows, including nulls');
  assert.equal(g.states[1].count, 1, 'count(v) skips null');
  assert.equal(g.states[1].sum, 5);
  assert.equal(finalizeValue(specs[4], g.states[4]), 5);
});

test('global aggregate over no rows yields one empty group', () => {
  const scanner = InMemoryScanner.fromData(['g', 'v'], [], 10);
  const batch = scanner.batches().next().value!;
  const groups = aggregateRows(batch, [], [], specs);
  assert.equal(groups.size, 1);
  const g = groups.get('')!;
  assert.equal(g.keys.length, 0);
  assert.deepEqual(
    specs.map((s, i) => finalizeValue(s, g.states[i])),
    [0, 0, null, null, null],
  );
});

test('grouped aggregate over no rows yields no groups', () => {
  const scanner = InMemoryScanner.fromData(['g', 'v'], [], 10);
  const batch = scanner.batches().next().value!;
  assert.equal(aggregateRows(batch, [], ['g'], specs).size, 0);
});

test('merge is associative and order-independent for count/sum/min/max', () => {
  const scanner = InMemoryScanner.fromData(['v'], [[1], [2], [3], [4], [5], [6]], 10);
  const batch = scanner.batches().next().value!;
  const shards = [[0, 1], [2, 3, 4], [5]];
  const partials = shards.map((rows) => fromPartialGroups(toPartialGroups(aggregateRows(batch, rows, [], specs))));
  const a = new Map(); const b = new Map();
  for (const p of partials) mergeGroupMaps(a, p);
  for (const p of [...partials].reverse()) mergeGroupMaps(b, p);
  const va = [...a.values()][0].states;
  const vb = [...b.values()][0].states;
  for (let i = 0; i < specs.length; i++) {
    assert.equal(finalizeValue(specs[i], va[i]), finalizeValue(specs[i], vb[i]));
  }
  // min/max are computed by merging bounds, not by scanning every value
  assert.equal(va[2].min, 1);
  assert.equal(va[3].max, 6);
});

test('floating-point sum is close across arbitrary shard splits', () => {
  const rows: import('../src/types.ts').Cell[][] = [];
  for (let i = 1; i <= 101; i++) rows.push([i * 0.1]);
  const scanner = InMemoryScanner.fromData(['v'], rows, rows.length);
  const batch = scanner.batches().next().value!;
  const whole = [...aggregateRows(batch, Array.from({ length: 101 }, (_, i) => i), [], specs).values()][0];
  for (const parts of [2, 3, 7, 11, 50]) {
    const bounds: number[] = [0] as number[];
    for (let p = 1; p <= parts; p++) bounds.push(Math.round((101 * p) / parts));
    let merged = new Map();
    for (let p = 0; p < parts; p++) {
      const rowsP = [];
      for (let r = bounds[p]; r < bounds[p + 1]; r++) rowsP.push(r);
      mergeGroupMaps(merged, fromPartialGroups(toPartialGroups(aggregateRows(batch, rowsP, [], specs))));
    }
    const got = [...merged.values()][0];
    const sum = finalizeValue(specs[1], got.states[1]) as number;
    const want = finalizeValue(specs[1], whole.states[1]) as number;
    assert.ok(Math.abs(sum - want) < 1e-9, `parts=${parts} sum=${sum} want=${want}`);
  }
});

test('mergeStates handles empty partials without poisoning min/max', () => {
  const a = newState(); mergeStates(a, newState());
  assert.deepEqual(a, { count: 0, sum: 0, min: null, max: null });
  const b = newState(); b.count = 2; b.min = 3; b.max = 9;
  mergeStates(a, b);
  assert.equal(a.min, 3); assert.equal(a.max, 9);
});
