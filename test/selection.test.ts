import test from 'node:test';
import assert from 'node:assert/strict';

import { BitmapSelection, density, selectedCount, serializeSelection, deserializeSelection, toDense, normalizeSelection, DENSE_PROMOTE_DENSITY } from '../src/selection.ts';
import { InMemoryScanner } from '../src/scanner.ts';
import { makeShards, remapSelection, splitBatch, shardHitCount } from '../src/split.ts';
import { verifyShardSelection } from '../src/verify.ts';
import { filterBatch } from '../src/filter.ts';
import type { Predicate } from '../src/types.ts';

const rows: import('../src/types.ts').Cell[][] = [
  [1, 'a'], [2, 'b'], [3, 'a'], [4, 'c'], [5, 'a'], [6, 'b'], [7, null], [8, 'a'],
];
const preds: Predicate[] = [{ column: 'g', op: 'eq', value: 'a' }];

test('bitmap basics: count, and, dense roundtrip', () => {
  const bm = new BitmapSelection(10);
  bm.set(1); bm.set(4); bm.set(9);
  assert.equal(bm.count(), 3);
  assert.deepEqual([...bm.iterate()], [1, 4, 9]);
  const other = new BitmapSelection(10);
  other.set(4); other.set(9); other.set(2);
  const both = bm.and(other);
  assert.deepEqual([...both.iterate()], [4, 9]);
  const dense = bm.toDense();
  assert.deepEqual([...dense.indices], [1, 4, 9]);
  assert.equal(selectedCount(dense), 3);
});

test('bitmap domain guard rejects out-of-range bits and mismatched and()', () => {
  const bm = new BitmapSelection(5);
  assert.throws(() => bm.set(5), /outside domain/);
  assert.throws(() => bm.set(-1), /outside domain/);
  assert.throws(() => bm.and(new BitmapSelection(6)), /domain mismatch/);
});

test('setAll respects domain tail bits', () => {
  const bm = new BitmapSelection(7);
  bm.setAll();
  assert.equal(bm.count(), 7);
  assert.equal(bm.get(6), true);
  assert.equal((bm.words[0] >>> 7) & 1, 0);
});

test('dense promotion follows density policy', () => {
  const sparse = new BitmapSelection(20);
  sparse.set(1);
  assert.ok(density(sparse) < DENSE_PROMOTE_DENSITY);
  assert.equal(normalizeSelection(sparse).kind, 'bitmap');
  const denseish = new BitmapSelection(20);
  for (let i = 0; i < 12; i++) denseish.set(i);
  assert.ok(density(denseish) >= DENSE_PROMOTE_DENSITY);
  assert.equal(normalizeSelection(denseish).kind, 'dense');
});

test('serialize/deserialize preserves both representations exactly', () => {
  const bm = new BitmapSelection(9);
  bm.set(0); bm.set(8);
  const round = deserializeSelection(serializeSelection(bm));
  assert.equal(round.kind, 'bitmap');
  const d = toDense(bm);
  const roundD = deserializeSelection(serializeSelection(d));
  assert.equal(roundD.kind, 'dense');
  assert.deepEqual([...(roundD as { indices: Int32Array }).indices], [0, 8]);
});

test('remapSelection rejects an under-covering parent domain', () => {
  const bm = new BitmapSelection(5);
  bm.set(2);
  assert.throws(() => remapSelection(bm, 3, 4), /does not cover/);
});

test('split batch remaps selections into child coordinates (bitmap path)', () => {
  const batch = InMemoryScanner.fromData(['v', 'g'], rows, rows.length).batches().next().value!;
  const parent = new BitmapSelection(batch.rowCount);
  parent.set(0); parent.set(2); parent.set(4); parent.set(6);
  const shards = makeShards(batch, parent, 4);
  assert.equal(shards.length, 4);
  // Parent hit 0 -> child0 local0; 2 -> child1 local0; 4 -> child2 local0; 6 -> child3 local0
  const cols = shards.map((s) => [...s.selection.iterate()]);
  assert.deepEqual(cols, [[0], [0], [0], [0]]);
  // Crucially: child3's local row 0 corresponds to parent 6, not parent 0.
  assert.equal(shards[3].parentOffset, 6);
  assert.equal(shardHitCount(shards), 4);
  // What a shard-local selection must NOT be: the parent positions verbatim.
  assert.notDeepEqual(cols[3], [6]);
});

test('split remapping handles bitmap source with unaligned offsets', () => {
  const batch = InMemoryScanner.fromData(['v', 'g'], rows, rows.length).batches().next().value!;
  const parent = new BitmapSelection(batch.rowCount);
  for (let i = 0; i < batch.rowCount; i++) parent.set(i); // all rows
  // 3 parts of 8 rows -> step 3: [0,3),[3,6),[6,8)
  const shards = makeShards(batch, parent, 3);
  assert.deepEqual(shards.map((s) => s.batch.rowCount), [3, 3, 2]);
  assert.deepEqual(shards.map((s) => [...s.selection.iterate()]), [[0, 1, 2], [0, 1, 2], [0, 1]]);
  for (const s of shards) assert.deepEqual(verifyShardSelection(s, []), []);
});

test('split remapping of a dense selection uses local indices', () => {
  const batch = InMemoryScanner.fromData(['v', 'g'], rows, rows.length).batches().next().value!;
  const dense = { kind: 'dense' as const, domain: batch.rowCount, indices: Int32Array.from([3, 5, 7]) };
  const shards = makeShards(batch, dense, 4); // step 2: [0,2),[2,4),[4,6),[6,8)
  // step 2: parent 3 -> child1 local1, 5 -> child2 local1, 7 -> child3 local1
  assert.deepEqual(shards.map((s) => [...s.selection.iterate()]), [[], [1], [1], [1]]);
});

test('split of an empty batch yields one empty shard', () => {
  const scanner = InMemoryScanner.fromData(['v', 'g'], [], 10);
  const batch = scanner.batches().next().value!;
  const parts = splitBatch(batch, 4);
  assert.equal(parts.length, 1);
  assert.equal(parts[0].rowCount, 0);
  const sel = new BitmapSelection(0);
  const shards = makeShards(batch, sel, 4);
  assert.equal(shards.length, 1);
  assert.equal(shards[0].selection.domain, 0);
});

test('split never produces more shards than rows', () => {
  const scanner = InMemoryScanner.fromData(['v', 'g'], rows.slice(0, 3), 10);
  const batch = scanner.batches().next().value!;
  assert.equal(splitBatch(batch, 10).length, 3);
});

test('every shard selection equals a direct filter on the shard', () => {
  const batch = InMemoryScanner.fromData(['v', 'g'], rows, rows.length).batches().next().value!;
  const parent = filterBatch(batch, preds);
  for (const parts of [1, 2, 3, 4, 8]) {
    const shards = makeShards(batch, parent, parts);
    for (const s of shards) assert.deepEqual(verifyShardSelection(s, preds), [], `parts=${parts} shard=${s.childIndex}`);
  }
});

test('duplicate keys survive splitting (all occurrences counted)', () => {
  const batch = InMemoryScanner.fromData(['v', 'g'], rows, 8).batches().next().value!;
  // select all rows with g == 'a': rows 0, 2, 4, 7 (row 6 is null)
  const parent = filterBatch(batch, preds);
  const shards = makeShards(batch, parent, 4);
  const total = shardHitCount(shards);
  assert.equal(total, 4);
  for (const s of shards) {
    const n = [...s.selection.iterate()].length;
    const direct = verifyShardSelection(s, preds);
    assert.deepEqual(direct, []);
    assert.ok(n >= 0);
  }
});

test('all-null and zero-row columns are legal filter inputs', () => {
  const { buildBatch } = scannerModule;
  // all-null column: every row is null, so no predicate selects anything
  const allNull = buildBatch([[null], [null], [null]], ['k'], 'n');
  assert.equal(allNull.columns[0].validity!.every((v) => v === 0), true);
  const sel = filterBatch(allNull, [{ column: 'k', op: 'eq', value: 1 }]);
  assert.equal(selectedCount(sel), 0);
  const neq = filterBatch(allNull, [{ column: 'k', op: 'ne', value: 1 }]);
  assert.equal(selectedCount(neq), 0);
  // zero-row batch: columns present, selection is empty
  const zero = buildBatch([], ['k', 'v'], 'z');
  assert.equal(zero.rowCount, 0);
  assert.equal(zero.columns[0].length, 0);
  assert.equal(selectedCount(filterBatch(zero, [])), 0);
  // empty predicate list over a zero-row batch must not claim rows
  const parts = makeShards(zero, filterBatch(zero, []), 4);
  assert.equal(parts.length, 1);
  assert.equal(selectedCount(parts[0].selection), 0);
});
import * as scannerModule from '../src/scanner.ts';
