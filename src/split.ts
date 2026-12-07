// Batch splitting + selection re-indexing.
//
// A "shard" is a contiguous slice of a parent batch, handed to one worker.
// The parent selection is deliberately NOT forwarded: its positions are in
// parent coordinates and would be wrong for any shard except the first.
// Instead splitBatch remaps each parent hit (p) that falls inside the shard
// into the shard-local coordinate (p - start). Empty shards, zero-row batches
// and duplicate keys need no special casing here: remap just yields no hits.

import type { Batch, Column } from './types.ts';
import { BitmapSelection, selectedCount, type Selection } from './selection.ts';

export interface Shard {
  readonly batch: Batch;
  readonly childIndex: number;
  readonly parentOffset: number;
  readonly selection: Selection; // shard-local
}

export function sliceColumn(col: Column, start: number, end: number): Column {
  const n = end - start;
  const validity = col.validity === null ? null : col.validity.subarray(start, start + n);
  switch (col.kind) {
    case 'int32':
      return { name: col.name, kind: 'int32', length: n, values: col.values.subarray(start, end), validity };
    case 'float64':
      return { name: col.name, kind: 'float64', length: n, values: col.values.subarray(start, end), validity };
    case 'utf8': {
      const bStart = col.offsets[start];
      const base = col.offsets[start];
      const bEnd = col.offsets[end];
      const offsets = new Int32Array(n + 1);
      for (let i = 0; i <= n; i++) offsets[i] = col.offsets[start + i] - base;
      return {
        name: col.name, kind: 'utf8', length: n,
        bytes: col.bytes.subarray(bStart, bEnd), offsets, validity,
      };
    }
  }
}

export function sliceBatch(batch: Batch, start: number, end: number, id: string): Batch {
  if (start < 0 || end > batch.rowCount || start > end) {
    throw new Error(`invalid slice [${start}, ${end}) for ${batch.rowCount} rows`);
  }
  return {
    id,
    rowCount: end - start,
    columns: batch.columns.map((c) => {
      if (c.length !== batch.rowCount) {
        throw new Error(`column ${c.name} has ${c.length} rows, batch has ${batch.rowCount}`);
      }
      return sliceColumn(c, start, end);
    }),
  };
}

// Remap a parent selection onto [start, start + rows). Returns a shard-local
// selection of domain == rows. Works for both representation inputs.
export function remapSelection(parent: Selection, start: number, rows: number): Selection {
  if (parent.domain < start + rows) {
    throw new Error(`parent selection domain ${parent.domain} does not cover [${start}, ${start + rows})`);
  }
  const bm = new BitmapSelection(rows);
  let hits = 0;
  if (parent.kind === 'bitmap') {
    // Fast path: copy whole words, shift the first partial word.
    const wordOff = start >>> 5;
    const bitOff = start & 31;
    const outWords = bm.words;
    const src = parent.words;
    if (bitOff === 0) {
      for (let w = 0; w < outWords.length; w++) outWords[w] = src[wordOff + w] ?? 0;
    } else {
      for (let w = 0; w < outWords.length; w++) {
        const a = src[wordOff + w] ?? 0;
        const b = src[wordOff + w + 1] ?? 0;
        outWords[w] = (a >>> bitOff) | (b << (32 - bitOff));
      }
    }
    bm.maskTail();
    hits = bm.count();
  } else {
    // Dense input: binary search the first hit >= start, then walk.
    const idx = parent.indices;
    let lo = 0, hi = idx.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (idx[mid] < start) lo = mid + 1; else hi = mid;
    }
    for (let k = lo; k < idx.length && idx[k] < start + rows; k++) bm.set(idx[k] - start);
    hits = idx.length === 0 ? 0 : bm.count();
  }
  void hits;
  // A shard with no hits (or zero rows) still carries a bitmap: it is a valid
  // empty selection for this domain and avoids inventing a special "none".
  return bm;
}

export function splitBatch(batch: Batch, parts: number, idPrefix = batch.id): Batch[] {
  if (parts < 1) throw new Error('parts must be >= 1');
  if (batch.rowCount === 0) return [sliceBatch(batch, 0, 0, `${idPrefix}#0`)];
  const p = Math.min(parts, batch.rowCount);
  const step = Math.ceil(batch.rowCount / p);
  const out: Batch[] = [];
  for (let i = 0; i < p; i++) {
    const start = i * step;
    if (start >= batch.rowCount) break;
    const end = Math.min(batch.rowCount, start + step);
    out.push(sliceBatch(batch, start, end, `${idPrefix}#${i}`));
  }
  return out;
}

// Parent selection -> one shard selection per child, in the same order.
export function makeShards(batch: Batch, parentSelection: Selection, parts: number): Shard[] {
  if (parentSelection.domain !== batch.rowCount) {
    throw new Error(`parent selection domain ${parentSelection.domain} != batch rows ${batch.rowCount}`);
  }
  const children = splitBatch(batch, parts);
  let offset = 0;
  const shards: Shard[] = [];
  for (let i = 0; i < children.length; i++) {
    const child = children[i];
    shards.push({
      batch: child,
      childIndex: i,
      parentOffset: offset,
      selection: remapSelection(parentSelection, offset, child.rowCount),
    });
    offset += child.rowCount;
  }
  return shards;
}

export function shardHitCount(shards: Shard[]): number {
  return shards.reduce((n, s) => n + selectedCount(s.selection), 0);
}
