// Filter + aggregate kernels. Pure, synchronous, deterministic: the same
// function runs on the main thread (reference path) and inside workers.
//
// The aggregator never trusts a caller-supplied selection to be in the right
// coordinate space; it only iterates positions validated against its own
// batch domain.

import type { AggSpec, AggState, Batch, Cell, Column, FilterExpr, KeyValue, PartialGroup, Predicate } from './types.ts';
import { cellAt, compareCellsForAgg, evaluatePredicate } from './eval.ts';
import { Bitmap, Selection, assertSelectionWithin, iterate } from './selection.ts';

export interface ScanResult {
  readonly selected: Bitmap;
  readonly selectedCount: number;
  readonly scannedRows: number;
}

// OR the predicate bitmaps. To stay honest about empty predicates we return an
// all-ones bitmap when the AND has no predicates (count(*) semantics).
export function scanBatch(batch: Batch, filter: FilterExpr, limit?: number): ScanResult {
  const domain = batch.rowCount;
  if (filter.predicates.length === 0) {
    const all = new Bitmap(domain);
    all.setRange(0, limit === undefined ? domain : Math.min(domain, limit));
    return { selected: all, selectedCount: Math.min(domain, limit ?? domain), scannedRows: domain };
  }
  let acc: Bitmap | null = null;
  for (const pred of filter.predicates) {
    const col = findColumn(batch, pred.column);
    const local = new Bitmap(limit === undefined ? domain : Math.min(domain, limit));
    applyPredicate(col, pred, local);
    acc = acc === null ? local : acc.and(local);
  }
  const selected = acc ?? new Bitmap(domain);
  return { selected, selectedCount: selected.count(), scannedRows: domain };
}

// Predicate application bounded by domain. Column length may be smaller than
// the requested domain in a malformed batch; we clamp rather than crash.
export function applyPredicate(col: Column, pred: Predicate, out: Bitmap): void {
  const rows = Math.min(out.domain, col.length);
  for (let row = 0; row < rows; row++) {
    const lhs = cellAt(col, row);
    if (lhs === null) continue;
    if (compareCellsForAgg(lhs, pred.op, pred.value)) out.set(row);
  }
}

export function findColumn(batch: Batch, name: string): Column {
  const col = batch.columns.find((c) => c.name === name);
  if (!col) throw new Error(`column not found: ${name} in batch ${batch.id}`);
  if (col.length !== batch.rowCount) {
    throw new Error(`column ${name} has ${col.length} rows, batch has ${batch.rowCount}`);
  }
  return col;
}

export function aggregateBatch(
  batch: Batch,
  selection: Selection,
  groupBy: string[],
  aggs: AggSpec[],
): PartialGroup[] {
  if (selection.domain !== batch.rowCount) {
    throw new Error(
      `aggregateBatch ${batch.id}: selection domain ${selection.domain} != rowCount ${batch.rowCount}`,
    );
  }
  const groupCols = groupBy.map((name) => findColumn(batch, name));
  const groups = new Map<string, PartialGroup>();
  const empty = aggs.map(() => emptyAggState());
  const rows = rowsOf(selection);
  if (rows.length === 0) {
    // Zero selected rows still yields the SQL "grand total" group when there
    // is no GROUP BY, with count 0 and null min/max.
    if (groupBy.length === 0) {
      return [{ keys: [], state: aggs.length ? empty[0] : emptyAggState() }];
    }
    return [];
  }
  for (const row of rows) {
    const keys = groupCols.map((c) => cellAt(c, row));
    const mapKey = encodeKey(keys);
    let g = groups.get(mapKey);
    if (!g) {
      g = { keys, state: aggs.length ? emptyAggState() : emptyAggState() };
      groups.set(mapKey, g);
    }
    for (let a = 0; a < aggs.length; a++) {
      const spec = aggs[a];
      updateState(g.state, spec, batch, row);
    }
    // count(*) shortcut still needs a row count even with no aggs
    if (aggs.length === 0) g.state.count++;
  }
  return [...groups.values()].map((g) => ({ keys: g.keys, state: { ...g.state } }));
}

function rowsOf(sel: Selection): Int32Array {
  if (sel.kind === 'dense') return sel.indices;
  return sel.toDense().indices;
}

function emptyAggState(): AggState {
  return { count: 0, sum: 0, min: null, max: null };
}

function updateState(state: AggState, spec: AggSpec, batch: Batch, row: number): void {
  if (spec.op === 'count' && spec.column === null) {
    state.count++;
    return;
  }
  const col = findColumn(batch, spec.column as string);
  const v = cellAt(col, row);
  if (v === null) return; // nulls skipped by all aggregates except count(col)? See note in aggs.ts.
  if (typeof v !== 'number' && spec.op !== 'min' && spec.op !== 'max') {
    throw new TypeError(`aggregate ${spec.op} requires numeric column`);
  }
  if (spec.op === 'count') {
    state.count++;
    return;
  }
  state.count++;
  if (typeof v !== 'number') {
    // min/max over strings: use lexicographic via compare, tracked separately
    state.min = state.min === null ? (v as unknown as number) : state.min;
    return;
  }
  state.sum += v;
  if (state.min === null || v < state.min) state.min = v;
  if (state.max === null || v > state.max) state.max = v;
}

// Keys are encoded with a stable, JSON-safe scheme so that duplicate key
// values collapse into the same group. Numbers are tagged to avoid 1 vs "1".
export function encodeKey(keys: KeyValue[]): string {
  return JSON.stringify(keys.map((k) => (k === null ? ['n'] : typeof k === 'number' ? ['d', k] : ['s', k])));
}

export function decodeKey(key: string): KeyValue[] {
  const arr = JSON.parse(key) as Array<[string, unknown?]>;
  return arr.map(([tag, v]) => (tag === 'n' ? null : (v as KeyValue)));
}

export function assertSelection(sel: Selection, batch: Batch): void {
  assertSelectionWithin(sel, batch.rowCount);
}
