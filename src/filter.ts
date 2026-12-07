// Filter kernel. Produces a selection over a batch domain. Predicates are
// joined by AND. An empty predicate list means "all rows". Null semantics are
// delegated to testPredicate (unknown = not selected).

import type { Batch, Column, Predicate } from './types.ts';
import { BitmapSelection, normalizeSelection, type Selection } from './selection.ts';
import { cellAt, testPredicate } from './eval.ts';

export function findColumn(batch: Batch, name: string): Column {
  const col = batch.columns.find((c) => c.name === name);
  if (!col) throw new Error(`column not found: ${name} (batch ${batch.id})`);
  if (col.length !== batch.rowCount) {
    throw new Error(`column ${name} has ${col.length} rows, batch has ${batch.rowCount}`);
  }
  return col;
}

export function selectPredicate(batch: Batch, pred: Predicate): BitmapSelection {
  const col = findColumn(batch, pred.column);
  const bm = new BitmapSelection(batch.rowCount);
  for (let row = 0; row < batch.rowCount; row++) {
    if (testPredicate(cellAt(col, row), pred.op, pred.value)) bm.set(row);
  }
  return bm;
}

export function filterBatch(batch: Batch, predicates: Predicate[], compact = false): Selection {
  const raw = filterRaw(batch, predicates);
  return compact ? normalizeSelection(raw) : raw;
}

// Raw predicates always produce a bitmap; callers choose whether to promote it
// to a dense index based on the hit density (see compileSelectionPolicy in
// execute.ts). Keeping this separate makes the policy decision auditable.
export function filterRaw(batch: Batch, predicates: Predicate[]): BitmapSelection {
  if (predicates.length === 0) {
    const bm = new BitmapSelection(batch.rowCount);
    bm.setAll();
    return bm;
  }
  let acc: BitmapSelection | null = null;
  for (const pred of predicates) {
    const next = selectPredicate(batch, pred);
    acc = acc === null ? next : acc.and(next);
  }
  return acc as BitmapSelection;
}
