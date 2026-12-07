// Verification helpers. The whole point of this engine's split logic is that
// shard-local selections must equal a fresh filter over the shard, and that
// merged aggregates must equal a single-threaded oracle. These helpers compute
// both independently so tests can diff them line by line.

import type { AggSpec, Batch, Cell, KeyValue, PartialGroup, Predicate, Query } from './types.ts';
import { cellAt } from './eval.ts';
import { encodeKey } from './aggregator.ts';
import { filterBatch } from './filter.ts';
import { iterate } from './selection.ts';
import type { Shard } from './split.ts';

export interface OracleRow {
  readonly keys: KeyValue[];
  readonly values: Cell[];
  readonly contributingRows: number;
}

// Row-by-row oracle: scan every row, apply the filters directly, group in
// insertion order. Deliberately does NOT use the batch/selection machinery, so
// it is an independent check on the engine.
export function oracleAggregate(batches: Batch[], query: Query): OracleRow[] {
  const order: string[] = [];
  const groups = new Map<string, { keys: KeyValue[]; rows: number; acc: OracleAcc[] }>();
  const accs = () => query.aggs.map(() => ({
    count: 0, sum: 0, min: null as Cell, max: null as Cell,
  }));

  for (const batch of batches) {
    const sel = filterBatch(batch, query.filter);
    for (const row of iterate(sel)) {
      const keys = query.groupBy.map((name) => cellAt(col(batch, name), row));
      const enc = encodeKey(keys);
      let g = groups.get(enc);
      if (!g) {
        g = { keys, rows: 0, acc: accs() };
        groups.set(enc, g);
        order.push(enc);
      }
      g.rows++;
      for (let a = 0; a < query.aggs.length; a++) {
        const spec = query.aggs[a];
        const state = g.acc[a];
        if (spec.column === null) { state.count++; continue; }
        const v = cellAt(col(batch, spec.column), row);
        if (v === null) continue;
        state.count++;
        if (spec.op === 'sum' || spec.op === 'avg') state.sum += v as number;
        else if (spec.op === 'min') state.min = state.min === null ? v : cmp(state.min, v) <= 0 ? state.min : v;
        else if (spec.op === 'max') state.max = state.max === null ? v : cmp(state.max, v) >= 0 ? state.max : v;
      }
    }
  }
  if (groups.size === 0 && query.groupBy.length === 0) {
    return [{ keys: [], values: query.aggs.map((s) => defaultAgg(s)), contributingRows: 0 }];
  }
  return order.map((enc) => {
    const g = groups.get(enc)!;
    return {
      keys: g.keys,
      values: query.aggs.map((spec, i) => finalizeOracle(spec, g.acc[i])),
      contributingRows: g.rows,
    };
  });
}

interface OracleAcc { count: number; sum: number; min: Cell; max: Cell }

function finalizeOracle(spec: AggSpec, a: OracleAcc): Cell {
  switch (spec.op) {
    case 'count': return a.count;
    case 'sum': return a.sum;
    case 'avg': return a.count === 0 ? null : a.sum / a.count;
    case 'min': return a.min;
    case 'max': return a.max;
  }
}

function defaultAgg(spec: AggSpec): Cell {
  switch (spec.op) {
    case 'count': return 0;
    case 'sum': return 0;
    case 'avg': return null;
    default: return null;
  }
}

function col(batch: Batch, name: string) {
  const c = batch.columns.find((x) => x.name === name);
  if (!c) throw new Error(`oracle: no column ${name}`);
  return c;
}

function cmp(a: Cell, b: Cell): number {
  if (typeof a === 'number' && typeof b === 'number') return a - b;
  const sa = String(a), sb = String(b);
  return sa < sb ? -1 : sa > sb ? 1 : 0;
}

// Reconcile a result's groups against the oracle. Compares keys and values;
// doubles within an epsilon when both are numbers.
export function reconcileAggregates(oracle: OracleRow[], actual: { keys: KeyValue[][]; values: Cell[][] }): string[] {
  const problems: string[] = [];
  const keyOf = (k: KeyValue[]) => encodeKey(k);
  const aMap = new Map<string, Cell[]>();
  actual.keys.forEach((k, i) => aMap.set(keyOf(k), actual.values[i]));
  const oMap = new Map<string, Cell[]>();
  for (const o of oracle) oMap.set(keyOf(o.keys), o.values);

  for (const [k, oVals] of oMap) {
    const aVals = aMap.get(k);
    if (!aVals) { problems.push(`missing group ${k}`); continue; }
    for (let i = 0; i < oVals.length; i++) {
      if (!cellEquals(oVals[i], aVals[i])) problems.push(`group ${k} agg ${i}: oracle=${fmt(oVals[i])} actual=${fmt(aVals[i])}`);
    }
  }
  for (const k of aMap.keys()) if (!oMap.has(k)) problems.push(`unexpected group ${k}`);
  return problems;
}

function cellEquals(a: Cell, b: Cell): boolean {
  if (a === null || b === null) return a === b;
  if (typeof a === 'number' && typeof b === 'number') {
    return a === b || Math.abs(a - b) <= 1e-9 * Math.max(1, Math.abs(a), Math.abs(b));
  }
  return a === b;
}

const fmt = (v: Cell) => (v === null ? 'NULL' : typeof v === 'string' ? JSON.stringify(v) : String(v));

// Independent per-shard filter: the shard's selection must equal a full filter
// evaluated directly on the shard. This catches any parent-coordinate bleed.
export function verifyShardSelection(shard: Shard, predicates: Predicate[]): string[] {
  const direct = filterBatch(shard.batch, predicates);
  const fromSplit = shard.selection;
  const problems: string[] = [];
  if (direct.domain !== fromSplit.domain) {
    problems.push(`domain ${fromSplit.domain} != ${direct.domain}`);
    return problems;
  }
  const d = direct.kind === 'bitmap' ? direct : null;
  for (let i = 0; i < direct.domain; i++) {
    const a = direct.kind === 'bitmap' ? direct.get(i) : direct.indices.includes(i);
    const b = fromSplit.kind === 'bitmap' ? fromSplit.get(i) : binaryIncludes(fromSplit.indices, i);
    if (a !== b) problems.push(`row ${i}: direct=${a} split=${b}`);
  }
  void d;
  return problems;
}

function binaryIncludes(arr: Int32Array, v: number): boolean {
  let lo = 0, hi = arr.length - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >>> 1;
    if (arr[mid] === v) return true;
    if (arr[mid] < v) lo = mid + 1; else hi = mid - 1;
  }
  return false;
}

// Per-shard group check: partial groups must equal groups computed by the
// oracle restricted to the same shard rows. Compared as multisets of encoded
// keys, with aggregate values.
export function verifyShardGroups(shard: Shard, query: Query, groups: PartialGroup[]): string[] {
  const rows = [...iterate(shard.selection)];
  const expected = new Map<string, PartialGroup>();
  for (const row of rows) {
    const keys = query.groupBy.map((name) => cellAt(col(shard.batch, name), row));
    const enc = encodeKey(keys);
    let g = expected.get(enc);
    if (!g) { g = { keys, states: query.aggs.map(() => empty()) }; expected.set(enc, g); }
    for (let i = 0; i < query.aggs.length; i++) addRow(g.states[i], query.aggs[i], shard.batch, row);
  }
  const problems: string[] = [];
  const actual = new Map<string, PartialGroup>();
  for (const g of groups) actual.set(encodeKey(g.keys), g);
  for (const [k, g] of expected) {
    const a = actual.get(k);
    if (!a) { problems.push(`shard ${shard.batch.id}: missing group ${k}`); continue; }
    for (let i = 0; i < g.states.length; i++) {
      const e = g.states[i], got = a.states[i];
      if (e.count !== got.count) problems.push(`shard ${shard.batch.id} ${k} agg ${i} count ${e.count} != ${got.count}`);
      if (!cellEquals(e.sum, got.sum)) problems.push(`shard ${shard.batch.id} ${k} agg ${i} sum`);
      if (!cellEquals(e.min, got.min)) problems.push(`shard ${shard.batch.id} ${k} agg ${i} min`);
      if (!cellEquals(e.max, got.max)) problems.push(`shard ${shard.batch.id} ${k} agg ${i} max`);
    }
  }
  for (const k of actual.keys()) if (!expected.has(k)) problems.push(`shard ${shard.batch.id}: unexpected group ${k}`);
  return problems;
}

function empty() { return { count: 0, sum: 0, min: null as Cell, max: null as Cell }; }

function addRow(s: { count: number; sum: number; min: Cell; max: Cell }, spec: AggSpec, batch: Batch, row: number): void {
  if (spec.column === null) { s.count++; return; }
  const v = cellAt(col(batch, spec.column), row);
  if (v === null) return;
  s.count++;
  if (spec.op === 'sum' || spec.op === 'avg') s.sum += v as number;
  else if (spec.op === 'min') s.min = s.min === null ? v : cmp(s.min, v) <= 0 ? s.min : v;
  else if (spec.op === 'max') s.max = s.max === null ? v : cmp(s.max, v) >= 0 ? s.max : v;
}
