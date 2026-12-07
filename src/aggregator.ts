// Aggregator: folds rows into per-group states, and merges partial states
// produced by different shards. Merge must be associative so shard order
// cannot change the result for count/sum/min/max; avg is kept as sum+count
// and averaged only at finalize time.

import type { AggOp, AggSpec, AggState, Batch, Cell, KeyValue, PartialGroup } from './types.ts';
import { cellAt } from './eval.ts';

export function newState(): AggState {
  return { count: 0, sum: 0, min: null, max: null };
}

export function updateState(state: AggState, op: AggOp, v: Cell): void {
  // count(*) is handled by the caller (it has no column); here v is a column
  // value. Nulls are skipped by every aggregate, matching common SQL engines.
  if (v === null) return;
  state.count++;
  switch (op) {
    case 'count':
      return;
    case 'min':
      if (state.min === null || cmpValues(v, state.min) < 0) state.min = v;
      return;
    case 'max':
      if (state.max === null || cmpValues(v, state.max) > 0) state.max = v;
      return;
    case 'sum':
    case 'avg':
      if (typeof v !== 'number') throw new TypeError(`${op} requires numeric values, got ${typeof v}`);
      state.sum += v;
      return;
  }
}

function cmpValues(a: KeyValue, b: KeyValue): number {
  if (a === null || b === null) throw new Error('null cannot be compared');
  if (typeof a === 'number' && typeof b === 'number') return a - b;
  if (typeof a === 'string' && typeof b === 'string') return a < b ? -1 : a > b ? 1 : 0;
  throw new TypeError('mixed key types');
}

export function mergeStates(into: AggState, from: AggState): void {
  into.count += from.count;
  into.sum += from.sum;
  if (from.min !== null) {
    if (into.min === null || cmpValues(from.min, into.min) < 0) into.min = from.min;
  }
  if (from.max !== null) {
    if (into.max === null || cmpValues(from.max, into.max) > 0) into.max = from.max;
  }
}

// Stable key encoding: tags types so 1 and "1" never collide, and duplicate
// key tuples map to the same string deterministically.
export function encodeKey(keys: KeyValue[]): string {
  // JSON keeps the encoding injective: delimiters inside string keys are
  // escaped, numbers and strings carry distinct tags, null is its own tag.
  return JSON.stringify(
    keys.map((k) => (k === null ? ['n'] : typeof k === 'number' ? ['d', k] : ['s', k])),
  );
}

export function decodeKey(encoded: string): KeyValue[] {
  const parts = JSON.parse(encoded) as Array<[string, unknown?]>;
  return parts.map(([tag, v]) => (tag === 'n' ? null : tag === 'd' ? (v as number) : (v as string)));
}

export type GroupEntry = { keys: KeyValue[]; states: AggState[] };

export function createGroupMap(): Map<string, GroupEntry> {
  return new Map();
}

export function aggregateRows(
  batch: Batch,
  rows: Iterable<number>,
  groupBy: string[],
  specs: AggSpec[],
): Map<string, GroupEntry> {
  const out = createGroupMap();
  const groupCols = groupBy.map((name) => {
    const col = batch.columns.find((c) => c.name === name);
    if (!col) throw new Error(`group column not found: ${name}`);
    return col;
  });
  const specCols = specs.map((s) =>
    s.column === null
      ? null
      : batch.columns.find((c) => c.name === s.column) ??
        (() => { throw new Error(`agg column not found: ${s.column}`); })(),
  );

  for (const row of rows) {
    const keys = groupCols.map((c) => cellAt(c, row));
    const enc = encodeKey(keys);
    let g = out.get(enc);
    if (!g) {
      g = { keys, states: specs.map(() => newState()) };
      out.set(enc, g);
    }
    applyRow(g.states, specs, specCols, row);
  }
  // A GROUP BY query with no matching rows produces no groups. A global
  // aggregate with no matching rows still produces one row of empty states.
  if (out.size === 0 && groupBy.length === 0) {
    out.set('', { keys: [], states: specs.map(() => newState()) });
  }
  return out;
}

function applyRow(
  states: AggState[],
  specs: AggSpec[],
  cols: (import('./types.ts').Column | null)[],
  row: number,
): void {
  for (let i = 0; i < specs.length; i++) {
    const spec = specs[i];
    const state = states[i];
    if (spec.column === null) {
      state.count++; // count(*)
      continue;
    }
    updateState(state, spec.op, cellAt(cols[i] as import('./types.ts').Column, row));
  }
}

export function finalizeValue(spec: AggSpec, state: AggState): Cell {
  switch (spec.op) {
    case 'count': return state.count;
    case 'sum': return state.sum;
    case 'avg': return state.count === 0 ? null : state.sum / state.count;
    case 'min':
    case 'max': {
      const v = spec.op === 'min' ? state.min : state.max;
      return v;
    }
  }
}

export function mergeGroupMaps(
  into: Map<string, GroupEntry>,
  from: Map<string, GroupEntry>,
): void {
  for (const [enc, g] of from) {
    const cur = into.get(enc);
    if (!cur) {
      into.set(enc, {
        keys: g.keys.slice(),
        states: g.states.map((s) => ({ ...s })),
      });
      continue;
    }
    for (let i = 0; i < cur.states.length; i++) mergeStates(cur.states[i], g.states[i]);
  }
}

export function toPartialGroups(map: Map<string, GroupEntry>): PartialGroup[] {
  return [...map.values()].map((g) => ({ keys: g.keys, states: g.states }));
}

export function fromPartialGroups(groups: PartialGroup[]): Map<string, GroupEntry> {
  const map = createGroupMap();
  for (const g of groups) {
    const enc = encodeKey(g.keys);
    const cur = map.get(enc);
    if (!cur) {
      map.set(enc, { keys: g.keys.slice(), states: g.states.map((s) => ({ ...s })) });
    } else {
      for (let i = 0; i < cur.states.length; i++) mergeStates(cur.states[i], g.states[i]);
    }
  }
  return map;
}
