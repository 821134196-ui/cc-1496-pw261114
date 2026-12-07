// Column value access and comparison. Null is a first-class value; predicates
// use SQL three-valued logic, where any comparison with null is "unknown" and
// therefore does not select a row.

import type { Cell, Column, PredicateOp } from './types.ts';

const decoder = new TextDecoder();

export function cellAt(col: Column, row: number): Cell {
  if (col.validity !== null && col.validity[row] === 0) return null;
  switch (col.kind) {
    case 'int32': return col.values[row];
    case 'float64': return col.values[row];
    case 'utf8': return decoder.decode(col.bytes.subarray(col.offsets[row], col.offsets[row + 1]));
  }
}

export function compare(a: Cell, b: Cell): number {
  if (a === null || b === null) throw new Error('compare() must not receive null');
  if (typeof a === 'number' && typeof b === 'number') return a < b ? -1 : a > b ? 1 : 0;
  if (typeof a === 'string' && typeof b === 'string') return a < b ? -1 : a > b ? 1 : 0;
  throw new TypeError(`cannot compare ${typeof a} with ${typeof b}`);
}

export function testPredicate(lhs: Cell, op: PredicateOp, rhs: Cell): boolean {
  if (lhs === null) return false; // lhs unknown
  if (rhs === null) return op === 'ne'; // rhs unknown: `lhs <> NULL` is true in comparisons
  switch (op) {
    case 'eq': return lhs === rhs;
    case 'ne': return lhs !== rhs;
    case 'lt': return compare(lhs, rhs) < 0;
    case 'le': return compare(lhs, rhs) <= 0;
    case 'gt': return compare(lhs, rhs) > 0;
    case 'ge': return compare(lhs, rhs) >= 0;
  }
}

export const utf8Decode = (bytes: Uint8Array): string => decoder.decode(bytes);
export const utf8Encode = (s: string): Uint8Array => new TextEncoder().encode(s);
