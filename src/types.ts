// Core value / column / query types shared by engine and workers.

export type ColumnKind = 'int32' | 'float64' | 'utf8';

interface ColumnBase {
  readonly name: string;
  readonly length: number;
  readonly validity: Uint8Array | null; // 1 valid / 0 null; null = all valid
}

export interface IntColumn extends ColumnBase { readonly kind: 'int32'; readonly values: Int32Array }
export interface FloatColumn extends ColumnBase { readonly kind: 'float64'; readonly values: Float64Array }
export interface Utf8Column extends ColumnBase {
  readonly kind: 'utf8';
  readonly bytes: Uint8Array;
  readonly offsets: Int32Array; // length + 1
}
export type Column = IntColumn | FloatColumn | Utf8Column;

export type Cell = number | string | null;
export type KeyValue = Cell;

export interface Batch {
  readonly id: string;
  readonly rowCount: number;
  readonly columns: Column[];
}

export type PredicateOp = 'eq' | 'ne' | 'lt' | 'le' | 'gt' | 'ge';

export interface Predicate {
  readonly column: string;
  readonly op: PredicateOp;
  readonly value: Cell;
}

export interface Query {
  readonly groupBy: string[];
  readonly aggs: AggSpec[];
  readonly filter: Predicate[]; // implicit AND; empty = all rows
}

export type AggOp = 'count' | 'sum' | 'min' | 'max' | 'avg';

export interface AggSpec {
  readonly op: AggOp;
  readonly column: string | null; // null = count(*)
  readonly alias: string;
}

// Per-aggregate accumulator. Deliberately nullable min/max so an aggregate
// over an all-null or empty selection is distinguishable from zero.
export interface AggState {
  count: number;
  sum: number;
  min: KeyValue;
  max: KeyValue;
}

export interface PartialGroup {
  readonly keys: KeyValue[];
  readonly states: AggState[];
}

export type SerializedSelection =
  | { kind: 'dense'; domain: number; indices: Int32Array }
  | { kind: 'bitmap'; domain: number; words: Uint32Array };

export const newAggState = (): AggState => ({ count: 0, sum: 0, min: null, max: null });
