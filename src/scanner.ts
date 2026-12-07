// Scanner: a batch-at-a-time row source plus an index mapping columns by name.
// The scan phase yields batches; later phases resolve columns via the map. Keeping
// the map explicit means a split child batch (which shares column names) is
// looked up the same way as its parent.

import type { Batch, Column } from './types.ts';

export interface Scanner {
  readonly schema: string[];
  batches(): Iterable<Batch>;
}

export interface ColumnIndex {
  names: string[];
  byName: Map<string, Column>;
}

export function indexColumns(batch: Batch): ColumnIndex {
  const names: string[] = [];
  const byName = new Map<string, Column>();
  for (const col of batch.columns) {
    if (byName.has(col.name)) throw new Error(`duplicate column name: ${col.name} in ${batch.id}`);
    names.push(col.name);
    byName.set(col.name, col);
  }
  return { names, byName };
}

export function lookup(index: ColumnIndex, name: string, batchId: string): Column {
  const col = index.byName.get(name);
  if (!col) throw new Error(`unknown column ${name} referenced by batch ${batchId}`);
  return col;
}

export class InMemoryScanner implements Scanner {
  private readonly batchList: Batch[];

  readonly schema: string[];
  private readonly batchList: Batch[];

  constructor(schema: string[], batches: Batch[]) {
    this.schema = schema;
    this.batchList = batches;
  }

  *batches(): Iterable<Batch> {
    for (const b of this.batchList) yield b;
  }

  static fromData(schema: string[], rows: import('./types.ts').Cell[][], batchSize: number): InMemoryScanner {
    const batches: Batch[] = [];
    if (rows.length === 0) {
      // Never silently drop the schema: emit one empty batch so a query still
      // observes the columns, even though it has zero rows.
      batches.push(buildBatch(rows.slice(0, 0), schema, 'b0'));
      return new InMemoryScanner(schema, batches);
    }
    for (let start = 0; start < rows.length; start += batchSize) {
      const end = Math.min(rows.length, start + batchSize);
      batches.push(buildBatch(rows.slice(start, end), schema, `b${batches.length}`));
    }
    return new InMemoryScanner(schema, batches);
  }
}

// Infer a single column kind per field from the values. Nulls are stored in
// the validity bitmap; a column of all nulls still gets a concrete kind so
// downstream code never has to guess.
export function buildBatch(rows: import('./types.ts').Cell[][], schema: string[], id: string): Batch {
  const n = rows.length;
  const columns = schema.map((name, ci) => buildColumn(name, rows.map((r) => r[ci])));
  return { id, rowCount: n, columns };
}

function buildColumn(name: string, values: import('./types.ts').Cell[]) {
  const n = values.length;
  const firstNonNull = values.find((v) => v !== null);
  if (firstNonNull === undefined) {
    // All-null column: default to int32 with validity all zero.
    const validity = new Uint8Array(n); // all 0 = all null
    return { name, kind: 'int32' as const, length: n, values: new Int32Array(n), validity };
  }
  if (typeof firstNonNull === 'string') {
    const validity = new Uint8Array(n);
    const offsets = new Int32Array(n + 1);
    const encodedParts: Uint8Array[] = [];
    let total = 0;
    for (let i = 0; i < n; i++) {
      const v = values[i];
      offsets[i] = total;
      if (v === null) continue;
      if (typeof v !== 'string') throw new TypeError(`column ${name} mixes string and number`);
      validity[i] = 1;
      const enc = new TextEncoder().encode(v);
      encodedParts.push(enc);
      total += enc.length;
    }
    offsets[n] = total;
    const bytes = new Uint8Array(total);
    let o = 0;
    for (const p of encodedParts) { bytes.set(p, o); o += p.length; }
    return { name, kind: 'utf8' as const, length: n, bytes, offsets, validity };
  }
  const hasFloat = values.some((v) => v !== null && !Number.isInteger(v));
  const validity = new Uint8Array(n);
  if (hasFloat) {
    const vals = new Float64Array(n);
    for (let i = 0; i < n; i++) {
      const v = values[i];
      if (v === null) continue;
      validity[i] = 1;
      vals[i] = v as number;
    }
    return { name, kind: 'float64' as const, length: n, values: vals, validity };
  }
  const vals = new Int32Array(n);
  for (let i = 0; i < n; i++) {
    const v = values[i];
    if (v === null) continue;
    validity[i] = 1;
    vals[i] = v as number;
  }
  return { name, kind: 'int32' as const, length: n, values: vals, validity };
}
