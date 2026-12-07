// Executor: scan -> split -> parallel filter -> parallel aggregate -> merge.
//
// Filter and aggregate tasks are separate streams, so the two phases can use
// different workers concurrently. Oversized batches are split; each shard gets
// a selection remapped into shard-local coordinates. The parent selection is
// never reused, which is what keeps empty columns, empty batches and duplicate
// keys correct. Threaded and reference modes run the same kernels, so their
// per-shard results can be compared row by row.

import type { AggSpec, Batch, Cell, KeyValue, PartialGroup, Query, SerializedSelection } from './types.ts';
import type { Scanner } from './scanner.ts';
import { indexColumns } from './scanner.ts';
import { makeShards, type Shard } from './split.ts';
import {
  BitmapSelection,
  deserializeSelection,
  serializeSelection,
  type Selection,
} from './selection.ts';
import { filterBatch } from './filter.ts';
import { density, DENSE_PROMOTE_DENSITY } from './selection.ts';
import { finalizeValue, fromPartialGroups, mergeGroupMaps, type GroupEntry } from './aggregator.ts';
import type { AggregateDone, AggregateTask, FilterDone, FilterTask, WorkerPool } from './worker-pool.ts';
import { runAggregateTask, runFilterTask } from './worker-pool.ts';

export interface ExecOptions {
  readonly splitRows: number; // a batch with more rows than this may be split
  readonly maxParts: number; // cap on shards per batch
}

export interface ShardTrace {
  readonly batchId: string;
  readonly childIndex: number;
  readonly parentOffset: number;
  readonly rowCount: number;
  readonly filterTaskId: number;
  readonly aggregateTaskId: number;
  readonly shardSelected: number;
  readonly groups: PartialGroup[];
}

export interface QueryResult {
  readonly keys: KeyValue[][];
  readonly values: Cell[][];
  readonly aggs: AggSpec[];
  readonly trace: ShardTrace[];
}

export interface Execution {
  readonly result: QueryResult;
  readonly batchesScanned: number;
  readonly shardsCreated: number;
  readonly rowsScanned: number;
  readonly rowsSelected: number;
}

export function partsFor(rows: number, opts: ExecOptions): number {
  if (rows === 0) return 1;
  const byRows = Math.ceil(rows / opts.splitRows);
  return Math.max(1, Math.min(opts.maxParts, byRows));
}

function validateQuery(query: Query, batch: Batch): void {
  const index = indexColumns(batch);
  for (const g of query.groupBy) {
    if (!index.byName.has(g)) throw new Error(`unknown group column ${g} in ${batch.id}`);
  }
  for (const a of query.aggs) {
    if (a.column !== null && !index.byName.has(a.column)) {
      throw new Error(`unknown aggregate column ${a.column} in ${batch.id}`);
    }
  }
  for (const p of query.filter) {
    if (!index.byName.has(p.column)) throw new Error(`unknown filter column ${p.column} in ${batch.id}`);
  }
}

export async function executeQuery(
  scanner: Scanner,
  query: Query,
  opts: ExecOptions,
  pool: WorkerPool | null,
): Promise<Execution> {
  let nextTaskId = 0;
  const trace: ShardTrace[] = [];
  const merged = new Map<string, GroupEntry>();
  let rowsScanned = 0;
  let rowsSelected = 0;
  let batchesScanned = 0;
  let shardsCreated = 0;

  for (const batch of scanner.batches()) {
    batchesScanned++;
    rowsScanned += batch.rowCount;
    validateQuery(query, batch);

    // Derive the parent selection once, then split it into shard-local pieces.
    const parentSelection = filterBatch(batch, query.filter);
    const shards = makeShards(batch, parentSelection, partsFor(batch.rowCount, opts));
    shardsCreated += shards.length;

    // Compaction policy decision is made here, per shard, and passed to the
    // worker. Oversized/dense shards materialize indices; sparse ones keep a
    // bitmap. The parent's density is only a hint; each shard decides for its
    // own domain so a split cannot inherit the wrong representation.
    const filterTasks: FilterTask[] = shards.map((s) => ({
      kind: 'filter',
      taskId: nextTaskId++,
      batch: s.batch,
      predicates: query.filter,
      compact: density(s.selection) >= DENSE_PROMOTE_DENSITY,
    }));

    // Threaded: fan the filter tasks out to workers. Reference: same kernel
    // in-process. Both must produce the same shard-local selection.
    const filterDone = await runTasks(filterTasks, pool, (t) => runFilterTask(t));

    const aggTasks: AggregateTask[] = [];
    for (let i = 0; i < shards.length; i++) {
      const shard = shards[i];
      const done = filterDone[i];
      if (done.taskId !== filterTasks[i].taskId) {
        throw new Error(`filter reply out of order: ${done.taskId} vs ${filterTasks[i].taskId}`);
      }
      const expected = serializeSelection(shard.selection);
      if (!selectionsEqual(expected, done.selection)) {
        throw new Error(
          `shard selection mismatch for ${shard.batch.id} (parent offset ${shard.parentOffset})`,
        );
      }
      rowsSelected += done.selected;
      aggTasks.push({
        kind: 'aggregate',
        taskId: nextTaskId++,
        batch: shard.batch,
        selection: done.selection,
        groupBy: query.groupBy,
        aggs: query.aggs,
      });
    }

    const aggDone = await runTasks(aggTasks, pool, (t) => runAggregateTask(t));

    for (let i = 0; i < shards.length; i++) {
      const shard = shards[i];
      const done = aggDone[i];
      if (done.processed !== filterDone[i].selected) {
        throw new Error(
          `aggregate processed ${done.processed} rows, filter selected ${filterDone[i].selected}`,
        );
      }
      trace.push({
        batchId: shard.batch.id,
        childIndex: shard.childIndex,
        parentOffset: shard.parentOffset,
        rowCount: shard.batch.rowCount,
        filterTaskId: filterTasks[i].taskId,
        aggregateTaskId: aggTasks[i].taskId,
        shardSelected: done.processed,
        groups: done.groups,
      });
      // Merge this shard's partial groups into the running total.
      mergeGroupMaps(merged, fromPartialGroups(done.groups));
    }
  }

  const aggs = query.aggs;
  const keys: KeyValue[][] = [];
  const values: Cell[][] = [];
  for (const g of merged.values()) {
    keys.push(g.keys);
    values.push(aggs.map((spec, i) => finalizeValue(spec, g.states[i])));
  }

  return {
    result: { keys, values, aggs, trace },
    batchesScanned,
    shardsCreated,
    rowsScanned,
    rowsSelected,
  };
}

async function runTasks<T extends FilterTask | AggregateTask>(
  tasks: T[],
  pool: WorkerPool | null,
  runLocal: (t: T) => FilterDone | AggregateDone,
): Promise<Array<FilterDone | AggregateDone>> {
  if (pool === null) return tasks.map(runLocal);
  return pool.runAll(tasks);
}

export function selectionsEqual(a: SerializedSelection, b: SerializedSelection): boolean {
  if (a.domain !== b.domain) return false;
  const ba = deserializeSelection(a);
  const bb = deserializeSelection(b);
  const x = ba.kind === 'bitmap' ? ba : denseToBitmap(ba);
  const y = bb.kind === 'bitmap' ? bb : denseToBitmap(bb);
  if (x.words.length !== y.words.length) return false;
  for (let i = 0; i < x.words.length; i++) if (x.words[i] !== y.words[i]) return false;
  return true;
}

function denseToBitmap(sel: Extract<Selection, { kind: 'dense' }>): BitmapSelection {
  const bm = new BitmapSelection(sel.domain);
  for (let k = 0; k < sel.indices.length; k++) bm.set(sel.indices[k]);
  return bm;
}
