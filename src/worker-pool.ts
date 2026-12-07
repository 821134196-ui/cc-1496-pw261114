// Worker RPC layer. One persistent worker per thread slot. Filter and
// aggregate tasks are distinct messages, so the two phases are scheduled
// independently across workers.

import { Worker } from 'node:worker_threads';
import type { AggSpec, Batch, PartialGroup, Predicate, SerializedSelection } from './types.ts';
import { deserializeSelection, iterate, serializeSelection, selectedCount } from './selection.ts';
import { filterBatch } from './filter.ts';
import { aggregateRows, toPartialGroups } from './aggregator.ts';

export type FilterTask = {
  kind: 'filter';
  taskId: number;
  batch: Batch;
  predicates: Predicate[];
  compact: boolean; // promote dense results to an index array
};

export type AggregateTask = {
  kind: 'aggregate';
  taskId: number;
  batch: Batch;
  selection: SerializedSelection; // shard-local, domain === batch.rowCount
  groupBy: string[];
  aggs: AggSpec[];
};

export type Task = FilterTask | AggregateTask;

export type FilterDone = {
  kind: 'filter';
  taskId: number;
  selection: SerializedSelection;
  selected: number;
  scanned: number;
};

export type AggregateDone = {
  kind: 'aggregate';
  taskId: number;
  groups: PartialGroup[];
  processed: number;
};

export type Done = FilterDone | AggregateDone;

// Replies are enveloped so a task failure comes back on the same channel and
// does not kill the worker (a throw in a message listener would terminate it).
export type Reply =
  | { ok: true; done: Done }
  | { ok: false; taskId: number; error: string };

// The pure kernels used by both workers and the in-process reference path.
export function runFilterTask(task: FilterTask): FilterDone {
  const sel = filterBatch(task.batch, task.predicates, task.compact);
  return {
    kind: 'filter',
    taskId: task.taskId,
    selection: serializeSelection(sel),
    selected: selectedCount(sel),
    scanned: task.batch.rowCount,
  };
}

export function runAggregateTask(task: AggregateTask): AggregateDone {
  const sel = deserializeSelection(task.selection);
  if (sel.domain !== task.batch.rowCount) {
    throw new Error(
      `aggregate task ${task.taskId}: selection domain ${sel.domain} != rowCount ${task.batch.rowCount}`,
    );
  }
  const groups = aggregateRows(task.batch, iterate(sel), task.groupBy, task.aggs);
  return {
    kind: 'aggregate',
    taskId: task.taskId,
    groups: toPartialGroups(groups),
    processed: selectedCount(sel),
  };
}

export class WorkerPool {
  private readonly workers: Worker[];
  private readonly idle: Worker[] = [];
  private readonly waiters: Array<(w: Worker) => void> = [];
  private closed = false;

  readonly size: number;

  constructor(size: number) {
    if (size < 1) throw new Error('pool size must be >= 1');
    this.size = size;
    this.workers = Array.from(
      { length: size },
      () => new Worker(new URL('./worker.ts', import.meta.url)),
    );
    for (const w of this.workers) this.idle.push(w);
  }

  private acquire(): Promise<Worker> {
    const w = this.idle.pop();
    if (w) return Promise.resolve(w);
    return new Promise((resolve) => this.waiters.push(resolve));
  }

  private release(w: Worker): void {
    const waiter = this.waiters.shift();
    if (waiter) waiter(w); else this.idle.push(w);
  }

  dispatch(task: Task): Promise<Done> {
    if (this.closed) return Promise.reject(new Error('pool is closed'));
    return this.acquire().then(
      (w) =>
        new Promise<Done>((resolve, reject) => {
          const onMessage = (msg: Reply) => {
            cleanup();
            if (msg.ok) resolve(msg.done);
            else reject(new Error(`task ${msg.taskId} failed: ${msg.error}`));
          };
          const onError = (err: Error) => { cleanup(); reject(err); };
          const onExit = (code: number) => {
            cleanup();
            reject(new Error(`worker exited with code ${code} while running task ${task.taskId}`));
          };
          const cleanup = () => {
            w.off('message', onMessage);
            w.off('error', onError);
            w.off('exit', onExit);
          };
          w.on('message', onMessage);
          w.on('error', onError);
          w.on('exit', onExit);
          w.postMessage(task);
        }).finally(() => this.release(w)),
    );
  }

  async runAll(tasks: Task[]): Promise<Done[]> {
    return Promise.all(tasks.map((t) => this.dispatch(t)));
  }

  async close(): Promise<void> {
    this.closed = true;
    await Promise.all(this.workers.map((w) => w.terminate()));
  }
}
