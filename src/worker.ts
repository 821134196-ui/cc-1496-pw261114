// Worker entry point. Runs the same kernel functions as the in-process path
// and replies with an envelope so a failing task cannot take the worker down.

import { parentPort } from 'node:worker_threads';
import type { Task, Reply } from './worker-pool.ts';
import { runFilterTask, runAggregateTask } from './worker-pool.ts';

if (parentPort === null) throw new Error('worker.ts must be started as a worker');
const port = parentPort;

port.on('message', (task: Task) => {
  let reply: Reply;
  try {
    const done = task.kind === 'filter' ? runFilterTask(task) : runAggregateTask(task);
    reply = { ok: true, done };
  } catch (err) {
    reply = { ok: false, taskId: task.taskId, error: err instanceof Error ? err.message : String(err) };
  }
  port.postMessage(reply);
});
