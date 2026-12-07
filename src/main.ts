// Demo: runs the same query over a dense-hit and a sparse-hit input, prints
// the per-shard trace, the bitmap/dense decision, and a line-by-line oracle
// check. Also exercises the real worker pool.

import { InMemoryScanner } from './scanner.ts';
import { executeQuery } from './execute.ts';
import { oracleAggregate, reconcileAggregates } from './verify.ts';
import { WorkerPool } from './worker-pool.ts';
import { filterBatch } from './filter.ts';
import { density, normalizeSelection, selectedCount } from './selection.ts';
import type { Cell, Predicate, Query } from './types.ts';

const aggs: Query['aggs'] = [
  { op: 'count', column: null, alias: 'n' },
  { op: 'sum', column: 'v', alias: 's' },
  { op: 'avg', column: 'v', alias: 'avg_v' },
  { op: 'min', column: 'v', alias: 'min_v' },
];

function makeRows(n: number, mode: 'dense' | 'sparse'): Cell[][] {
  const rows: Cell[][] = [];
  for (let i = 0; i < n; i++) {
    if (mode === 'dense') {
      rows.push([i, i % 10 === 0 ? null : `g${i % 4}`, i === 3 ? null : i]);
    } else {
      rows.push([i, i % 50 === 0 ? 'hot' : `g${i % 4}`, i]);
    }
  }
  return rows;
}

async function run(label: string, mode: 'dense' | 'sparse', filter: Predicate[], pool: WorkerPool) {
  const n = 400;
  const rows = makeRows(n, mode);
  const scanner = InMemoryScanner.fromData(['id', 'g', 'v'], rows, 120);
  const query: Query = { filter, groupBy: ['g'], aggs };

  const exec = await executeQuery(scanner, query, { splitRows: 40, maxParts: 4 }, pool);
  const ref = await executeQuery(scanner, query, { splitRows: 40, maxParts: 4 }, null);
  const oracle = oracleAggregate([...scanner.batches()], query);
  const problems = reconcileAggregates(oracle, ref.result);
  const threadedMatch = JSON.stringify(exec.result.values) === JSON.stringify(ref.result.values);

  console.log(`\n=== ${label} ===`);
  console.log(`rows scanned=${exec.rowsScanned} selected=${exec.rowsSelected} shards=${exec.shardsCreated}`);
  for (const batch of scanner.batches()) {
    const sel = filterBatch(batch, query.filter);
    const d = density(sel);
    const decision = normalizeSelection(sel).kind === 'dense' ? 'compact -> dense' : 'keep bitmap';
    console.log(
      `batch ${batch.id} rows=${batch.rowCount} hits=${selectedCount(sel)} density=${(d * 100).toFixed(0)}% -> ${decision}`,
    );
  }
  console.log('shard trace (first 6):');
  for (const t of exec.result.trace.slice(0, 6)) {
    console.log(
      `  ${t.batchId} offset=${t.parentOffset} rows=${t.rowCount} ` +
        `filterTask=${t.filterTaskId} aggTask=${t.aggregateTaskId} selected=${t.shardSelected}`,
    );
  }
  console.log('groups:', JSON.stringify(exec.result.keys.map((k, i) => [k, exec.result.values[i]])));
  console.log(`oracle diff: ${problems.length === 0 ? 'OK (row by row)' : problems.join('; ')}`);
  console.log(`threaded == reference: ${threadedMatch}`);
  if (problems.length || !threadedMatch) process.exitCode = 1;
}

const pool = new WorkerPool(4);
try {
  await run('dense hits (all rows pass filter)', 'dense', [], pool);
  await run('sparse hits (few rows pass filter)', 'sparse',
    [{ column: 'g', op: 'eq', value: 'hot' }], pool);
} finally {
  await pool.close();
}
