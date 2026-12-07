# Mini columnar engine

A small columnar query engine in TypeScript (run directly by Node 24 with
`--experimental-strip-types`). Filtering and aggregation are split into
separate task streams that can run on different worker threads. Oversized
batches are cut into shards, and the **parent selection is never reused on a
shard**: each shard gets a freshly remapped, shard-local selection. Empty
columns, zero-row batches, and duplicate group keys are all handled explicitly.

## Layout

| file | role |
| --- | --- |
| `src/types.ts` | columns, batches, predicates, aggregate specs, wire types |
| `src/eval.ts` | cell access, three-valued predicate logic |
| `src/selection.ts` | bitmap vs dense selection, density policy, (de)serialization |
| `src/filter.ts` | predicate pushdown onto a batch → bitmap |
| `src/split.ts` | batch slicing + **selection re-indexing** per shard |
| `src/scanner.ts` | batch source + column index map (name → column) |
| `src/aggregator.ts` | per-group aggregation, associative state merge, key encoding |
| `src/execute.ts` | plan scan → split → parallel filter → parallel aggregate → merge |
| `src/worker-pool.ts` | worker RPC; the same kernels are used in-process for reference runs |
| `src/worker.ts` | worker entry point |
| `src/verify.ts` | independent row-by-row oracle and per-shard checkers |
| `src/main.ts` | demo over dense-hit and sparse-hit inputs |

## Key invariants

1. **Domain-scoped selections.** A selection records the number of rows it was
   built over. `BitmapSelection.and` throws on a domain mismatch, and splitting
   rejects a parent selection that does not cover the shard range.
2. **No parent-coordinate bleed.** `makeShards` remaps each parent hit
   `p` to `p - parentOffset` for the shard covering `[parentOffset, +rows)`.
   The executor re-filters each shard and asserts the worker's selection equals
   the remapped one bit for bit.
3. **Compaction policy.** After filtering, a selection denser than
   `DENSE_PROMOTE_DENSITY` (50%) is materialized as a sorted dense index array;
   sparser result sets stay as bitmaps. The demo prints the decision per batch.
4. **Associative aggregation.** `min`/`max` merge by bounding, `sum` accumulates,
   `avg` keeps `sum`+`count` until finalize, so shard order never changes the
   result. Duplicate keys are deliberately collapsed in the group map; null
   values are skipped by value aggregates but counted by `count(*)`.

## Run

```sh
node src/main.ts          # demo (spawns 4 workers)
npm test                  # node --test test/*.test.ts
```

Tests cover bitmap/dense round-trips, re-indexing under unaligned offsets,
empty and all-null batches, duplicate keys, threaded-vs-reference equality,
and per-shard diffs against an independent oracle.
