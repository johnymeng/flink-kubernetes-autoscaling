# QuickMRC replay after rebasing onto origin/main

## Revision and preservation

The current `experiment/shards-quickmrc-azure-suite` branch was rebased to
`origin/main` at `57f48ab17bfe067a2e7811e3b13107eb91e4f948`. Its prior
HEAD was `71cbf577cf0b9a2b05a260361f93baa9079e47b6`, an ancestor of main,
so no branch commits were replayed.

The incoming source includes `ae079571` (convert QuickMRC shard-bin upper
bounds to whole-cache capacity), native QuickMRC metadata initialization,
and removal of per-sampled-hit stderr logging. Existing local tracked
changes were reapplied; three conflicts were resolved. In particular, the
existing feasibility guard was combined with main's per-observed-task
capacity conversion, with an additional regression test. Existing
experiment artifacts were not replaced. The pre-rebase tracked diff is
preserved at
`outputs/rebase-preservation-20261204/pre-rebase-tracked.patch`; Git's
`stash@{0}` autostash is also deliberately retained. Other pre-existing
stashes were not touched.

## Reproduced historical-trace data

The native library was freshly rebuilt from rebased source; the exact same
historical Q8 trace, warm-up, 10-second intervals, physical cache size,
nominal sampling rates and reference-cache simulator were used as in the
previous replay. Its SHA-256 is
`e145a915a0cca2decc62d08497cd08de74026ea729141d6b05fd1a1f8bedab74`.
Per-window reference counts were checked identical before and after for
every capacity/rate/shard combination. Settings and other hashes are in
[replay/provenance.json](replay/provenance.json).

[Plot: before/after QuickMRC replay](replay/quickmrc-before-after.png)

| Sampling | 1-shard MAE at 1, 2, 4 MiB, before and after (percentage points) | 64-shard absolute error at 64 MiB, after (percentage points) |
| ---: | ---: | ---: |
| 0.1% | 6.43 | 14.74 |
| 0.5% | 4.42 | 5.49 |
| 1% | 3.81 | 4.45 |
| 3% | 3.38 | 1.67 |
| 10% | 3.65 | 1.18 |

All table entries average the same eight 10-second windows. The 64-shard
column is **one capacity point**, not whole-curve MAE. Before the fix, no
64-shard window published a point as large as 64 MiB; the corrected replay
publishes that point in all eight windows. At 1% and the historical physical
capacity (111,848,106 bytes, or 106.7 MiB), four of eight corrected windows
had a curve long enough to score; their mean error was 4.01 percentage
points, using the nearest lower 1 MiB output point. The old 64-shard output
did not cover this capacity.

**Resolution matters:** for 64 shards with a 256 × 4096-byte shard-local
bin, the first finite-hit upper bound lands at 64 MiB whole-cache capacity.
The padded points below it cannot resolve smaller cache capacities, and in
this trace the resulting 1 MiB and 4 MiB estimates were 100% misses.
Do not treat the 1 MiB reported grid spacing as 1 MiB effective information
or the old 1 MiB error as directly comparable to the new one.

This is **not a new Azure experiment** or a claim of end-to-end deployed
accuracy. It is the saved 128 MiB size-capped historical trace prefix,
525,915 eligible user data-block references, replayed over one physical
cache configuration and eight dependent windows. References are separate
per-capacity LRU instances using the same RocksDB cache engine with
QuickMRC disabled, not a separately implemented LRU. The replay omits
other cache traffic, pinned handles, write-buffer charges and production
concurrency. SHARDS and QuickMRC have not yet been qualified against the
same reference windows. The interrupted Azure trace still needs its
population mismatch investigated before it can establish live accuracy.

## Verification

- Fresh `rocksdbjava` build from rebased source succeeded; no image was
  built or deployed.
- Native replay synthetic checks passed for hits/misses, no-fill and
  warm-cache reset behavior.
- A focused native whole-cache-axis smoke passed **16 cases** spanning
  shard settings 0, 1, 4 and automatic, two bin widths, and independent
  reference capacities 1 and 4 MiB. This is a standalone check patterned
  after the upstream regression, not a claim that the full upstream native
  test suite was executed.
- Java 11 focused autoscaler tests passed **27 tests**:
  `A4STest,MemoryParallelismCurveTest`. Matched-runtime installation
  succeeded first, with tests and japicmp disabled for that install only.
- Java 11 runtime tests passed **13 tests**:
  `A4SAggregatingVertexMetricsHandlerTest,A4SMissRateCurvePublicationTest`.
- The first operator Maven invocation scanned archived experiment XML and
  failed formatting; a retry from the correct operator root then exposed
  stale Flink dependencies. Both failed logs are retained. Installing the
  matching rebased runtime into an isolated Maven repository resolved the
  dependency issue. An initial runtime install also failed japicmp; the
  successful isolated dependency install explicitly skipped that check.
- `git diff --check` passed. The Azure VM remains deallocated; no cluster
  or live workload was run in this task.
