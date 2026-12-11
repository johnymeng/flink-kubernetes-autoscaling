# QuickMRC sampling and histogram-bin sensitivity

## Plots and scope

- [One physical cache shard](quickmrc-sensitivity-1-shards.png)
- [64 physical cache shards](quickmrc-sensitivity-64-shards.png)
- [All scores](scores.json), [common scored cells](common-cells.csv),
  [artifact provenance](provenance.json)

Both plots replay the **post-fix QuickMRC implementation at `57f48ab1`**
on the saved historical local Q8 trace, not on a new Azure run. They use
the same five nominal sampling rates and effective whole-cache histogram
bin widths 1, 2, 4 and 8 MiB. Left: error against sampling rate, one line
per width. Right: error against width, one line per selected sampling
rate. The right panel is the requested QuickMRC analogue.

The QuickMRC native setting is in units of 4096 bytes **per physical cache
shard**. The post-fix exporter maps bin upper bounds to whole-cache sizes.
For a 1/2/4/8 MiB whole-cache bin, the native setting was
256/512/1024/2048 with one shard and 4/8/16/32 with 64 shards. These are
controlled settings, not the 64-shard live Azure run's previous
256-unit setting. QuickMRC's recency buckets are themselves approximate;
histogram width is not a guarantee of effective estimator resolution.

## Scoring and coverage

The reference grid has 11 capacities from 8 MiB to 512 MiB, including
the historical physical cache capacity of 111,848,106 bytes (~106.7 MiB),
over eight 10-second windows: 88 candidate window/capacity cells. To prevent
varying coverage from changing the scored population, **all 40 conditions
use the exact same 17 cells** supported by every condition across both
shard configurations. These cells represent seven of the eight windows; the
eighth had no universally supported point on the declared grid. Every cell
has equal weight. The explicit list is `common-cells.csv`.

Consequently, the displayed number is **selection-limited subset MAE**,
not full-MRC MAE. These 17 cells are not randomly selected, omit 71 of 88
candidate cells, and include unequal numbers of capacity points per window.
Unsupported points are not treated as zero or extrapolated. Results may
change substantially with another grid or when missing support is repaired.
The same cells are used within and across both figures, although the
reference caches use different shard counts in the two figures.

At 1% sampling, for example, subset MAE for 1/2/4/8 MiB bins is
3.30/3.30/3.31/4.92 percentage points with one shard, and
29.78/29.78/29.78/36.13 points with 64 shards. The overlap among the
1/2/4 MiB lines is real on these selected cells, not a missing line.
QuickMRC's per-shard sampler is deterministic here; no seed range or
confidence interval is inferred from the single trace.

The older SHARDS plot in `outputs/azure-estimator-sensitivity-20261203/`
scores a cumulative full-prefix histogram, a different set of capacity
points and eight sampling seeds. **Do not compare its numeric MAE directly
to these reset-window QuickMRC scores.** A fair overlay requires running
SHARDS and QuickMRC against the same trace windows, same reference cache
contract and same scored cells, with estimator-history differences explicit.

## What “ground truth” means here

The historical input is a **128 MiB size-capped complete-record prefix**
of a local Q8 RocksDB block-cache trace: 1,541,441 total recorded accesses,
of which 525,915 are eligible user Get, MultiGet and iterator data-block
accesses. We replay exactly that filtered sequence, block identity, recorded
charge and insertion/no-insert flag. QuickMRC receives that same restricted
stream; its actual live hook can see other types of cache lookups.

For each candidate capacity, a **separate RocksDB LRU cache instance** with
QuickMRC disabled processes that same sequence. Its observed miss count
divided by its own access count in each scoring window is the empirical
reference miss rate for that simulated cache. Reference instances use
fixed 1 or 64 shard bits matching the selected configuration, independent
capacity state, zero high-priority pool, and no metadata charge. They
retain cache contents through windows while their counters are reset.
Thus “independent” means independent from the QuickMRC estimator and from
other capacities; these instances **share the RocksDB LRU implementation**,
not a separately implemented cache algorithm.

The QuickMRC observation cache has the historical observed capacity of
111,848,106 bytes. After the first five seconds of trace activity, every
10 seconds its histogram and ghost history are reset with the production
native API; its resident cache remains populated. For a scored capacity,
we compare its predicted miss fraction at the nearest lower published bin
boundary to the reference at that capacity. For each retained
window/capacity cell:

    absolute error in percentage points =
        100 × |QuickMRC predicted miss fraction − reference miss fraction|

This is **counterfactual simulated LRU ground truth for this recorded
access population**, not a measurement of actual Azure disk misses, not a
complete application-level miss oracle, and not proof of other workloads.
It omits live pinned handles, metadata and write-buffer charges, other
cache traffic, concurrency effects and any accesses absent from the trace.
The independent 64-shard references hold shard count fixed as capacity
changes; RocksDB's automatic shard selection could change in a real
counterfactual allocation. The trace ends at its size cap.

## Validation and reproduction

All 40 runs reported exactly 1,541,441 records, 525,915 eligible accesses,
eight complete windows and zero timestamp reversals. The analyzer checks
that reference counts and window boundaries are identical across all
bin widths and rates within each shard configuration.

The parameterized replay's synthetic hit/miss, no-fill and warm-cache reset
self-test passed. At native bin 256 units, the one-shard and 64-shard 1%
outputs were each byte-for-byte identical to the previously rebuilt
post-fix replay output. The reference is still based on the same RocksDB
LRU engine, so these checks do not constitute an independent implementation
or validate unrecorded traffic.

Replay source:
`experiments/shards-comparison/quickmrc_binwidth_replay.cc`;
runner: `run_quickmrc_binwidth_sweep.py`;
plotter: `plot_quickmrc_binwidth_sweep.py`. The runner intentionally refuses
to overwrite its existing provenance/results. No Azure resources were
started for this analysis.
