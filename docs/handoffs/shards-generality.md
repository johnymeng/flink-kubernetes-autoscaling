# Locality workload and second-query qualification

Prepared locally on 2026-12-03. No cloud resources were changed and no performance or restore result is claimed.

**December 11 update:** The [fixed locality pair](../../outputs/locality-high-20261211212947/RESULT.md)
passed exact output at both cache sizes. At the same 3,000 records/s offer,
the larger applied cache reduced the expanded phase's miss fraction and busy
time per record. Both [restore controls](../../outputs/locality-transition-qu-20261211215017/RESULT.md)
passed. In the [adaptive pilot](../../outputs/locality-adaptive-qu-20261211223255/RESULT.md)
both estimators preserved output. SHARDS increased memory more substantially,
but the largest actions did not leave time to establish a sustained service
benefit. Q5 remains unqualified. Follow the 600-second cutoff in
[the governing plan](shards-stateful-scaling-plan.md); the older 720-second
examples below must not be run as written.

## Executable controlled workload

`experiments/shards-comparison/generality` contains a standalone Java 11-targeted Flink 1.18.1 API workload. A fixed-parallelism-one checkpointed bounded source emits deterministic `(offset,key)` pairs on an open-loop wall-clock schedule. At a declared offset the accessed key population expands while offered rate remains constant. The keyed process reads and updates a configurable byte-array payload and a persistent per-key count, using stable descriptors and maximum parallelism 128. Source, state operator and sink use separate slot-sharing groups and stable UIDs. A checkpoint-rolled file sink emits `offset<TAB>key<TAB>count`.

For the read-mostly locality qualification, use `--access cache`. This mode preloads
the expanded key population, then reads first from the hot population and then from
the expanded population at the same offered rate. Reads update the count but leave
the payload untouched. Each read verifies the preloaded payload's length and key-bound
CRC32C; missing state fails the job instead of being regenerated. The independent
oracle verifies every output offset, key, and count separately. Analyze the two
read phases separately from preload, boundary warm-up, and final drain. Check actual
cache capacity, not just the managed-memory reservation, and require both a cache
response and a service response before moving on to restore and adaptive trials.

The default payload is 4096 bytes, initially 64 keys, expanding to 4096 keys: nominal payload populations are 256 KiB and 16 MiB. Those are logical values, not measured cache or RSS requirements. Byte content changes pseudorandomly per event to avoid all-zero compression dominating the size. This is a read/write workload with compaction cost, not an isolated read-only cache test. Tune workload intensity only through declared identical parameters across arms; do not infer memory pressure until SST/cache/flush measurements confirm it.

Build and local oracle tests:

```bash
mvn -B -ntp -f experiments/shards-comparison/generality/pom.xml package
python3 -m unittest discover -s experiments/shards-comparison/generality -p test_oracle.py -v
```

The build passed on host JDK 25 targeting Java 11; two Python tests passed (known phase/count sequence, duplicate/missing outputs and pending-file rejection). Maven did not execute Java runtime tests. Compile/API compatibility is not deployed Java 11 or restore qualification.

Submit the built `target/LocalityWorkload.jar` using the matching runtime and explicit checkpoint configuration, RocksDB backend, shared run-owned durable output location, and these example arguments:

```text
--rate 1000 --seconds 120 --phase-seconds 60
--hot-keys 64 --expanded-keys 4096 --value-bytes 4096
--parallelism 1 --release-epoch-ms <future-UTC-ms>
--output-path <fresh-durable-run-path>
```

This two-minute schedule is a functional-smoke candidate, not the calibrated 12-minute adaptive protocol. For the latter use calibrated rate and `--seconds 720 --phase-seconds 240`. The source rejects a changed plan/release timestamp on restore; keep source and sink parallelisms fixed. Only the keyed-state operator is a scaling target. The maximum parallelism must remain 128 across recovery.

Verify a downloaded output tree with the independent Python oracle:

```bash
python3 experiments/shards-comparison/generality/oracle.py \
  --rate 1000 --seconds 120 --phase-seconds 60 \
  --hot-keys 64 --expanded-keys 4096 --output /path/to/run-output
```

The oracle reconstructs per-key logical counts from offsets without executing Flink. It compares a multiset of all final `part-*` rows, detects duplicate replay/missing outputs and rejects pending/in-progress sink files. It checks restored count state, not byte-for-byte payload state or arbitrary sink commit receipts. Preserve checkpoint/output lifecycle evidence separately. Output multiset comparison now uses bounded-memory external GNU sort (128 MiB sort buffer); the Python oracle enumerates expected rows into a temporary TSV. The Q5 relational oracle still holds its window/key count map in memory.

Required next qualification: deploy a fixed-parallelism baseline and require complete committed output, then a known state-operator 1→2 transition with pre/post checkpoints and source offset logs matched to the actual restored checkpoint. Record physical cache ownership, payload/SST residency, applied profiles, processing recovery and post-transition output match. StreamingFileSink finalization at bounded finish and target-filesystem commit semantics remain untested in this artifact. Do not count it as a completed generality experiment before those gates pass.

For a no-locality-change control, set `--expanded-keys` equal to `--hot-keys`, retaining the phase boundary and all other parameters. A memory response is then unnecessary unless separately justified by measured demand; keep arrival rate safely sustainable. Apply the same paired ABBA estimator order and cost envelope as the suite protocol.

## Existing Q5 is not yet a qualified second realistic query

Reviewed `sources/benchmarks/nexmark-datastream-benchmarks-from-justin/.../nexmark/Query5.java` and `.../sources/BidSourceFunction.java`.

- Bid source cursor is not checkpointed. Source recovery cannot establish continuous deterministic input.
- Sink discards output, so there is no committed-output oracle.
- The implemented query counts bids per auction over 60-minute windows sliding every minute. It does not implement the complete hot-auction maximum selection commonly associated with Nexmark Q5. Label the implementation precisely.
- `CountBids` stores auction ID as a mutable function field rather than in the accumulator; parallel keys/windows make that field unsuitable as a correctness identity. Repair the accumulator/output key contract before relying on it.
- Short wall-clock runs with the current event-time/watermark behavior have no validated window-completion oracle.

A trustworthy port needs a bounded checkpointed bid source, stable UIDs/state, explicit event timestamps/watermarks/window horizon, an accumulator carrying correct key identity, committed sink and independent sliding-window relational oracle. Changing window duration must be labeled as a workload variant. This exceeds a minimal safe reuse of the current source and has deliberately not been presented as executable second-query qualification. Q8 plus the synthetic locality workload currently provide one realistic query and one controlled workload; a second realistic query remains outstanding.

## Implemented second-query variant

A bounded `a4s.generality.Query5Variant` is now included in the same `LocalityWorkload.jar`. It implements the repository Q5's per-auction sliding bid counts with explicit **20-second windows and 5-second slides**, rather than 60-minute/1-minute windows. It uses deterministic bid identities `(sequence, auction=sequence mod auction_count)` instead of Nexmark's random bid generator. This is a declared Q5 count variant, not the complete canonical hot-auction maximum query or a source-identical reproduction of legacy Q5.

The implementation reuses the checkpointed single-partition source, fixed logical event timestamps independent of wall-clock release/recovery, explicit stable UIDs and separate source/state/sink groups. The aggregate contains only counts; the keyed window context supplies auction identity, removing the mutable shared auction-field defect. A checkpoint-rolled sink commits `window_start_ms<TAB>window_end_ms<TAB>auction<TAB>count`. Source identity rejects changed rate/duration/key population/release on restore. Keep window/slide/max-parallelism unchanged across restore as part of the external manifest identity contract; Flink source state itself does not validate window settings.

Build uses the preceding Maven command; submit **explicit main class** `a4s.generality.Query5Variant` with:

```text
--rate 1000 --seconds 120 --auctions 4096
--window-seconds 20 --slide-seconds 5 --parallelism 1
--release-epoch-ms <future-UTC-ms> --output-path <fresh-durable-run-path>
```

Independent oracle and tests:

```bash
python3 experiments/shards-comparison/generality/q5_oracle.py \
  --rate 1000 --seconds 120 --auctions 4096 \
  --window-seconds 20 --slide-seconds 5 --output /path/to/run-output
python3 -m unittest discover -s experiments/shards-comparison/generality -p 'test_*.py' -v
```

The oracle enumerates each deterministic bid's half-open event-time windows independently of Flink, including negative-start windows near logical time zero. Three additional tests check exact boundary/key results, total multiplicity across overlapping windows, and a low→high rate-step boundary. All five generality Python tests pass, and Maven package with both Java mains passes. No Java runtime/restore test was executed. The source is bounded, so final windows require terminal watermark propagation and sink finish/commit; these remain live gate conditions, not assumed evidence.

This completes local implementation of a second stateful query variant, not its Azure qualification. First require a fixed-parallelism full-output match, then the controlled 1→2 gate with restored offsets, correct window output and completed post-scale checkpoint. The variant also supports `--high-rate` and `--step-seconds` (defaults preserve constant rate). For a demand step pass, for example, `--seconds 720 --step-seconds 240 --rate <calibrated-low> --high-rate <calibrated-high>` to both workload and oracle. The source follows wall-clock deadlines at the declared per-phase rate; logical event-time reconstruction uses the same phase durations independently in the Python oracle. Both rates and phase boundary are included in checkpoint source identity. This enables a demand-step second-query block after live qualification. Recalibrate physical capacity with its output and sliding-window fanout rather than importing Q8 rates.

## Frozen runner and Azure execution commands

`generality/run_generality.py` is the executable fixed/forced/adaptive runner. It never starts or deallocates the VM. Only the parent cloud owner may launch it, serially with all other trials, after recording the budget/cutoff. It creates a root helper on the selected node, refuses a nonempty run-owned hostPath, copies the workload JAR, validates the complete running graph, zero source output, checkpoint and independently applied profiles, then creates the source release file. The Java source remains gated if startup fails.

Adaptive manifests exclude/exempt source and sink using their stable UID hashes **before deployment**. The runner then discovers live REST IDs and verifies an exact match before release, avoiding a configuration patch/redeployment during startup. Only the keyed state vertex can scale, capped at two; source/sink remain one. Q5 source and timestamp assignment are now chained to keep all three vertex profiles independently preservable. The shared `--memory-base-mb 128` is an **uncalibrated common additive reserve**, not a proven cache/write-buffer conversion or policy guarantee. Report its effect; do not call it an evidence-calibrated optimum.

The gated workload now emits a final maximum watermark and remains checkpointable for 45 seconds after sealed input, allowing Q5's last event-time windows and legacy StreamingFileSink parts to pass through completed checkpoints. This is a separate workload-artifact behavior, not an inference about Q8. `close()` alone does not commit legacy sink parts. The runner still requires FINISHED, rejects pending/in-progress files and matches the full independent output oracle. FINISHED is sampled before Justin requirements, whose endpoint can fail once the execution graph becomes terminal. Source offset snapshots/restores include checkpoint IDs; forced/adaptive resource changes require post-change checkpoint evidence and matching restore receipts. Full service recovery/latency interpretation still uses raw metrics and logs rather than the correctness pass flag alone.

Current matching-image/environment arguments, from the existing Azure control protocol (recheck before use):

```bash
gen_common=(
  --kubeconfig /home/jzhang/.kube/a4s-azure-smoke-20261202.yaml
  --context default --namespace a4s-smoke --node a4s-k3s-smoke
  --image localhost/a4s-q8-isolated:20261203
  --helper-image localhost/a4s-q8-isolated:20261203
  --managed-memory 1024m --startup-seconds 180
)
gen_runner=experiments/shards-comparison/generality/run_generality.py
gen_results=outputs/azure-shards-quickmrc-suite-20261203
```

First fixed controls (run `--dry-run` versions before live execution, with distinct output paths):

```bash
python3 "$gen_runner" "${gen_common[@]}" --workload locality --mode fixed \
  --estimator shards --rate 100 --seconds 60 --phase-seconds 30 \
  --run-id locality-fixed-shards-01 --timeout-seconds 360 \
  --output-dir "$gen_results/locality-fixed-shards-01"
python3 "$gen_runner" "${gen_common[@]}" --workload q5 --mode fixed \
  --estimator shards --rate 100 --high-rate 100 --seconds 60 --phase-seconds 30 \
  --run-id q5-fixed-shards-01 --timeout-seconds 360 \
  --output-dir "$gen_results/q5-fixed-shards-01"
```

Then forced controls for each workload/estimator (change run ID and output path for every invocation):

```bash
python3 "$gen_runner" "${gen_common[@]}" --workload q5 --mode transition \
  --estimator shards --rate 100 --high-rate 100 --seconds 120 --phase-seconds 60 \
  --force-after 45 --run-id q5-transition-shards-01 --timeout-seconds 480 \
  --output-dir "$gen_results/q5-transition-shards-01"
python3 "$gen_runner" "${gen_common[@]}" --workload locality --mode transition \
  --estimator shards --rate 100 --seconds 120 --phase-seconds 60 --force-after 45 \
  --run-id locality-transition-shards-01 --timeout-seconds 480 \
  --output-dir "$gen_results/locality-transition-shards-01"
```

Repeat both controls with `--estimator quickmrc` and fresh IDs. An unavailable MRC does not invalidate a fixed/forced mechanism test, but must be reported.

After controls pass, calibrate each workload using `--mode fixed --parallelism 1` and `2` at declared offered rates. Select sustainable low/high rates from those measurements; do not reuse Q8 capacity or force Q5's compact count state to manufacture cache pressure. If Q5 provides no useful MRC/physical capacity gap, retain and report that limitation.

Adaptive templates (replace rate symbols with the calibrated numeric values; `--estimator` and run IDs follow QuickMRC-1, SHARDS-1, SHARDS-2, QuickMRC-2):

```bash
python3 "$gen_runner" "${gen_common[@]}" --workload q5 --mode adaptive \
  --estimator quickmrc --rate "$q5_low" --high-rate "$q5_high" \
  --seconds 720 --phase-seconds 240 --memory-base-mb 128 \
  --run-id q5-adaptive-quickmrc-01 --timeout-seconds 1080 \
  --output-dir "$gen_results/q5-adaptive-quickmrc-01"
python3 "$gen_runner" "${gen_common[@]}" --workload locality --mode adaptive \
  --estimator quickmrc --rate "$locality_rate" --hot-keys 64 --expanded-keys 4096 \
  --seconds 720 --phase-seconds 240 --memory-base-mb 128 \
  --run-id locality-adaptive-quickmrc-01 --timeout-seconds 1080 \
  --output-dir "$gen_results/locality-adaptive-quickmrc-01"
python3 "$gen_runner" "${gen_common[@]}" --workload locality --mode adaptive \
  --estimator quickmrc --rate "$locality_low" --hot-keys 64 --expanded-keys 64 \
  --seconds 480 --phase-seconds 240 --memory-base-mb 128 \
  --run-id locality-noscale-quickmrc-01 --timeout-seconds 840 \
  --output-dir "$gen_results/locality-noscale-quickmrc-01"
```

These commands are prepared, not launched here. Trial cutoffs include startup, sealed input and checkpoint grace/drain; parent budget watchdog must include collection and cleanup too. A failed/unavailable curve or absent policy action is retained as an outcome. `result.json.passed` means observed correctness/gates, not proof of estimator superiority or sufficient sustained service. Archive source snapshot, artifact hashes, raw samples, applied profile changes, final output and checkpoint receipts.

The driver also follows each discovered TaskManager pod's complete logs continuously into `taskmanager-stream-<pod-uid>.log`, including replacement pods, and uses those preserved streams for restore receipts even when terminal pods disappear. A failed follower is retried while its pod runs. Final collection remains a supplement; it is not the sole source-offset record. Log-follower deployment behavior still requires the first Azure control to validate permissions and timing.

## Explicit canceled-writer temporary qualification

Default verification remains strict: any temporary/pending file fails. `run_generality.py --allow-terminal-orphans` opts into the same explicit terminal-orphan qualification contract as Q8. It does **not** commit, rename, delete, or count temporary rows as output. Cancellation can leave unreferenced legacy StreamingFileSink temporary files even after correct restore and final commit; see the Q8 correctness handoff's source references for that lifecycle behavior.

Opt-in qualification requires FINISHED job state, every vertex and all its tasks FINISHED (therefore no active writers), exact final committed rows matching the independent oracle, and source-restore receipts matching the actual restored checkpoint. If no restoration was observed, that scope is recorded explicitly rather than fabricating a receipt. Every temporary file is parsed completely: each row's multiplicity must be covered by that same row's multiplicity in the committed final output. Uncovered rows, extra copies within a temporary file, malformed/partial rows, active writers or unverified restore all fail. Preserve every temporary file, size and SHA-256 in evidence. Qualified temporary files remain separate from committed parts in `result.json`.

Generality uses a local generic-column adaptation of Q8's bounded-memory verifier, `generality/output_verify.py` (three columns locality, four Q5). Ten tests pass, covering default-strict behavior, opt-in covered artifacts, uncovered/duplicate/partial temp rejection, wrong checkpoint offsets, writer status and manifest metric settings. Java/JAR is unchanged by this verifier-only update.

Direct RocksDB metrics now match Q8: block-cache capacity/usage/hit/miss, all/active memtables, SST size, bytes read/written, active/pending flushes. The collector records those metrics alongside applied profiles and attempts; cache capacity is measured directly rather than inferred from managed-memory reservation. Add `--allow-terminal-orphans` to a trial command only when selecting this declared contract before the run; retain strict trials and their failures as evidence.
