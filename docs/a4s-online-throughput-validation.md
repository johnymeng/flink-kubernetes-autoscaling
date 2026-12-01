# Online throughput validation

The Azure Q8 run `q8-azure-cost-20261130041419` exposes the difference between service capacity and realized join input. At P6 and 192 MiB managed per slot (160 MiB native cache), the instrumented controller estimated 152,009 records/s at full busy time. The six task attempts consumed 93,389/s during the following minute. Those tasks spent 36–41% of elapsed time idle during the stable P6 period. In a separate lab trace, foreground miss latency rose from 0.43 to 5.76 ms at the same P12 allocation. A follow-up fixed-P12 run measured persistently higher SSD queues and read wait on one worker. These observations show how an earlier miss-cost estimate can become stale.

## Placement replay

Identical native counter histories, exact MRCs, recorded horizontal proposals and configuration were supplied to the fit and placement methods from `e7cc095a` and `9d9f35dd`. The recorded 70% utilization target and catch-up work both contribute to required service capacity.

| Azure Q8 run | Requested P | Incoming records/s | Required service records/s | Base allowed miss rate before clamping | Corrected allowed miss rate |
| --- | ---: | ---: | ---: | ---: | ---: |
| `q8-azure-cost-20261130005418` | 1 → 6 | 79,554 | 132,153 | 106.54% | 48.07% |
| `q8-azure-cost-20261130014405` | 6 → 8 | 81,156 | 137,814 | 262.62% | 81.57% |

The base proposed 0.050 and 0.225 MiB managed per slot before the override. The corrected planner evaluated the configured 192 MiB reservation. Both revisions would have applied P6 and P8, respectively, with 192 MiB per slot. Across the historical Q8 and Q20 traces the corrected pooled miss-cost fit reproduced measured busy seconds per record at the pooled miss fraction to floating-point precision.

## Next-minute throughput

Forecasts use aggregate join input records/s, verified across matching attempts at the same allocation. Error is the median absolute percentage difference from the following minute's record-counter deltas. Persistence uses the preceding measured wall rate.

| Historical workload | Disjoint future minutes | Full-busy capacity scored as wall rate | Persistence | Wall forecast |
| --- | ---: | ---: | ---: | ---: |
| Q8 | 34 | 29.01% | 6.08% | 6.53% |
| Q20 | 6 | 101.16% | 39.80% | 9.02% |

The prospective Q20 benchmark `q20-azure-forecast-20261130175149` used Kafka and fixed P2 on Azure Premium SSD v2. The two managed-memory profiles were 12 and 24 MiB per slot (10 and 20 MiB native). The wall estimator was frozen before input release. Both revisions were scored on identical traces. The jobs kept their allocations throughout the trial.

The worker VM had a 145 MB/s sustained limit and a 450 MB/s provisioned data disk. The producer VM had an 85 MB/s limit and a 320 MB/s disk. With 10-second checkpoints, six of ten future minutes reached the predeclared 90% threshold for VM or disk bandwidth or IOPS. Only one of the four remaining minutes met the predeclared model lookback on both TaskManager clocks. For that minute, the original full-busy estimate was 20,278/s, the new wall forecast was 13,022/s and the join consumed 12,333/s.

The checkpoint-light repeat `low-checkpoint-202611301810` used the same two profiles. All ten future minutes passed the 90% bandwidth and IOPS gates on both hosts. VM bandwidth utilization also stayed below 60% of the sustained limit on both hosts throughout the scored windows. The worker recorded 64.9–76.8 MB/s. These observations establish bandwidth and IOPS headroom during scoring. Device latency can still contribute to service time. For the nine of ten future minutes with a qualified native lookback, median absolute error was **73.43%** for full-busy capacity scored as wall throughput, **22.20%** for persistence and **3.92%** for the wall forecast. The forecast equaled persistence in six minutes and improved on it in three. Its largest error was +33.5%. The tenth interval's native clock span fell below 60 seconds. In the 12 MiB arm, measured busy time rose from 63.5 to 123.6 µs/record across two observations. The fitted incremental foreground miss contribution changed from 2.65 to 2.80 µs/record. The larger change occurred in the residual service cost.

A separate storage coefficient would require observations that distinguish an independent device limit from delay already included in measured foreground miss latency. The counts here cover two job runs in the checkpoint-light configuration. They measure forecast accuracy at the observed allocations. A closed-loop comparison is needed to quantify gains from changing resources.

## First-minute throughput after a native resize

The controller records a wall-throughput estimate for the exact requested parallelism and slot profile. The first-minute outcome starts on the first advancing, complete replacement roster with that physical allocation. Independent same-attempt input counters measure processed records, including checkpoint replay. The outage between attempts is measured separately. A recovery update starts its own future minute after the issue and contribution timestamps.

The Azure Q8 comparison used the same runtime image with the cumulative idle and backpressure timer repair. The control and original candidate applied P1 × 160 MiB → P2 × 80 MiB in separate low-offer jobs on Premium SSD v2. Both old joins processed roughly 12,000 records/s with nearly empty upstream queues. The control's last completed checkpoint was 20.7 seconds old at selection. The original candidate's was 199.5 seconds old and predated the input step. Independent old-roster counters place about 230,000 and 2.279 million records, respectively, between checkpoint trigger and selection. The first advancing replacement minute reached 25,336/s and 37,382/s. Both jobs passed through failed or incomplete replacement attempts before the final cohort.

The original candidate `80c538c1` issued 12,001/s at the low-offer decision, 67.9% below the measured first minute. The corresponding conditional full-busy estimate was 113,170/s, 202.7% above actual. With 23.1 seconds of replacement counter history, the controller issued 28,036/s for its next minute. The separate future minute reached 32,512/s, putting the forecast 13.8% below actual.

### Checkpoint replay revision

Revision `f3c9a965` uses decision-visible work and a separate productive-rate estimate when the old join follows incoming demand with low pending input and preserved aggregate native cache. The work estimate uses arrival, projected source backlog, replay from the latest completed checkpoint, and arrivals during the configured or tracked restart. The productive estimate credits measured spare busy capacity according to the idle fraction and the per-task native cache retained. The existing wall estimate remains in effect when these inputs are missing, the old join is behind demand, or the resize contracts aggregate native cache. The Kubernetes event and controller log expose each estimate and the issued point.

The exact Java implementation was evaluated retrospectively on six archived Q8 jobs with decision-visible checkpoint and source evidence. The decision estimator's median absolute error moved from 27.03% to 19.83%. The largest revised overestimate and absolute error were both 29.54%. Several older runs lacked the needed telemetry. These six development cases include the original low-offer comparison. The exact Java replay used archived native snapshots for the old busy duty where available and trace-derived pending input and checkpoint provenance.

| Development case | Original method | Replay-aware method | First advancing minute |
| --- | ---: | ---: | ---: |
| Earlier B4 control | 19,939/s | 19,939/s | 20,927/s |
| Earlier B4 candidate | 11,470/s | 11,470/s | 12,694/s |
| Earlier DS3 control | 24,064/s | 25,806/s | 31,878/s |
| Earlier DS3 candidate | 24,003/s | 24,003/s | 18,530/s |
| New low-offer control | 12,001/s | 18,286/s | 25,336/s |
| New low-offer original candidate | 12,001/s | 29,682/s | 37,382/s |

A separate archival P1 × 192 MiB → P4 × 41 MiB contraction achieved 2,310/s against the cold 24,505/s estimate. The early update from target counters estimated about 2,455/s against 2,465/s over its subsequent minute. Another P4 contraction with a different checkpoint location, workload and build achieved 21,017/s at 33 MiB per slot. Unseen contractions with less write-buffer capacity than one configured memtable carry explicit provisional status and a cache-pressure flag. The new replay model retains the underlying point for these contractions.

The original 18k/s arm applied P1 × 256 MiB → P2 × 128 MiB. Its decision forecast was 18,000/s, compared with 55,886/s in the first independently complete target minute after failed generations. The frozen controller issued no early point for the achieving roster. On one failed target attempt, the first complete native poll already showed 1,179 and 11,158 records, but one task clock stayed frozen and neither count advanced on later complete polls. The earlier code bound that positive sample to its RUNNING generation. In a replay of the same operator samples, `80c538c1`, `ce82645f` and `f3c9a965` each produced zero updates. `abef021c` produced eight on the final generation, each with counters from that episode. The completed calibration requires a valid boundary bracket and stays blank when observations are sparse. This was a replay of issuance eligibility under the original decision prior.

`abef021c` also removes the sharp boundary between estimated arrivals and observed old throughput. Its capacity estimate reserves service for the higher of arrival and old throughput, then grants remaining headroom proportionally to verified low duty, low pending input and retained per-task cache. A development sensitivity on the old 18k run estimates 40,246/s, 28.0% low, with approximately 53,649/s of estimated available work. Its old source-native history was reconstructed using independent same-attempt snapshots available before the decision. The earlier low-offer candidate would have estimated 41,522/s, 11.1% high. The two earlier high-duty B4 cases stayed unchanged. These calculations use completed observations to explain the revision, while the new benchmark arms assess the revision on fresh workloads.

### Prospective ordinary resizes

The three held-out ordinary jobs ran revision `8470f503` under the guarded native runtime. Each requested and physically applied a P1-to-P2 change with approximately the same aggregate native cache. The restart-qualified target counters and the early-update counters were scored on their own future intervals.

| Offered rate | Actual P × managed MiB | Decision / actual records per second | Decision error | +15s update / actual records per second | +15s error |
| --- | --- | ---: | ---: | ---: | ---: |
| 12,000/s | 2 × 80 | 22,817 / 22,460 | +1.6% | 23,553 / 19,269 | +22.2% |
| 18,000/s | 2 × 128 | 39,398 / 60,661 | −35.1% | 51,501 / 55,512 | −7.2% |
| 32,000/s | 2 × 80 | 33,289 / 28,663 | +16.1% | 28,516 / 26,674 | +6.9% |

Across the three jobs, decision median absolute error was 16.1%, the largest overestimate was 16.1% and the largest absolute error was 35.1%. At +15 seconds, median absolute error was 7.2% and the largest overestimate was 22.2%. All three decision and update outcomes entered their respective forecast scoring windows. All three decision windows exceeded the strict storage qualification limits. The medium run alone passed the sustained-bandwidth and IOPS gate. These results describe the tested workloads and managed allocations.

The later cap revision `de73b72b` was frozen before the 32,000/s test outcome was available. Its offline evaluation of that job's actual source samples yielded the same worst overestimates, +23.3% in current forecasts and +30.7% across all recovery updates. It reduced one current forecast from 12,000/s to 11,818/s immediately before an input increase. The future window reached 25,299/s, changing that underestimate from 52.6% to 53.3%.

### Forecasts as the replay queue drains

Revision `8470f503` uses an observed next-minute input bound for both the current and early recovery wall points. It derives recent arrivals, pending work and in-flight records from stable source and target attempts. Source fan-out, expanding chained mappings or missing per-rank telemetry cause the original wall point to remain in effect. The public metric and logs retain an available-work estimate and the uncapped rate when qualified. The decision-time forecast for a new resize continues to use the uncapped old rate and its own replay inputs. The conditional service forecast is unchanged.

| Original Q8 arm | Qualified current-allocation windows in Java replay | Worst original overestimate | Worst replay cap overestimate |
| --- | ---: | ---: | ---: |
| Control | 46 | +68.1% | +4.6% |
| 12k/s candidate | 48 | +98.4% | +16.9% |
| 18k/s candidate | 41 | +184.5% | +17.5% |

The compiled Java cap changed 20 of the 135 current-allocation points, with no increased absolute error in these overlapping windows. Seven of nine original low-arm recovery updates had adequate preissue source evidence and none was capped. The replay used matched independent counters and cannot establish acceptance by the new live collector. The final controller's local validation passed 34 focused tests. The complete module passed 193 of 202 tests, with the same nine failures in the previous revision's full-module run. The compressed Kubernetes history round trip preserved exact source and target roster, counters, pending input and sample times, and retained compatibility with earlier entries.

The largest later recovery overestimate in the revised low-offer job was +103.3%. The controller had persisted source snapshots, but an eight-second stale-sample check was also incorrectly applied to consecutive historical polls. Polls during recovery naturally took 9–14 seconds. In addition, the two independently read source cumulative counters could differ by one record near a meter update.

Revision `dc0f3c62` retains eight seconds as the latest sample's freshness limit and permits adjacent history samples across a complete accounting interval of up to twenty seconds. It still rejects missing samples, future responses, changed attempts, counter resets, unknown mappings and expanding chains. The rule adds a one-record edge-counter lead to the available-work estimate when both scoped counters are otherwise consistent. It logs reasons for abstaining and the freshness of every applied cap. The same live controller's persisted telemetry, replayed with both compiled revisions against identical measured outcomes, gives the following results.

| Retest-low issue scope | Scored points | Qualified old → revised | Changed | Worst signed overestimate old → revised |
| --- | ---: | ---: | ---: | ---: |
| Current allocation | 49 | 15 → 37 | 2 | +46.9% → +5.7% |
| Recovery updates | 9 | 0 → 6 | 6 | +103.3% → +22.2% |

Every replayed point uses source responses completed by the issue timestamp. The three earliest recovery points have too little same-roster accounting history and retain their original estimates. Absolute error rose in none of the 58 points. This comparison used archived production samples and is separate from fresh live issuance.

The matching 18k/s retest held approximately 224 MB of aggregate native cache at P1 × 256 MiB → P2 × 128 MiB. The old workload processed 18,002/s at 32.5% native duty. The replay inputs supported about 80,063/s over the next minute, including 3.46 million checkpoint-replay records. The productivity estimate limited the decision to 39,398/s. The restored placement processed work faster than that estimate for the first minute. By the first early issue after 15 seconds, the controller had 18.79 seconds of advancing counters at the new allocation.

The medium archive initially appeared to lack recent source data at the worst current-allocation forecast. The operator's full evaluation log shows that the newest source response was 1.78 seconds old at publication. It was missing from the ConfigMap copies taken by the observer. Eight independently captured raw HTTP response sets, one at P1 and seven after the P2 resize, passed through the Flink REST client and the collector from both pinned builds. The collector produced identical source snapshots from the same verified attempts. This covered 40 HTTP requests per build and included backlog drainage from 2.71 million to 95 pending records.

A medium recovery issue had two valid same-roster intervals totaling 24.8 seconds. The shorter interval was 9.986 seconds, so neither available grouping satisfied the original requirement of two ten-second intervals. Revision `de73b72b` uses at least 20 seconds of total observation, with at least five and at most twenty seconds per interval. It prefers two intervals of at least ten seconds where they are available. The latest response still has to be within eight seconds of issuance. Every applied cap logs both interval lengths and the age of the latest source sample.

| Exact operator inputs | Scored | Qualified | Changed | Worst original → revised overestimate |
| --- | ---: | ---: | ---: | ---: |
| Low-offer current allocation | 49 | 46 | 2 | +46.9% → +5.7% |
| Low-offer recovery updates | 9 | 6 | 6 | +103.3% → +22.2% |
| Medium-offer current allocation | 47 | 47 | 4 | +58.1% → +13.5% |
| Medium-offer recovery updates | 8 | 5 | 4 | +166.6% → +14.0% |

This development replay uses the source data in the original operator's evaluation logs for current forecasts and the archived controller history at the early issues. Absolute error rose in none of the 113 cases. The largest existing stage-onset underestimates remained about 93% and 94% in the rolling low- and medium-offer current horizons. The revision also reproduced all 144 results from the earlier finite-work development replay, including cases collected under higher pressure.

### Live source-cap acceptance

Two subsequent live cap trials used revision `de73b72b` in separate deployments with the same guarded runtime. The uncapped values below use the earlier calculation on the same issue and counter window as each published point.

| Offered rate and target | Cold point / actual | First update after 15s / actual | Recovery points reduced / scored | Largest recovery overestimate before → after cap | Largest current overestimate before → after cap |
| --- | ---: | ---: | ---: | ---: | ---: |
| 12,000/s, P2 × 80 MiB | 22,269 / 24,396 (−8.7%) | 23,947 / 20,009 (+19.7%) | 7 / 10 | +111.5% → +19.7% | +42.9% → +2.8% |
| 18,000/s, P2 × 128 MiB | 34,275 / 60,639 (−43.5%) | 56,287 / 55,447 (+1.5%) | 2 / 8 | +124.1% → +124.1% | +193.4% → +13.9% |

The prespecified later-restored scope combined mature recovery windows and forecasts at the current P2 allocation. Its largest overestimate fell from +111.5% to +8.1% in the 12,000/s trial, with six verified reductions in sixteen scored windows. The 18,000/s trial had seven verified reductions in twenty-six scored windows, while the largest published overestimate remained +124.1%.

The 18,000/s trial revealed a source-accounting error. Across one valid same-attempt interval, a task edge delivered two records more than the source operator newly produced. The source had already emitted those records before the interval and their delivery closed the cumulative source-to-edge gap. The interval guard declined the cap, leaving two late recovery overestimates of +68.9% and +124.1%.

Revision `f26c2a67` verifies that each task's cumulative edge output does not exceed its cumulative source production. It counts the difference as source-chain inventory, alongside records between the task edge and receiver. Arrival rate uses recent production and pending-record changes. Changed attempts, actual cumulative expansion and unknown graph mappings still make the cap unavailable. Recomputed with the same preissue samples, the two previously rejected forecasts fall to +7.5% and +12.3%. The largest overestimate across all eight was +19.1% in this replay.

The same 18,000/s trial's cold decision estimated 34,275/s against 60,639/s. The replay calculation found 77,786/s of available work, while the productive estimate limited the point. The decision now credits a fraction of old idle service and added parallelism based on the target's actual write-buffer budget, relative to the configured memtable size. It publishes the earlier productive estimate, the buffer ratio and the parallelism adjustment. Estimated arrivals, checkpoint replay and queued input continue to bound the final point, including points using local historical ratios.

Using the original issue-time inputs of that 18,000/s trial, the revised Java estimate was 41,705/s (−31.2%). It also moved the previous 18,000/s retest from −35.1% to −19.9%. The older 12,000/s run with a long checkpoint interval moved from +11.1% to +28.9%, and both later low-offer forecasts stayed at their estimated-input bound. The prior recovery estimates in the higher-pressure controls were unchanged or changed by less than 0.1 percentage point. These were development comparisons using earlier decisions. The inventory trial is a separate test of both changes.

The fresh `f26c2a67` inventory trial applied P1 × 256 MiB → P2 × 128 MiB. Its decision point was 42,727/s against 53,883/s (−20.7%). The same issue's earlier productive model estimated 35,030/s (−35.0%), with 52,931/s of estimated work available. Its first early point after 15 seconds was 51,821/s against 33,741/s (+53.6%) and missed the early gate. Five live source caps across 24 later restored windows reduced the largest overestimate from +185.8% to +21.4%, meeting the later gate. At +15, four intact replacement source observations covered 19.782 seconds, short of the required 20 seconds. The older source estimate was still fresh enough for the separately frozen opt-in bridge. On these archived operands the compiled bridge returned 37,915/s (+12.4%). Only the `f26c2a67` point was issued live in this trial.

### Severe cache contraction

The original Azure stress diagnostic applied P1 × 160 MiB → P2 × 33 MiB. The cold forecast was 20,424/s and the first advancing replacement minute achieved 10,878/s (+87.8% error). At selection, the most recent completed checkpoint held 651,315,367 logical bytes at the join. The target retained approximately 57.7 MB of aggregate native cache and each target task had 11 MiB of write buffer. More than seven million upstream records were pending during the restored minute. The measured workload had enough input to sustain higher throughput, while compaction read and write rates exceeded 200 MB/s each in the first observed interval.

Revision `75fda3ab` reduces the cold prior only for a verified aggregate-cache contraction below one configured memtable per task with logical state larger than both the target cache and aggregate write buffer. It weights the per-task cache retention term by the old measured busy or queue pressure and the fraction of logical state outside the new native capacity. The checkpoint must be fully acknowledged for the exact old vertex parallelism, belong to the same RUNNING generation, and have completed within two configured checkpoint periods. If fresh logical state is unavailable, the event identifies the estimate as provisional and exposes missing evidence. The early recovery estimator can then use complete advancing counters at the applied allocation.

On the original 33 MiB diagnostic, the frozen formula with the exact old stored duty and checkpoint returned 12,996/s (+19.5%). An independent native-duty sensitivity returned 11,224/s (+3.2%). The archived P4 × 33 MiB and P4 × 41 MiB runs lack a matching logical vertex state witness and retain their original provisional points. The archived 41 MiB overestimate remains a failed prediction. This diagnostic was used to develop the revision. The fresh 33 and 41 MiB runs serve as prospective tests.

The two sealed controller overlays for ordinary and severe validation produced identical ordinary decision estimates for seven input histories. The current and early source-supply estimator and the recovery admission logic were byte-identical before the separate cadence correction. With the original cold prior held fixed, the episode logic issued eleven updates in replay over the original shrink's achieved roster, while the original controller issued none. For the native sixty-second calibration, this replay obtained 11,218/s from independently timed counters in the controller history.

### Cold contraction uncertainty and same-deployment learning

Under the guarded native runtime, the two controlled cache contractions restored the requested P2 allocation and had recent same-vertex state evidence. The 33 MiB run issued 11,140/s against 9,987/s in the first advancing minute (+11.5%). The 41 MiB run issued 12,214/s against 5,126/s (+138.3%). Its first forecast after 15 seconds was 6,840/s against 5,034/s (+35.9%).

The 33 and 41 MiB runs saw similar old foreground miss rates (5.96% and 5.92%), old RocksDB user writes (about 17 MB/s each), and predecision MRC medians at the same candidate cache sizes. Both old column-family compaction-pending flags were zero. The 41 MiB run was busier before resizing and processed fewer records per byte of compaction traffic after restore. Combined compaction read and write reached about 433 MB/s at 33 MiB and 558 MB/s at 41 MiB in the observed replacement windows. The predecision records lack measured compaction debt and write-stall histories capable of separating the cold outcomes. The published cold point remains provisional when no verified matching transition is available.

For an unseen pressured contraction, a verified lower replacement rate now supersedes the cold prior. Higher counter bursts still use the existing blend. A replay of the exact observed counters on the 41 MiB run's subsequent windows reduced its largest recovery overestimate from 72.9% to 17.5%. At +15 seconds, the counter-based update was 5,424/s against 5,034/s (+7.7%). These comparisons use data collected after the resize and must be scored separately from the cold forecast.

Set `job.autoscaler.a4s.recovery.calibration-scope` to a deployment-specific, non-secret marker to use verified matching contraction history. Keep that marker stable only while the workload, runtime image and storage environment are compatible. The controller also requires the same FlinkDeployment UID, Flink JobID, old and target native geometry, target managed bytes and write-buffer parameters. The prior share of logical state outside the target native cache and the prior old busy duty may differ from current measurements by at most five seconds over a minute. Pending records converted to old processing time must be within five seconds as well. A prior decision and its completed counter observation must precede the forecast and satisfy the usual vertex history retention policy.

The learned point uses the median achieved first-minute records per second divided by measured old records per second, scaled to current old input. One qualified observation is identified explicitly. With two or more, the controller publishes the lowest and highest matching observed ratios at the current old rate as historical scenarios. The cold point and donor timing remain visible separately. The strict same-deployment rule had no matching donors in the independent 33/41 Azure arms. Repeating the same physical transition on the same application is needed to test how well those scenarios cover later outcomes.

An observational check of absolute achieved target throughput examined ten earlier Azure outcomes. One target stayed continuously backlogged by a conservative aggregate source-counter bound. No later decision had the same deployment and job identity, scope, exact geometry and compatible state and pressure. Two different-deployment comparisons shared a runtime image, geometry and offer with positive pending-record samples. The prior medium episode predicted the later medium outcome within 0.04%, with or without old-wall scaling, and the old wall rates differed by just 0.01%. In the low pair, the new work bound was lower than both transferred rates. These comparisons leave the effect of material old-wall changes unmeasured.

### Same-deployment 41 MiB repeat and experimental follow-up

One sealed trajectory returned from P2 × 41 MiB to P1 × 160 MiB and then requested P2 × 41 MiB again with the same Flink JobID and deployment UID. The first expansion published 12,026/s against 10,079/s (+19.3%) and stored a verified native rate of 9,818/s before the second load step. The second expansion rejected that donor because old queued work increased from 5.57 to 24.55 seconds of old throughput. The second cold point was 8,527/s against 3,717/s (+129.4%). Applying the rejected old-wall ratio would have estimated 7,630/s (+105.3%). The two expanded placements' first updates after 15 seconds were +1.6% and +21.5%, respectively. The intervening low-load return also revealed a different failure. Its first such update was 3,499/s against 1,000/s (+249.9%) after a transient replay burst.

In the old decision windows of the two expansions, RocksDB compaction read and write bytes per logical write byte rose from 6.50 to 13.77. At the restored allocations, compaction bytes per join record rose from 31.49 to 57.74 kB while logical-write bytes per record stayed near 360. Dividing the old-wall transfer by the relative old amplification gave a retrospective 3,604/s (−3.0%). Using a 120-second old window gave 3,948/s (+6.2%). The observed target engine bandwidth differed across episodes. Older independent 33/41 MiB cases had similar old compaction bytes per record and substantially different restored rates. These observations support a candidate for this same-application pressure change and leave first-ever severe cold accuracy unresolved.

The opt-in `job.autoscaler.a4s.recovery.compaction-transfer.enabled` candidate requires the existing compatibility scope plus the RocksDB `bytes-written`, `compaction-read-bytes` and `compaction-write-bytes` metrics. It considers a prior closed native minute only on the same deployment, JobID and verified geometry. The old engine observations must cover at least 45 seconds within the minute preceding each decision, with same-attempt counters and comparable observed logical-write intensity. The candidate requires observed sustained target backlog on the prior recovery, comparable state exposure and old busy time, rising state and queue pressure, and a higher old compaction ratio. Sufficient pending work must be visible at issue. The adjustment can lower the cold estimate and cannot raise it. The status, window times, chosen donor, unadjusted transfer and analytical cold point remain visible. It supplies no calibrated interval. A separate prospective trajectory is required before claiming accuracy for this path.

The opt-in `job.autoscaler.a4s.recovery.early-source-bridge.enabled` candidate carries only the old arrival-rate estimate across a verified same-job reset. It requires the same source vertex and rank mapping and at least one newly observed, internally conserved source interval. The cap uses the larger old or new observed rate, plus fresh pending and in-flight work from the new roster. It uses one minute as the maximum age of the old sample and eight seconds for the newest sample. The normal two-window current or recovery cap takes precedence when qualified. In a replay of 97 earlier early updates, six changed and all moved closer to their independent outcomes. The low return moved from +249.9% to +3.4% at the first update after 15 seconds. Actual issuance of this candidate still requires prospective validation.

The three physically verified 41 MiB expansions achieved 5,126, 10,079 and 3,717 records/s in order. A fixed point for that geometry would need to be at least 6,047/s to keep the fastest outcome within the 40% absolute gate and at most 5,018/s to keep the slowest within the +35% overestimate gate. Even the best retrospective common multiplier on the old wall rate has 26.4% median absolute error when constrained by both point limits. The prior-only outcome range rescaled to the current old wall rate covered neither later expansion. It was 4,950/s against 10,079/s before the first repeat expansion and 3,847–7,833/s against 3,717/s before the revisit. It mixes unlike pressure regimes and has no demonstrated coverage. A previously unseen severe contraction's cold value remains a scored diagnostic. There is no calibrated range for that origin. Independently measured prefixes at the first native update after 15 seconds gave 14.6% median absolute error and a +22.1% largest overestimate over four archived severe expansions. Two exceeded the 20% single-case threshold.

### Retaining source history through an operator restart

The medium run logged 28 failures when the Kubernetes state store tried to deserialize the compressed metric history during a flush. The compressed payload could fit in a ConfigMap while its YAML exceeded the parser's 20,971,520 code-point limit. The running collector retained its in-memory history, which is visible in the operator evaluation log. A fresh operator process could lose the previously written source, cache and attempt observations.

The state-store repair trims the oldest metric observations before persisting an oversized YAML document and reads a serialized history during flush only when the compressed ConfigMap budget requires trimming. The regression test uses a new mock Kubernetes store instance to recover the latest source sample and miss-rate curve from a large, highly compressible history. The Azure forecast overlays were frozen separately and the repair leaves the forecast calculations intact.

### Running a comparable validation

Use the [native operator build and installation steps](../experiments/q8-cache-miss-penalty/native-operator/README.md) to render an operator from an exact source commit and compatible base operator image. Set the revision, operator bundle SHA, immutable runtime image and operator namespace before enabling input. Use a fresh job and checkpoint path for each arm. The runtime must report the cumulative idle and backpressure times, same-attempt native cache samples and actual task capacities. Keep state checkpoints enabled for the state-backed pressure estimate. Record the controller's resource-instance binding, class origins and per-namespace pod JAR checksums.

The validation jobs set `job.autoscaler.enabled`, `job.autoscaler.scaling.enabled`, `job.autoscaler.justin.enabled`, `job.autoscaler.a4s.enabled`, and `job.autoscaler.a4s.online-cache-costs.enabled` to `true` in the deployment's Flink configuration. They set `job.autoscaler.memory.tuning.enabled` to `false` and use managed RocksDB memory. Online target points require an accepted resize and valid Flink task and slot profiles. The Kubernetes cluster resource-view refresh can stay disabled because these forecasts use Flink REST and native counters.

Archive `TargetThroughputForecast`, `A4S_TARGET_WALL`, `A4S_TARGET_REPLAY_WORK`, and `A4S_TARGET_STATE_PRESSURE` when present. Each capture should include native placement, source counters, the original and new task attempts, checkpoint identity and timestamp, and the device's sampled bandwidth, IOPS and wait. For early updates and rolling wall forecasts, also retain `A4S_RECOVERY_WALL`, `A4S_RECOVERY_INPUT_CAP`, `A4S_CURRENT_WALL_INPUT_CAP` and the source-supply state. The `A4S_CURRENT_WALL_INPUT_ABSTAIN` message records why a current forecast lacks qualified source evidence. The future scoring interval starts after the forecast and its latest contributing observation. Score the cold point and the first update at or after fifteen seconds in distinct windows. Record failed startup episodes and physically unqualified windows explicitly.
