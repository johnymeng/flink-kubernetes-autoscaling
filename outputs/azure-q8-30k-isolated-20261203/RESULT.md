# Azure Q8 30k, separate slot-sharing groups

The timed workload offered 30,000 events/s starting 2026-12-03 15:57:57.343 UTC for 400 seconds. The job had one TaskManager, seven slots, Person and Auction source parallelism 2, join parallelism 1, and separate source/join slot-sharing groups. Before release all five subtasks were RUNNING, source counters were zero, a checkpoint completed, and Justin reported applied resource profiles for all three vertices.

Timeline (UTC, from operator and JobManager logs):

- 16:02:04.751: A4S proposed join parallelism 1 -> 2 (+247.408 s).
- 16:02:04.865: operator reported it would execute scaling.
- 16:02:06.653: old join transitioned RUNNING -> CANCELING.
- 16:02:06.681: operator reported in-place scaling triggered.
- 16:02:11.475: JobManager restored checkpoint 15.
- 16:02:34.529 and 16:02:34.538: the two join subtasks transitioned INITIALIZING -> RUNNING. This is 27.885 s after the old join entered CANCELING, and does not establish restored throughput.
- 16:02:37.902: first collector sample showing the entire new roster RUNNING, five-second sampling resolution.

The join input counter increased by 4,113,304 over 205 seconds before the event (15:58:27.902–16:01:52.902), or about 20,065 records/s. For the two new attempts combined, it increased by 3,542 over 75 seconds after the event (16:03:17.902–16:04:32.902), or about 47 records/s. These intervals exclude the scale transition but compare different execution attempts, and the discard sink is not a correctness oracle.

The Justin API reported an applied join resource profile with 109 MiB managed memory before and 12 MiB after the change. TaskManager logs report the RocksDB shared cache changing from 115,043,766 bytes before to 12,582,912 bytes per new subtask. After restore, RocksDB warned that the memory configuration would cause constant memtable flushing. This is strong evidence for investigating the reduced memory as a contributor to the throughput collapse, not proof of the sole cause. SHARDS MRC returned AVAILABLE after the transition.

Checkpoint 15 completed before scaling and was restored; checkpoint 16 failed while the coordinator suspended for the transition. At the final sample (16:04:52.902), checkpoint 17 had remained in progress since 16:02:39; no post-scale checkpoint had completed. Cleanup then removed the owned deployment and deallocated the Azure VM. Checkpoints and HA state were local to that VM and are not durable against VM loss.

This diagnostic used the current runtime with a rebuilt archived timed Q8 workload modified to assign separate slot-sharing groups; it is not the original reference workload image. See run.json for the precise image and JAR hashes.
