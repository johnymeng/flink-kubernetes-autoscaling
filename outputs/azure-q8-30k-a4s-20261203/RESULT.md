# Azure Q8 30k, shared slots

On 2026-12-03, the timed workload offered 30,000 events/s for 400 seconds, starting at 15:42:26.002 UTC. At 15:46:31.693 UTC (+245.691 s), A4S proposed increasing the join from parallelism 1 to 2. At 15:46:32.391 UTC (+246.389 s), ScalingExecutor deferred the rescale because the applied resource profile for vertex cbc357ccb763df2852fee8c4fc7d55f2 could not be preserved. It continued to defer subsequent proposals. Job vertices and attempt numbers remained unchanged: this run had no actual scaling event. TaskManager allocation logs show the Person source, Auction source and join shared a physical slot; Justin omitted applied profiles for shared-slot vertices.

Across seconds 20.49–395.49 after release, the join received 18,265 records/s and the measured source backlog grew to approximately 4.44 million. All 76 usable samples in this interval reported an AVAILABLE join MRC. Sixteen TaskManager CPU samples had median 1.014 cores and range 0.682–1.445 cores. These are whole-pod CPU-use snapshots, not a per-subtask average.

The runtime image is the current SHARDS-capable runtime with the historical timed Q8 jar, not the exact full reference image. The workload uses a discard sink; this run does not validate output completeness. The VM was deallocated after deleting the run-owned deployment.
