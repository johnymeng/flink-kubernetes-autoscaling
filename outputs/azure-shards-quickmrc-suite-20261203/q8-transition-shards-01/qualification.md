# SHARDS forced transition control

Original result.json remains passed=false because the runner rejects every hidden in-progress sink file. This is a preserved gate failure under the original contract; independent postmortem distinguishes committed output from a canceled writer's temporary output.

Input plan120:100:350, source parallelisms2/2 fixed, join1→2, window10seconds, same runtime/JNI/workload as fixed02. Operator policy disabled; this forced action does not evaluate policy quality.

Startup checkpoint1 completed. Forced request epoch1796325030.2282307, acknowledged epoch1796325030.55063; new complete six-task RUNNING roster observed epoch1796325036.7846699, 6.556seconds after request. Current attempt roster: sources attempt1, original join index0 attempt1 and new join index1 attempt0. Actual applied profiles before/after are identical per vertex: managed153391689bytes, CPU0.42857142, heap162019970bytes, network39306620bytes. Worker/slot reuse did not preserve attempts or warm cache.

Checkpoint12 restored; all four restored source offsets exactly match checkpoint12 snapshots (Persons partitions0/1:3820; Auctions partitions0/1:13373). See restore-orphan-evidence.json. New roster processed input, completed checkpoints13–20, and reached FINISHED. Checkpoint14 completed with six ACKs and225msduration; final checkpoint20 had six ACKs and165msduration. The last completed checkpoint prior to action contained13,418,740bytes total state. This tests populated-state restore rather than an empty state restart.

The14finalized part files contain exactly167750oracle rows with correct multiplicities and zero missing or extra rows. One hidden in-progress file remains from a canceled writer (115486bytes,2800rows); all its row multiplicities are already present in finalized output. It is preserved unchanged. Its same logical part number was reused after rescale; its bytes are not a prefix of the new finalized part. There is no output gap requiring this orphan's contents. It belongs to window70000only. Runtime source/sink cleanup semantics must qualify this as an abandoned temporary file before treating the transition gate as passed under a revised explicit contract. Neither the original result nor evidence files were rewritten.

MRC availability is not required for this actuation gate. This low-rate control does not establish high-load capacity, SHARDS accuracy/overhead, or better adaptive decisions. No QuickMRC or calibration run launched while the orphan contract was unresolved.
