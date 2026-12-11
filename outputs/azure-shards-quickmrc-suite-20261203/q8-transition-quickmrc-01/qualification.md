# QuickMRC forced transition: PASS

The sealed control completed successfully under the frozen terminal-aware driver. Same inputplan120:100:350, sourceparallelisms2/2, window10seconds, initialjoinP1→P2. This forced action tests actuation/restore/output, not adaptivepolicy quality.

Requestepoch1796325556.9921095,ackepoch1796325557.3247442,newcomplete6taskRUNNINGrosterepoch1796325563.4611833; request-to-roster6.469seconds. Sourceattempts became1; joinindices0/1 attempts1/0. Restoredcheckpoint12 sourceoffsets exactlymatch recordedcheckpoint snapshots:{"Auctions/0": 16195, "Auctions/1": 16196, "Persons/0": 4627, "Persons/1": 4627}. Post-scalecheckpoint13 completed with6ACKs402ms, with subsequent completedcheckpoints and FINISHEDepoch1796325629.0674505.

Committedoutput167750rows matches independentoracle exactly,15finalizedparts,0missing/extra,0pendingfiles. terminalevidence confirms allverticesFINISHED/noactivewriters/sourceoffsetrestoreverified. No orphanclassification required.

Appliedprofiles preserve managed153391689bytes,CPU0.42857142,heap162019970bytes,network39306620bytes per slot. Directrocksdb_block-cache-capacity gauge127826407bytes agrees with sharedbudget conversion; repeatedcolumn-family gauges describe one physicalcache perbackend and mustcountonce. DefaultWBMcapacity51130563bytes is source-derived,not a directlyobservednativegauge.

QuickMRCcontrol enables additionalcache/memtable/IOgauges addedafter SHARDS01. Runtime/workload/nativeartifacts and actuationparameters otherwise match. The controls qualify the mechanism and correctness; their timings do not establish an estimatorperformance difference.
