#!/usr/bin/env python3
"""Fixed-profile wrapper around the existing Q8 runner; Azure lifecycle is external."""
import os

import run_adaptive


original_manifest = run_adaptive.manifest


def configured_manifest(args, release):
    deployment, helper = original_manifest(args, release)
    config = deployment["spec"]["flinkConfiguration"]
    config.update({
        "state.backend.rocksdb.a4s.shards.sampling-rate": os.environ["A4S_STUDY_RATE"],
        "state.backend.rocksdb.a4s.shards.hash-seed": "0",
        "state.backend.rocksdb.a4s.shards.bin-size": os.environ["A4S_STUDY_BIN"],
        "state.backend.rocksdb.a4s.shards.max-distance": "4gb",
        "state.backend.rocksdb.a4s.quick-mrc.sampling-rate": "0.01",
        "state.backend.rocksdb.a4s.quick-mrc.histogram-bin-size": "256",
    })
    trace_jar = os.environ.get("A4S_STUDY_TRACE_HOST_JAR")
    if trace_jar:
        pod = deployment["spec"]["podTemplate"]["spec"]
        pod["volumes"].append({"name": "trace-dist", "hostPath": {
            "path": trace_jar, "type": "File"}})
        container = pod["containers"][0]
        container["volumeMounts"].append({"name": "trace-dist",
            "mountPath": "/opt/flink/lib/flink-dist-1.18-SNAPSHOT.jar", "readOnly": True})
        container["env"].append({"name": "Q8_TRACE_PATH",
            "value": "/a4s-run-state/block-trace-"})
    return deployment, helper


run_adaptive.manifest = configured_manifest

if __name__ == "__main__":
    run_adaptive.main()
