#!/usr/bin/env bash
set -euo pipefail
script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
workload_jar="${1:-$script_dir/../workload/target/Query8.jar}"
mkdir -p "$script_dir/target/classes"
javac --release 11 -cp "$workload_jar" -d "$script_dir/target/classes" "$script_dir/src/be/uclouvain/gepiciad/sources/Q8BoundedOracle.java"
jar cf "$script_dir/target/q8-oracle-tools.jar" -C "$script_dir/target/classes" .
sha256sum "$script_dir/target/q8-oracle-tools.jar"
