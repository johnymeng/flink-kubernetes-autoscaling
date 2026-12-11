#!/usr/bin/env bash
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

out="${1:?Usage: test-java.sh OUTPUT_DIR [pr|nightly]}"
out="$(realpath "$out")"
mode="${2:-pr}"
runtime=sources/flink/flink-runtime-1-18-a4s
operator=sources/operators/flink-kubernetes-operator-a4s
backend=flink-state-backends/flink-statebackend-rocksdb
jni="$out/rocksdbjni-6.20.3-linux64.jar"
[[ "$(cat "$out/source-revision.txt")" == "$(git rev-parse HEAD)" ]]
(cd "$out" && sha256sum --check native.sha256)
native_dependencies="$(ldd "$out/librocksdbjni-linux64.so")"
if [[ "$native_dependencies" == *"not found"* ]]; then
  printf '%s\n' "$native_dependencies" >&2
  exit 1
fi
export MAVEN_OPTS="${MAVEN_OPTS:-} -Dmaven.repo.local=$out/maven-a4s -Xmx3g"
maven=(mvn -B -ntp '-Dflink.forkCountUnitTest=1' '-Dflink.forkCountITCase=1' '-Djunit.jupiter.execution.timeout.default=120s')
style=(-Dspotless.check.skip=true -Dcheckstyle.skip -Drat.skip=true)
operator_modules=flink-kubernetes-standalone,flink-kubernetes-operator-api,flink-kubernetes-operator,flink-autoscaler,flink-kubernetes-webhook

"${maven[@]}" --version > "$out/maven.txt"
"${maven[@]}" -f "$runtime/pom.xml" install:install-file \
  -Dfile="$jni" -DgroupId=org.rocksdb -DartifactId=frocksdbjni \
  -Dversion=6.20.3-custom -Dpackaging=jar
cmp "$jni" "$out/maven-a4s/org/rocksdb/frocksdbjni/6.20.3-custom/frocksdbjni-6.20.3-custom.jar"

# Install the exact Flink distribution and the parent POMs, dependencies and
# test JARs needed by the operator and benchmark modules.
runtime_modules=flink-dist,flink-test-utils-parent/flink-connector-test-utils,flink-table/flink-table-test-utils,flink-a4s,flink-clients,flink-kubernetes,flink-runtime-web,flink-test-utils-parent/flink-test-utils
runtime_modules+=,flink-architecture-tests/flink-architecture-tests-production
runtime_modules+=,flink-formats/flink-avro-confluent-registry,tools/ci/flink-ci-tools
runtime_modules+=,flink-metrics/flink-metrics-datadog,flink-metrics/flink-metrics-graphite,flink-metrics/flink-metrics-influxdb
runtime_modules+=,flink-metrics/flink-metrics-jmx,flink-metrics/flink-metrics-prometheus,flink-metrics/flink-metrics-slf4j,flink-metrics/flink-metrics-statsd
"${maven[@]}" -f "$runtime/pom.xml" -pl "$runtime_modules" -am -T 2 \
  clean install -DskipTests "${style[@]}"

runtime_tests="$(python3 scripts/ci/verify-reports.py runtime "$runtime" --selectors)"
runtime_args=(-Dtest="$runtime_tests" -Dsurefire.failIfNoSpecifiedTests=false)
if [[ "$mode" == nightly ]]; then
  "${maven[@]}" -f "$runtime/pom.xml" dependency:get \
    -Dartifact=org.jacoco:org.jacoco.agent:0.8.13:jar:runtime -Dtransitive=false
  "${maven[@]}" -f "$runtime/pom.xml" dependency:get \
    -Dartifact=org.jacoco:org.jacoco.cli:0.8.13:jar:nodeps -Dtransitive=false
  jacoco="$out/maven-a4s/org/jacoco"
  rm -f "$out/a4s-java.exec"
  export JAVA_TOOL_OPTIONS="${JAVA_TOOL_OPTIONS:-} -javaagent:$jacoco/org.jacoco.agent/0.8.13/org.jacoco.agent-0.8.13-runtime.jar=destfile=$out/a4s-java.exec,includes=org.apache.flink.a4s.*:org.apache.flink.autoscaler.a4s.*"
fi
"${maven[@]}" -f "$runtime/pom.xml" -pl "flink-a4s,flink-runtime,$backend" \
  test "${runtime_args[@]}" "${style[@]}"
python3 scripts/ci/verify-reports.py runtime "$runtime"

autoscaler_tests="$(python3 scripts/ci/verify-reports.py operator "$operator" --selectors --module flink-autoscaler)"
operator_tests="$(python3 scripts/ci/verify-reports.py operator "$operator" --selectors --module flink-kubernetes-operator)"
# The operator links the standalone A4S modules from this revision.
# AGENT NOTE: MUST FIX: Installs `sources/a4s` with -DskipTests and excludes `io.a4s.*` from
# nightly JaCoCo coverage; `sources/a4s`, `scripts/a4s` tests, and `util/shards` CMake
# tests are also omitted from pr-ci.yml (`a4s-merge-gate`) and release.yml.
"${maven[@]}" -f sources/a4s/pom.xml -pl a4s-core,a4s-http -am install -DskipTests
operator_maven=("${maven[@]}" "${style[@]}" -Dfabric8.httpclient.impl=okhttp)
(
  cd "$operator"
  "${operator_maven[@]}" -pl "$operator_modules" -am clean install -DskipTests
  "${operator_maven[@]}" -pl flink-autoscaler -Dtest="$autoscaler_tests" test
  "${operator_maven[@]}" -pl flink-kubernetes-operator -Dtest="$operator_tests" test
)
python3 scripts/ci/verify-reports.py operator "$operator"

if [[ "$mode" == nightly ]]; then
  [[ -s "$out/a4s-java.exec" ]]
  java -jar "$jacoco/org.jacoco.cli/0.8.13/org.jacoco.cli-0.8.13-nodeps.jar" report "$out/a4s-java.exec" \
    --classfiles "$runtime/flink-a4s/target/classes/org/apache/flink/a4s" \
    --classfiles "$operator/flink-autoscaler/target/classes/org/apache/flink/autoscaler/a4s" \
    --xml "$out/a4s-java-coverage.xml"
  python3 - "$out/a4s-java-coverage.xml" <<'PYTHON'
import sys
from xml.etree import ElementTree

report = ElementTree.parse(sys.argv[1])
for prefix in ("org/apache/flink/a4s", "org/apache/flink/autoscaler/a4s"):
    packages = (package for package in report.findall("package") if package.attrib["name"].startswith(prefix))
    if not any(
        int(counter.attrib["covered"]) > 0
        for package in packages
        for counter in package.findall("counter")
        if counter.attrib["type"] == "LINE"
    ):
        raise SystemExit(f"No Java coverage recorded for {prefix}")
PYTHON
  "${maven[@]}" -f "$runtime/pom.xml" -pl "flink-a4s,flink-runtime,$backend" \
    dependency:tree > "$out/runtime-dependencies.txt"
  (
    cd "$operator"
    "${operator_maven[@]}" -pl flink-autoscaler,flink-kubernetes-operator dependency:tree
  ) > "$out/operator-dependencies.txt"

  # Keep the focused coverage and dependency receipts when a broader baseline fails.
  result=0
  "${maven[@]}" -f "$runtime/pom.xml" -pl "flink-a4s,flink-runtime,$backend" \
    -fae verify "${style[@]}" || result=1
  (cd "$operator" && "${operator_maven[@]}" -pl "$operator_modules" -am -fae verify -Dit.skip=false) || result=1
  exit "$result"
fi
