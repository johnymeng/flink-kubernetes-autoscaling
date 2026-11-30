#!/usr/bin/env bash
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

mode="${1:-default}"
out="${2:?Usage: test-native.sh default|cpp|jni|asan-ubsan|tsan OUTPUT_DIR}"
mkdir -p "$out"
out="$(realpath "$out")"
source_tree="$(mktemp -d)"
trap 'rm -rf "$source_tree"' EXIT
git archive HEAD:sources/libs/frocksdb | tar -xf - -C "$source_tree"
cp scripts/ci/test-suites.yaml "$source_tree/ci-test-suites.yaml"

docker build -f images/frocksdb/Dockerfile -t a4s-ci-native "$source_tree"
docker run --rm -i --user "$(id -u):$(id -g)" -e HOME=/tmp -e TSAN_OPTIONS \
  -v "$source_tree:/src" -v "$out:/out" -w /src a4s-ci-native \
  bash -euo pipefail -s -- "$mode" "${CI_NATIVE_JOBS:-4}" <<'INNER'
mode="$1"
jobs="$2"
export PORTABLE=1 USE_RTTI=1
flags=(DISABLE_WARNING_AS_ERROR=1 DEBUG_LEVEL=1)
case "$mode" in
  default|cpp|jni) flags+=(OPTIMIZE_LEVEL=-O0) ;;
  asan-ubsan) flags+=(COMPILE_WITH_ASAN=1 COMPILE_WITH_UBSAN=1) ;;
  tsan) flags+=(COMPILE_WITH_TSAN=1) ;;
  *) echo "Unknown native test mode: $mode" >&2; exit 2 ;;
esac

mapfile -t tests < <(sed -n '/^native:/,/^jni:/s/^  - //p' ci-test-suites.yaml)
[[ "${#tests[@]}" -gt 0 ]]
c++ --version > /out/compiler.txt
java -version 2> /out/jdk-native.txt
printf '%s\n' "PORTABLE=$PORTABLE" "USE_RTTI=$USE_RTTI" > /out/native-flags.txt
if [[ "$mode" != jni ]]; then
  printf '%s\n' "tests: ${flags[*]}" >> /out/native-flags.txt
  make -j"$jobs" "${flags[@]}" "${tests[@]}" shards_trace_replay
  for test in "${tests[@]}"; do
    GTEST_OUTPUT="xml:/out/$test.xml" "./$test"
    [[ -s "/out/$test.xml" ]]
  done
fi

if [[ "$mode" == default || "$mode" == jni ]]; then
  # The packaged shared object and the Java bindings come from this source tree.
  jni_flags=(DISABLE_WARNING_AS_ERROR=1 DEBUG_LEVEL=0)
  printf '%s\n' "JNI: ${jni_flags[*]}" >> /out/native-flags.txt
  make -j"$jobs" "${jni_flags[@]}" rocksdbjava
  jar=java/target/rocksdbjni-6.20.3-linux64.jar
  jar tf "$jar" | grep -Fx 'librocksdbjni-linux64.so'
  mkdir -p /tmp/empty-native-path
  mapfile -t jni_tests < <(sed -n '/^jni:/,$s/^  - //p' ci-test-suites.yaml)
  [[ "${#jni_tests[@]}" -gt 0 ]]
  java -ea -Xcheck:jni -Djava.library.path=/tmp/empty-native-path \
    -cp "$jar:java/target/test-classes:java/test-libs/*" \
    org.junit.runner.JUnitCore "${jni_tests[@]}" | tee /out/jni-tests.txt
  grep -Eq '^OK \([1-9][0-9]* tests?\)' /out/jni-tests.txt
  cp "$jar" java/target/librocksdbjni-linux64.so /out/
  (cd /out && sha256sum rocksdbjni-6.20.3-linux64.jar librocksdbjni-linux64.so > native.sha256)
fi
INNER

# A successful container exit alone is insufficient evidence.
if [[ "$mode" != jni ]]; then
  python3 - "$out" <<'PY'
import sys
from pathlib import Path
from xml.etree import ElementTree

out = Path(sys.argv[1])
names = Path("scripts/ci/test-suites.yaml").read_text().split("native:\n", 1)[1].split("jni:\n", 1)[0]
for line in names.splitlines():
    name = line.strip().removeprefix("- ")
    if name:
        report = ElementTree.parse(out / f"{name}.xml").getroot().attrib
        if int(report["tests"]) <= int(report.get("disabled", 0)) or int(report["failures"]):
            raise SystemExit(f"{name}: no successful native test execution")
PY
fi
if [[ "$mode" == default || "$mode" == jni ]]; then
  (cd "$out" && sha256sum --check native.sha256)
  git rev-parse HEAD > "$out/source-revision.txt"
fi
