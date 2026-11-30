#!/usr/bin/env bash
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

mode="${1:-default}"
out="${2:?Usage: test-native.sh default|asan-ubsan|tsan OUTPUT_DIR}"
mkdir -p "$out"
out="$(realpath "$out")"
source_tree="$(mktemp -d)"
trap 'rm -rf "$source_tree"' EXIT
git archive HEAD:sources/libs/frocksdb | tar -xf - -C "$source_tree"
cp scripts/ci/test-suites.yaml "$source_tree/ci-test-suites.yaml"

docker build -f images/frocksdb/Dockerfile -t a4s-ci-native "$source_tree"
docker run --rm --user "$(id -u):$(id -g)" -e HOME=/tmp \
  -v "$source_tree:/src" -v "$out:/out" -w /src a4s-ci-native \
  bash -euo pipefail -s -- "$mode" "${CI_NATIVE_JOBS:-2}" <<'INNER'
mode="$1"
jobs="$2"
export PORTABLE=1 USE_RTTI=1
flags=(DISABLE_WARNING_AS_ERROR=1)
case "$mode" in
  default) flags+=(DEBUG_LEVEL=0) ;;
  asan-ubsan) flags+=(DEBUG_LEVEL=1 COMPILE_WITH_ASAN=1 COMPILE_WITH_UBSAN=1) ;;
  tsan) flags+=(DEBUG_LEVEL=1 COMPILE_WITH_TSAN=1) ;;
  *) echo "Unknown native test mode: $mode" >&2; exit 2 ;;
esac

mapfile -t tests < <(sed -n '/^native:/,/^jni:/s/^  - //p' ci-test-suites.yaml)
[[ "${#tests[@]}" -gt 0 ]]
c++ --version > "/out/compiler-$mode.txt"
java -version 2> "/out/jdk-native-$mode.txt"
printf '%s\n' "PORTABLE=$PORTABLE" "USE_RTTI=$USE_RTTI" "${flags[@]}" > "/out/native-flags-$mode.txt"
make -j"$jobs" "${flags[@]}" "${tests[@]}" shards_trace_replay
for test in "${tests[@]}"; do
  GTEST_OUTPUT="xml:/out/$test.xml" "./$test"
  [[ -s "/out/$test.xml" ]]
done

if [[ "$mode" == default ]]; then
  # The packaged shared object and the Java bindings come from this source tree.
  make -j"$jobs" "${flags[@]}" rocksdbjava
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
