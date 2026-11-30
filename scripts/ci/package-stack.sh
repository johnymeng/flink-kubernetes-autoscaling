#!/usr/bin/env bash
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
out="$(realpath "${1:?Usage: package-stack.sh OUTPUT_DIR}")"
sha="$(git rev-parse HEAD)"
runtime=sources/flink/flink-runtime-1-18-a4s
operator=sources/operators/flink-kubernetes-operator-a4s
distribution=flink-dist/target/flink-1.18-SNAPSHOT-bin
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

# Copy only files produced by the verified build into the Docker build contexts.
runtime_context="$tmp/runtime"
operator_context="$tmp/operator"
mkdir -p "$runtime_context/$distribution" \
  "$operator_context/app/tools/license" "$tmp/licenses/jars"
cp -a "$runtime/$distribution/flink-1.18-SNAPSHOT" "$runtime_context/$distribution/"

for module in flink-kubernetes-operator flink-kubernetes-webhook flink-kubernetes-standalone; do
  mkdir -p "$operator_context/app/$module/target"
  if [[ "$module" == flink-kubernetes-standalone ]]; then
    jar="$module-1.11-SNAPSHOT.jar"
  else
    jar="$module-1.11-SNAPSHOT-shaded.jar"
  fi
  cp "$operator/$module/target/$jar" "$operator_context/app/$module/target/$jar"
  cp "$operator/$module/target/$jar" "$tmp/licenses/jars"
done
plugins="$operator/flink-kubernetes-operator/target/plugins"
cp -a "$plugins" "$operator_context/app/flink-kubernetes-operator/target"
cp -a "$plugins" "$tmp/licenses/jars"
license_script="$PWD/$operator/tools/license/collect_license_files.sh"
(cd "$tmp/licenses" && "$license_script" jars "$operator_context/app/tools/license/licenses-output")
cp "$operator/LICENSE" "$operator_context/app"

revision_label="org.opencontainers.image.revision=$sha"
source_label=org.opencontainers.image.source=https://github.com/johnymeng/flink-kubernetes-autoscaling
docker build --build-arg ARTIFACT_STAGE=checked-artifacts \
  --build-context "ci-artifacts=$runtime_context" \
  --label "$revision_label" --label "$source_label" \
  -t "a4s-runtime:$sha" -f images/flink-runtime-a4s/Dockerfile "$tmp/licenses"

docker build --build-arg ARTIFACT_STAGE=checked-artifacts \
  --build-context "ci-artifacts=$operator_context" \
  --label "$revision_label" --label "$source_label" \
  -t "a4s-operator:$sha" -f "$operator/Dockerfile" "$operator"

export MAVEN_OPTS="${MAVEN_OPTS:-} -Dmaven.repo.local=$out/maven-a4s -Xmx3g"
DATASTREAM_FLINK_VERSION=1.18-SNAPSHOT DATASTREAM_FLINK_SCOPE=provided \
  bash images/flink-benchmark-runtime/build.sh --force-datastream-build \
  --runtime-image "a4s-runtime:$sha" --local-image "a4s-benchmark:$sha"

# Compare the library embedded in both images with the freshly tested JNI.
for component in runtime benchmark; do
  container="$(docker create "a4s-$component:$sha")"
  mkdir -p "$tmp/$component/lib"
  if ! docker cp "$container:/opt/flink/lib/." "$tmp/$component/lib" ||
     ! docker cp "$container:/opt/flink/examples/." "$tmp/$component/examples"; then
    docker rm "$container"
    exit 1
  fi
  docker rm "$container"
  python3 - "$tmp/$component" <<'PYTHON'
import sys
from pathlib import Path
from zipfile import ZipFile

image = Path(sys.argv[1])
with ZipFile(image / "lib/flink-dist-1.18-SNAPSHOT.jar") as jar:
    image.with_suffix(".so").write_bytes(jar.read("librocksdbjni-linux64.so"))
if image.name == "benchmark":
    for path in (image / "examples/justin").glob("*.jar"):
        with ZipFile(path) as jar:
            if any(name.startswith(("org/apache/flink/", "org/rocksdb/")) and name.endswith(".class")
                   for name in jar.namelist()):
                raise SystemExit(f"{path.name} embeds classes owned by the Flink runtime")
PYTHON
  cmp "$out/librocksdbjni-linux64.so" "$tmp/$component.so"
  docker run --rm -i --entrypoint bash "a4s-$component:$sha" -ec '
    java -version
    /opt/flink/bin/flink --version
    jni="$(mktemp)"
    cat > "$jni"
    dependencies="$(ldd "$jni")"
    printf "%s\n" "$dependencies"
    if [[ "$dependencies" == *"not found"* ]]; then exit 1; fi
  ' < "$out/librocksdbjni-linux64.so"
done

{
  printf 'revision %s\n' "$sha"
  git submodule status --recursive
  cat "$out"/{maven,compiler-default,jdk-native-default,native-flags-default}.txt "$out/native.sha256"
  (
    cd "$tmp"
    find runtime/lib benchmark/lib benchmark/examples/justin operator/app -name '*.jar' -print0 |
      sort -z | xargs -0 sha256sum
  )
} > "$out/build-provenance.txt"
