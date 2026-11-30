#!/usr/bin/env bash
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
fixture="$(mktemp -d)"
trap 'rm -rf "$fixture"' EXIT
mkdir -p "$fixture/nexmark/nexmark-flink/target"
printf 'older jar\n' > "$fixture/nexmark/nexmark-flink/target/nexmark-flink-0.3-SNAPSHOT.jar"
cat > "$fixture/mvn" <<'MOCK'
#!/usr/bin/env bash
printf '%s\n' "$*" >> "$CALL_LOG"
exit 42
MOCK
chmod +x "$fixture/mvn"

status=0
PATH="$fixture:$PATH" CALL_LOG="$fixture/calls" NEXMARK_SOURCE_DIR="$(realpath --relative-to="$PWD" "$fixture/nexmark")" \
  bash images/flink-benchmark-runtime/scripts/build-nexmark-sql-jars.sh || status=$?

[[ "$status" -eq 42 ]]
[[ "$(wc -l < "$fixture/calls")" -eq 1 ]]
grep -Fq -- '-am clean package' "$fixture/calls"
