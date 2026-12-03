#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../../../scripts/env.sh"

NEXMARK_JAR="${NEXMARK_SOURCE}/nexmark-flink/target/nexmark-flink-0.3-SNAPSHOT.jar"

mvn -f "${NEXMARK_SOURCE}/pom.xml" \
  -pl nexmark-flink -am clean package \
  -Dmaven.test.skip=true \
  -Dassembly.skipAssembly=true \
  -Dflink.version="${NEXMARK_FLINK_VERSION}"

if [[ ! -s "${NEXMARK_JAR}" ]]; then
  echo "Nexmark jar not found: ${NEXMARK_JAR}" >&2
  exit 1
fi

# The pinned Kafka fork has an inherited formatting baseline. CI checks the
# owned build wrapper and still requires the fork's Maven package to succeed.
mvn -f "${CUSTOM_KAFKA_CONNECTOR_SOURCE}/pom.xml" \
  -pl flink-sql-connector-kafka -am clean package \
  -Dmaven.test.skip=true \
  -DskipTests \
  -Dspotless.check.skip=true \
  -Dcheckstyle.skip \
  -Dflink.version="${NEXMARK_FLINK_VERSION}"
