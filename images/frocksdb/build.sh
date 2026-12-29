#!/usr/bin/env bash
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../../scripts/env.sh"

IMAGE_NAME="rocksdb-builder-jammy"

# This version of rocksdb must be built on Ubuntu 22.04 due to dependency on glibc 2.35
# We use a lightweight Docker image to ensure consistency
# AGENT NOTE: MUST FIX: Sends CWD (.) as Docker build context despite zero COPY instructions,
# runs container as root (leaving root-owned files in java/target), omits
# DISABLE_WARNING_AS_ERROR=1 in docker-build-linux-ubuntu.sh, and uses unquoted glob `cp`.
docker build -t ${IMAGE_NAME} -f ${REPO_ROOT}/images/frocksdb/Dockerfile .
docker run --rm \
    -v "${FROCKSDB_SOURCE}:/rocksdb-host:ro" \
    -v "${FROCKSDB_SOURCE}/java/target:/rocksdb-java-target" \
    -e DEBUG_LEVEL=0 \
    --entrypoint /rocksdb-host/java/crossbuild/docker-build-linux-ubuntu.sh \
    ${IMAGE_NAME}

cp ${FROCKSDB_SOURCE}/java/target/rocksdbjni-*-linux*.jar "${FLINK_RUNTIME_A4S_SOURCE}/"