# A4S CI and release

| Workflow | Trigger | What it verifies or publishes |
| --- | --- | --- |
| A4S CI | Pull requests to `main` and merge queue candidates | Lint, offline tooling, native and JNI tests, the matching Java stack, benchmark packaging, and Kubernetes checkpoint and rescale smoke |
| A4S Nightly | Daily at 07:23 UTC or dispatch on `main` | ASan/UBSan and TSan, expanded Flink recovery and operator integration tests, and Java and Python coverage reports |
| A4S Release | Push to protected `main` | Revalidates the merged revision before publishing three GHCR images and their attestations and checksums |
| A4S Lab Validation | Maintainer dispatch on `main` | Pulls and smoke-tests the published digests. A baseline run ID also requests matched trials in the reserved lab. |

## Reproduce the checks

Use a clean Linux amd64 checkout, Java 11, Python 3.12, Docker with BuildKit, and
the pinned recursive submodules. The JNI used by Maven needs the host
Snappy runtime (`libsnappy1v5` on Ubuntu). Use a fresh output directory.
Store build outputs outside the checkout. The A4S Maven repository lives
under that output directory. The pipeline starts with cold native and Maven
builds so identical snapshot coordinates always refer to the current sources.

```bash
git -c url.https://github.com/.insteadOf=git@github.com: submodule update --init --recursive
python3 -m venv /tmp/a4s-ci-venv
source /tmp/a4s-ci-venv/bin/activate
python3 -m pip install -r scripts/ci/requirements.txt
out="$(mktemp -d)"
for tool_group in lint build cluster; do
  scripts/ci/install-tools.sh "$out/bin" "$tool_group"
done
export PATH="$out/bin:$PATH"
base="$(git merge-base origin/main HEAD)"
scripts/ci/lint.sh "$base"
scripts/ci/check-manifests.sh
scripts/ci/test-tooling.sh
scripts/ci/check-java-style.sh "$base"
scripts/ci/test-native.sh default "$out/native"
scripts/ci/test-java.sh "$out/native"
scripts/ci/package-stack.sh "$out/native"
sha="$(git rev-parse HEAD)"
scripts/ci/stateful-smoke.sh "a4s-benchmark:$sha" "a4s-operator:$sha" "$out/smoke"
```

The lint job checks changed owned files. The pinned clang-format checks
added native lines from
the merge base. Spotless and Checkstyle retain their independent Flink and
operator configurations. The schema check validates the rendered operator
chart against Kubernetes and cloud FlinkDeployment fixtures against the
CRD from that chart. Offline Python discovery also exercises all 54
cloud query and policy combinations.

The [suite inventory](../scripts/ci/test-suites.yaml) lists the minimum
required tests. The runtime installs the matching SNAPSHOT artifacts,
then executes selected tests. The PR operator gate runs the required autoscaler,
Flink service and native-memory suites. The full autoscaler baseline returned eight existing
failures during rollout. Nightly runs the broader operator suites and
publishes the focused coverage before starting them. The report verifier
requires every named suite and selected method pattern to execute tests. The PR
scheduler selection covers resource matching and applied profiles. The
broader baseline includes an execution-graph test that can wait indefinitely
for task submissions. The native job checks the three Google
Test reports and loads JNI from the JAR under test. The stack verifies the
native SHA-256 after transport, Maven install, and image packaging.

The kind smoke test installs the selected chart and runs a deterministic
RocksDB-backed workload in QuickMRC and SHARDS modes. It checks committed
output after the initial checkpoint, a native P1-to-P4 rescale, and a
same-parallelism memory-change restore. It records the REST checkpoint
and applied-resource responses and removes the temporary cluster.

For the broader nightly Java tests, pass `nightly` to
`scripts/ci/test-java.sh`. Use `asan-ubsan` or `tsan` with a separate
output directory for native sanitizer reports. Run
`scripts/ci/test-tooling.sh --coverage` for Python coverage.
Coverage reports establish a baseline before any threshold is enforced.

## Main rules and first rollout

GitHub registers **a4s-merge-gate** after the PR workflow reports it.
After the first complete hosted pass, update the existing `main` ruleset to
require that check from GitHub Actions with the strict up-to-date setting.
Keep one approving review, enable stale approval dismissal and require
resolution of review conversations. The gate requires successful results
from every dependency, including the isolated cluster test. The PR workflow
also handles `merge_group` if the repository enables a merge queue.

The change-scoped linters operate immediately. CI runs the full required
validation chain on every PR while the team measures runner duration. Narrower
execution and a changed-line coverage threshold can follow a reviewed
baseline. New Java tests should follow the behavioral contracts in the
owning module.

## Release and lab promotion

Download the `a4s-release-<attempt>` artifact from a successful
A4S Release run. It contains `release.json`, `build-provenance.txt`, and
`SHA256SUMS`. The release records the checkout and submodule SHAs,
toolchain versions, JAR and JNI hashes, and all three GHCR digest references.
The image tags include the merged commit and run attempt for lookup.
Deploy using the digest fields in `release.json`.

From `main`, dispatch **A4S Lab Validation** with that release run ID to
verify the attested images in kind. Supply the previous compatible release
run ID as `baseline_run_id` to request two matched pairs in the lab.
The lab job uses the protected `a4s-lab` environment. Set its
`A4S_LAB_API` variable and `A4S_LAB_TOKEN` secret to an approved lab
service with access to the reserved resources. PR code runs on hosted
runners with read-only repository permissions.

The lab service accepts `POST /trials` with the two release manifests,
a retry-stable reservation key, and the requested pair count. It returns an
ID and serves `GET /trials/<id>` with `queued`, `running`, `success`, or a
failure status. On success its `trials` array contains one object per pair.
Each pair includes a shared `settings` object and `baseline` and `candidate`
records with `status`, `images`, `run_id`, and the `evidence` JSON filename.
The service returns that file from `GET /trials/<id>/evidence/<filename>`.

Configure the service to reserve the isolated cluster and broker across all
workers, verify the selected images and workload before launch, use the
[standard Nexmark runner](../experiments/README.md), and clean up only the
owned runs. Use matched conditions, capture actual offered and processed
rates, backlog, tail latency, resource usage, native rescale timings and
checkpoint recovery, and keep the per-run raw data with the evidence. The
job writes `promotion.json` after validating the lab evidence. It identifies
the tested image set for the benchmark environment.
