#!/usr/bin/env bash
set -euo pipefail
id="${1:?Usage: fetch-release.sh RELEASE_RUN_ID OUTPUT_DIR}"
out="${2:?Output directory required}"
repo="${GITHUB_REPOSITORY:?}"
[[ "$id" =~ ^[1-9][0-9]*$ ]]
mkdir -p "$out"
run="$(gh api "repos/$repo/actions/runs/$id")"
sha="$(jq -er --arg repo "$repo" '
  select(.event == "push" and .head_branch == "main" and .conclusion == "success")
  | select(.path == ".github/workflows/release.yml" and .head_repository.full_name == $repo)
  | .head_sha | select(test("^[0-9a-f]{40}$"))
' <<< "$run")"
attempt="$(jq -er '.run_attempt' <<< "$run")"
gh run download "$id" --repo "$repo" --name "a4s-release-$attempt" --dir "$out"
(cd "$out" && sha256sum --check SHA256SUMS)
jq -e --arg sha "$sha" --arg repo "ghcr.io/${repo,,}" '
  .revision == $sha and
  (.images | keys == ["benchmark", "operator", "runtime"]) and
  (.images | to_entries | all(
    .value | startswith($repo + "-") and test("@sha256:[a-f0-9]{64}$")
  ))
' "$out/release.json" >/dev/null
for component in benchmark operator runtime; do
  image="$(jq -er --arg component "$component" '.images[$component]' "$out/release.json")"
  [[ "${image%@*}" == "ghcr.io/${repo,,}-$component" ]]
  printf '%s=%s\n' "$component" "$image" >> "$GITHUB_OUTPUT"
done
printf 'revision=%s\n' "$sha" >> "$GITHUB_OUTPUT"
