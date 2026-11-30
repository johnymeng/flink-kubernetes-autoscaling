#!/usr/bin/env bash
set -euo pipefail
sha="${GITHUB_SHA:?GitHub revision required}"
registry="ghcr.io/${GITHUB_REPOSITORY,,}"
tag="sha-$sha-${GITHUB_RUN_ID:?}-${GITHUB_RUN_ATTEMPT:?}"

for component in runtime operator benchmark; do
  name="$registry-$component"
  image="$name:$tag"
  docker tag "a4s-$component:$sha" "$image"
  docker push "$image"
  digest="$(docker image inspect --format '{{range .RepoDigests}}{{println .}}{{end}}' "$image" |
    awk -F@ -v repo="$name" '$1 == repo {print $2}')"
  [[ "$digest" =~ ^sha256:[a-f0-9]{64}$ ]]
  printf '%s=%s\n%s_name=%s\n' "$component" "$digest" "$component" "$name" >> "$GITHUB_OUTPUT"
  printf '%s %s@%s\n' "$component" "$name" "$digest"
done
