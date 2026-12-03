#!/usr/bin/env bash
set -euo pipefail
baseline="${1:?Baseline receipt required}"
candidate="${2:?Candidate receipt required}"
out="${3:?Evidence directory required}"

[[ "${LAB_API:-}" =~ ^https://[^/]+(/[^?#]*)?$ && -n "${LAB_TOKEN:-}" ]]
api="${LAB_API%/}"
request() {
  curl --proto '=https' --fail --silent --show-error --max-time 30 \
    -H "Authorization: Bearer $LAB_TOKEN" "$@"
}

# Reuse the reservation on workflow retries and keep all trials serial on the
# lab service. The server owns the checkout, launch and scoped cleanup.
jq -n --slurpfile baseline "$baseline" --slurpfile candidate "$candidate" \
  --arg reservation "${GITHUB_REPOSITORY:?}/${GITHUB_RUN_ID:?}" \
  '{baseline: $baseline[0], candidate: $candidate[0], reservation: $reservation, pairs: 2}' \
  > "$out/request.json"
response="$(request -H 'Content-Type: application/json' \
  --data-binary "@$out/request.json" "$api/trials")"
id="$(jq -er '.id | select(test("^[A-Za-z0-9_-]+$"))' <<< "$response")"
deadline=$((SECONDS + 4500))
while (( SECONDS < deadline )); do
  request "$api/trials/$id" > "$out/status.json"
  case "$(jq -er '.status' "$out/status.json")" in
    success)
      jq -e '.trials' "$out/status.json" > "$out/trials.json"
      # Evidence links stay relative to the authenticated reservation endpoint.
      while IFS= read -r name; do
        [[ "$name" =~ ^[A-Za-z0-9_-]+\.json$ ]]
        request "$api/trials/$id/evidence/$name" > "$out/$name"
      done < <(jq -er '.[].baseline.evidence, .[].candidate.evidence' "$out/trials.json")
      exit 0
      ;;
    queued|running) sleep 20 ;;
    *) echo "Lab trials failed; see status.json" >&2; exit 1 ;;
  esac
done
echo "Timed out waiting for lab reservation $id" >&2
exit 1
