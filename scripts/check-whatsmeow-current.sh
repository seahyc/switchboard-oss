#!/usr/bin/env bash
# Fail when the pinned whatsmeow is too far behind its upstream main branch.
#
# WhatsApp changes its protocol without notice. A whatsmeow pinned a few months
# back first stops pairing and then stops receiving messages, so a release built
# from a stale pin is broken on arrival. CI warns about staleness; a tagged
# release refuses to build past the limit.
#
# Usage: scripts/check-whatsmeow-current.sh [--max-age-days N] [--warn-only]
set -euo pipefail

max_age_days=21
warn_only=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --max-age-days) max_age_days="${2:?--max-age-days needs a number}"; shift 2 ;;
    --warn-only) warn_only=1; shift ;;
    -h|--help) sed -n '2,10p' "$0"; exit 0 ;;
    *) echo "unknown option: $1" >&2; exit 2 ;;
  esac
done

module=go.mau.fi/whatsmeow
pinned_version="$(go list -m -f '{{.Version}}' "$module")"
pinned_time="$(go list -m -f '{{.Time.UTC.Format "2006-01-02T15:04:05Z"}}' "$module")"
latest_version="$(go list -m -f '{{.Version}}' "$module@main")"
latest_time="$(go list -m -f '{{.Time.UTC.Format "2006-01-02T15:04:05Z"}}' "$module@main")"

to_epoch() {
  # GNU date first, then BSD date (macOS runners).
  date -u -d "$1" +%s 2>/dev/null || date -u -j -f '%Y-%m-%dT%H:%M:%SZ' "$1" +%s
}

behind_days=$(( ( $(to_epoch "$latest_time") - $(to_epoch "$pinned_time") ) / 86400 ))
echo "whatsmeow pinned:   $pinned_version ($pinned_time)"
echo "whatsmeow upstream: $latest_version ($latest_time)"

if [[ "$pinned_version" == "$latest_version" || "$behind_days" -le 0 ]]; then
  echo "whatsmeow is current."
  exit 0
fi
if [[ "$behind_days" -le "$max_age_days" ]]; then
  echo "whatsmeow is $behind_days day(s) behind upstream (limit $max_age_days)."
  exit 0
fi

message="whatsmeow is $behind_days days behind upstream (limit $max_age_days). Run: go get $module@main && go mod tidy"
if [[ "$warn_only" == 1 ]]; then
  echo "::warning::$message"
  exit 0
fi
echo "::error::$message" >&2
exit 1
