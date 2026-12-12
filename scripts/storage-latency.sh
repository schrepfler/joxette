#!/usr/bin/env bash
# Set the Toxiproxy latency profile on the `rustfs` proxy (downstream toxics).
#   p0 none | p1 latency 20ms jitter 5ms, 102400 KB/s | p2 latency 80ms jitter 20ms, 25600 KB/s | status
set -euo pipefail

API="${TOXIPROXY_API:-http://localhost:8474}"
PROXY="${TOXIPROXY_PROXY:-rustfs}"

fail() { echo "storage-latency: $*" >&2; exit 1; }

curl -fsS -o /dev/null "$API/version" || fail "Toxiproxy admin API not reachable at $API (docker compose up -d toxiproxy)"

toxics() { curl -fsS "$API/proxies/$PROXY/toxics"; }

clear_toxics() {
  local names name
  names=$(toxics | grep -o '"name":"[^"]*"' | cut -d'"' -f4 || true)
  for name in $names; do
    curl -fsS -X DELETE -o /dev/null "$API/proxies/$PROXY/toxics/$name"
  done
}

add() { # type name attributes-json
  curl -fsS -o /dev/null -X POST "$API/proxies/$PROXY/toxics" \
    -H 'Content-Type: application/json' \
    -d "{\"type\":\"$1\",\"name\":\"$2\",\"stream\":\"downstream\",\"toxicity\":1.0,\"attributes\":$3}" \
    || fail "could not add toxic $2"
}

profile() { # latency jitter bandwidth_kb
  clear_toxics
  add latency latency_downstream "{\"latency\":$1,\"jitter\":$2}"
  add bandwidth bandwidth_downstream "{\"rate\":$3}"
}

case "${1:-}" in
  p0) clear_toxics; echo "p0: no toxics" ;;
  p1) profile 20 5 102400; echo "p1: latency 20ms jitter 5ms, bandwidth 102400 KB/s" ;;
  p2) profile 80 20 25600; echo "p2: latency 80ms jitter 20ms, bandwidth 25600 KB/s" ;;
  status) toxics; echo ;;
  *) echo "usage: $0 p0|p1|p2|status" >&2; exit 2 ;;
esac
