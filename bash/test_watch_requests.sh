#!/bin/bash
set -euo pipefail

cd "$(dirname "$0")"

tail() {
  printf '%s\n' \
    '[INFO] [END REQUEST] [200 (0.1 ms)] 127.0.0.1 GET  /short?query=1 agent' \
    '[INFO] [END REQUEST] [404 (12345.6 ms)] 255.255.255.255 POST /seven agent' \
    '[INFO] [END REQUEST] [500 (123456.7 ms)] 2001:db8:1234:5678::1 GET  /eight agent' \
    '[INFO] [END REQUEST] [500 (1234567.8 ms)] ::1 GET  /long agent' \
    '[INFO] [END REQUEST] [200 (     9.1 ms)] 127.0.0.1       GET  /old agent' \
    '[INFO] [BEGIN REQUEST] 127.0.0.1 GET /ignored'
}
export -f tail

actual=$(bash ./watch_requests.sh)
expected=$(cat <<'EOF'
[INFO] [END REQUEST] [         0.1 ms] 127.0.0.1       GET  /short?query=1
[INFO] [END REQUEST] [404  12345.6 ms] 255.255.255.255 POST /seven
[INFO] [END REQUEST] [500 123456.7 ms] 2001:db8:1234:5678::1 GET  /eight
[INFO] [END REQUEST] [500 1234567.8 ms] ::1             GET  /long
[INFO] [END REQUEST] [         9.1 ms] 127.0.0.1       GET  /old
EOF
)

if [[ "$actual" != "$expected" ]]; then
  printf 'Expected:\n%s\nActual:\n%s\n' "$expected" "$actual" >&2
  exit 1
fi
