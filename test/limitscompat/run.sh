#!/usr/bin/env bash
# Compatibility matrix for opt-in request limits (adapted from the streaming branch's test/streamcompat).
#
# Builds the same harness service and probe against the legacy release
# (default v1.4.47, extracted with git archive) and against this checkout,
# then runs every pair against an isolated local NATS server:
#   servers: old, new (limits never set), new (SetRequestLimits(RequestLimits{})), new (limits on)
#   probes:  old client library, new client library
# and compares each cell with old-probe-vs-old-server.
#
# usage: NATS_URL=nats://127.0.0.1:14222 NATS_MONITOR=http://127.0.0.1:18222 test/streamcompat/run.sh [legacy-ref]
# Use only a NATS server you started for this purpose.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../.." && pwd)
ref=${1:-v1.4.47}
url=${NATS_URL:-nats://127.0.0.1:14222}
monitor=${NATS_MONITOR:-http://127.0.0.1:18222}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/legacy" "$here/out"
git -C "$repo" archive "$ref" | tar -x -C "$work/legacy"
cd "$here"
export GOWORK=off GOFLAGS=-mod=mod
cp go.mod "$work/go.old.mod"; cp go.mod "$work/go.new.mod"
go mod edit -modfile="$work/go.old.mod" -replace "github.com/transactrx/nats-service=$work/legacy"
go mod edit -modfile="$work/go.new.mod" -replace "github.com/transactrx/nats-service=$repo"
go mod tidy -modfile="$work/go.old.mod" >/dev/null 2>&1
go mod tidy -modfile="$work/go.new.mod" >/dev/null 2>&1
go build -modfile="$work/go.old.mod" -o "$work/server-old" ./server
go build -modfile="$work/go.new.mod" -tags newlib -o "$work/server-new" ./server
go build -modfile="$work/go.old.mod" -o "$work/probe-old" ./probe
go build -modfile="$work/go.new.mod" -o "$work/probe-new" ./probe
echo "nats.go: old $(grep 'nats-io/nats.go ' "$work/go.old.mod" | awk '{print $2}'), new $(grep 'nats-io/nats.go ' "$work/go.new.mod" | awk '{print $2}')" > out/versions.txt
rm -f out/*.json out/subs-*.txt
for variant in old new-unset new-zero new-on; do
  case $variant in
    old) bin=$work/server-old; args=() ;;
    new-unset) bin=$work/server-new; args=() ;;
    new-zero) bin=$work/server-new; args=(-limits zero) ;;
    new-on) bin=$work/server-new; args=(-limits on) ;;
  esac
  for probe in old new; do
    log=$work/server-$variant-$probe.log
    APPID=compat-$variant "$bin" -url "$url" ${args[@]+"${args[@]}"} > "$log" 2>&1 &
    pid=$!
    for _ in $(seq 50); do grep -q READY "$log" && break; sleep 0.1; done
    curl -s "$monitor/connz?subs=detail&limit=1000" | python3 -c '
import sys, json, re
d = json.load(sys.stdin)
subs = []
for c in d["connections"]:
    if c.get("name", "").startswith("compat-'$variant'"):
        subs += ["%s queue=%s conn=%s" % (re.sub(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", "<uuid>", s["subject"]), s.get("qgroup", "-"), c["name"]) for s in c.get("subscriptions_list_detail", [])]
print("\n".join(sorted(subs)))' > out/subs-$variant-$probe.txt
    "$work/probe-$probe" -url "$url" | sed -n '/^{/,$p' > out/probe-$probe-vs-$variant.json
    kill $pid; wait $pid 2>/dev/null || true
  done
done
python3 compare.py
