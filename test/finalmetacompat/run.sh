#!/usr/bin/env bash
# Compatibility matrix for the opt-in final-metadata extension of stream protocol v1.
#
# Builds the harness service and probe against the previous release (default v1.5.0, extracted with git archive)
# and against this checkout, then downloads the same stream in every combination against an isolated local NATS:
#   servers: old (v1.5.0), new (endpoint offers final metadata)
#   probes:  old client library, new client library not asking, new client library asking
# Every cell must deliver the same verified bytes; final metadata may appear only where both sides are new and the
# probe asked, and a probe that asked an old server must be told it was not agreed.
#
# usage: NATS_URL=nats://127.0.0.1:14222 test/finalmetacompat/run.sh [previous-ref]
# Use only a NATS server you started for this purpose.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../.." && pwd)
ref=${1:-v1.5.0}
url=${NATS_URL:-nats://127.0.0.1:14222}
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
go build -modfile="$work/go.new.mod" -tags newlib -o "$work/probe-new" ./probe
rm -f out/*.json
for server in old new; do
  "$work/server-$server" -url "$url" > "$work/server-$server.log" 2>&1 &
  pid=$!
  for _ in $(seq 50); do grep -q READY "$work/server-$server.log" && break; sleep 0.1; done
  "$work/probe-old" -url "$url" > "out/server-$server-probe-old.json"
  "$work/probe-new" -url "$url" > "out/server-$server-probe-new-noask.json"
  "$work/probe-new" -url "$url" -ask > "out/server-$server-probe-new-ask.json"
  kill $pid; wait $pid 2>/dev/null || true
done
python3 - <<'PY'
import json, glob, os, sys
cells = {os.path.basename(f)[:-5]: json.load(open(f)) for f in sorted(glob.glob("out/*.json"))}
base = cells["server-old-probe-old"]
bad = 0
for name, c in cells.items():
    asked_new = name == "server-new-probe-new-ask"
    checks = {
        "no error": c["error"] == "<nil>" and c["serviceError"] is None,
        "bytes and sha256 as baseline": (c.get("bytes"), c.get("sha256")) == (base["bytes"], base["sha256"]),
        "received MD5 as baseline": c.get("receivedMD5") == base["receivedMD5"],
        "accept headers as baseline": c.get("acceptHeaders") == base["acceptHeaders"],
    }
    if "finalMetadata" in c:  # new client library
        checks["final metadata agreed only new-new when asked"] = c["finalMetadata"] == asked_new
        checks["trailer only when agreed"] = ("trailerMD5" in c) == asked_new
        if asked_new:
            checks["trailer MD5 = MD5 of the bytes received"] = c["trailerMD5"] == c["receivedMD5"]
    failed = [k for k, v in checks.items() if not v]
    bad += len(failed)
    extra = f"finalMetadata={c.get('finalMetadata', 'n/a (old client)')} trailerMD5={c.get('trailerMD5', '-')}"
    print(f"{name:32s} {'ok' if not failed else 'FAIL ' + ', '.join(failed)}  bytes={c.get('bytes')} {extra}")
print(f"cells: {len(cells)}, failed checks: {bad}")
sys.exit(1 if bad else 0)
PY
