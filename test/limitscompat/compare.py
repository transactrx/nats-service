"""Compare every matrix cell with the legacy baseline (old client vs old server)."""
import json, sys
from collections import OrderedDict

def load(name):
    d = json.load(open(f"out/{name}.json"))
    for k, v in d.items():
        if k.startswith("discovery/_stats-reply") and " body={" in v:
            head, body = v.split(" body=", 1)
            j = json.loads(body.replace("<latency>", "null"), object_pairs_hook=OrderedDict)
            if "endpoints" in j:
                j["endpoints"] = sorted(j["endpoints"], key=lambda e: e["subject"])
            d[k] = head + " body=" + json.dumps(j, separators=(",", ":"))
    return d

def subs(name):
    return open(f"out/{name}.txt").read().replace("compat-" + name.split("-", 1)[1].rsplit("-", 1)[0], "compat-<variant>")

base = load("probe-old-vs-old")
print(f"baseline: {len(base)} probes (legacy client {sys.argv[1] if len(sys.argv) > 1 else 'v1.4.47'} -> legacy server)")
ok = True
for cell in ["probe-new-vs-old", "probe-old-vs-new-unset", "probe-new-vs-new-unset", "probe-old-vs-new-zero",
             "probe-new-vs-new-zero", "probe-old-vs-new-on", "probe-new-vs-new-on"]:
    d = load(cell)
    diff = sorted(k for k in set(base) | set(d) if base.get(k) != d.get(k))
    print(f"{cell}: {len(diff)} differing probe(s){': ' + ', '.join(diff) if diff else ''}")
    ok &= not diff
base_subs = subs("subs-old-old")
for cell in ["subs-old-new", "subs-new-unset-old", "subs-new-unset-new", "subs-new-zero-old", "subs-new-zero-new",
             "subs-new-on-old", "subs-new-on-new"]:
    same = subs(cell) == base_subs
    print(f"{cell}: subscriptions identical to the legacy server's: {same}")
    ok &= same
sys.exit(0 if ok else 1)
