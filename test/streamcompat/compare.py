"""Compare every matrix cell with the legacy baseline (old client vs old server)."""
import json, re, sys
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

base = load("probe-old-vs-old")
print(f"baseline: {len(base)} probes (legacy client v1.4.47 -> legacy server v1.4.47)")
expected_stream_diffs = {"client/stream-subject-from-legacy-client", "discovery/_api_docs-json",
                         "discovery/_discovery.all", "discovery/_stats-reply-0", "discovery/_stats-reply-1", "raw/api-docs"}
ok = True
for cell in ["probe-new-vs-old", "probe-old-vs-new-off", "probe-new-vs-new-off", "probe-old-vs-new-on", "probe-new-vs-new-on"]:
    d = load(cell)
    diff = sorted(k for k in set(base) | set(d) if base.get(k) != d.get(k))
    streaming = cell.endswith("new-on")
    unexpected = [k for k in diff if not (streaming and k in expected_stream_diffs)]
    print(f"{cell}: {len(diff)} differing probe(s); unexpected: {unexpected or 'none'}")
    ok &= not unexpected
    if streaming:
        old_docs = json.loads(base["discovery/_api_docs-json"], object_pairs_hook=OrderedDict)
        new_docs = json.loads(d["discovery/_api_docs-json"], object_pairs_hook=OrderedDict)
        extra = [k for k in new_docs if k not in old_docs]
        same_prefix = list(new_docs.items())[:len(old_docs)] == list(old_docs.items())
        print(f"   _api_docs: legacy fields identical and in the same order: {same_prefix}; added keys: {extra}; endpoints unchanged: {new_docs['endpoints'] == old_docs['endpoints']}")
        ok &= same_prefix and extra == ["streams"]
        old_d = json.loads(base["discovery/_discovery.all"], object_pairs_hook=OrderedDict)
        new_d = json.loads(d["discovery/_discovery.all"], object_pairs_hook=OrderedDict)
        print(f"   _discovery.all: legacy fields identical: {list(new_d.items())[:len(old_d)] == list(old_d.items())}; added: { {k: new_d[k] for k in new_d if k not in old_d} }")
        ok &= list(new_d.items())[:len(old_d)] == list(old_d.items())
        def inst(dd):
            for k, v in dd.items():
                if k.startswith("discovery/_stats-reply") and '"instanceId"' in v:
                    return json.loads(v.split(" body=", 1)[1], object_pairs_hook=OrderedDict)
        so, sn = inst(base), inst(d)
        legacy_eps = [e for e in sn["endpoints"] if "_.stream." not in e["subject"]]
        print(f"   _stats: legacy endpoint entries identical: {legacy_eps == so['endpoints']}; added endpoint entries: {[e['subject'] for e in sn['endpoints'] if '_.stream.' in e['subject']]}; added keys: {[k for k in sn if k not in so]}")
        ok &= legacy_eps == so["endpoints"]
        print(f"   legacy client on a stream subject: {d['client/stream-subject-from-legacy-client']}")
sys.exit(0 if ok else 1)
