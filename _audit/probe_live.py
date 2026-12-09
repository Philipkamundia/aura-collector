"""
Wait for an FC 26 match to actually be in play, then dump the fields the
collector needs to derive the half correctly: SC subkeys, period markers,
and whether the clock pauses at 45:00.
Runs in the background; writes probe_live.json when done.
"""
import os, sys, json, time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
here = os.path.dirname(os.path.abspath(__file__))
for line in open(os.path.join(here, os.pardir, ".env"), encoding="utf-8"):
    line = line.strip()
    if line and not line.startswith("#") and "=" in line:
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip())

import requests
import config

s = requests.Session()
s.headers.update({"User-Agent": "Mozilla/5.0", "Accept": "application/json"})

BASE = config.API_BASE_URL


def feed():
    r = s.get(
        f"{BASE}/service-api/LiveFeed/Get1x2_VZip"
        f"?sports={config.SPORTS_ID}&count=200&lng=en&gr=666&mode=4"
        f"&country={config.COUNTRY_ID}&partner={config.PARTNER_ID}"
        f"&getEmpty=true&virtualSports=true&noFilterBlockEvent=true",
        timeout=12,
    ).json()
    return [e for e in r.get("Value", []) if "FC 26" in e.get("L", "")]


def detail(mid):
    return s.get(
        f"{BASE}/service-api/LiveFeed/GetGameZip"
        f"?id={mid}&lng=en&cfview=0&isSubGames=true&GroupEvents=true"
        f"&allEventsGroupSubGames=true&countevents=250&partner={config.PARTNER_ID}",
        timeout=12,
    ).json().get("Value", {})


deadline = time.time() + 3600
samples = []
target = None
while time.time() < deadline:
    try:
        for e in feed():
            sc = e.get("SC", {}) or {}
            status = sc.get("I") or sc.get("CPS", "")
            fs = sc.get("FS", {}) or {}
            if status not in ("Pre-match bets", "Pre-game betting", ""):
                target = e["I"]
                print(f"live candidate {target} status={status} ts={sc.get('TS')} "
                      f"score={fs.get('S1')}-{fs.get('S2')}", flush=True)
                break
    except Exception as ex:
        print("feed error", ex, flush=True)
    if target:
        break
    time.sleep(15)

if not target:
    print("no live FC26 match found within an hour", flush=True)
    sys.exit(0)

v = detail(target)
sc = v.get("SC", {})
print("=== LIST vs DETAIL for a live match ===", flush=True)
print("detail SC keys:", sorted(sc.keys()), flush=True)
print("detail SC (no GE):", flush=True)
print(json.dumps({k: val for k, val in sc.items() if k != "G"}, indent=1)[:2500], flush=True)
print("detail top-level H-ish keys:", flush=True)
for k in sorted(v.keys()):
    if "H" in k.upper() and k != "GE":
        print("   ", k, "=", json.dumps(v[k])[:160], flush=True)

print(f"\n=== clock trace for {target} (poll every 20s until past 50:00) ===", flush=True)
end = time.time() + 4800
trace = []
while time.time() < end:
    try:
        d = detail(target)
        dsc = d.get("SC", {}) or {}
        fs = dsc.get("FS", {}) or {}
        row = {
            "t": int(time.time()),
            "ts": dsc.get("TS"),
            "status": dsc.get("I"),
            "s": f"{fs.get('S1', 0)}-{fs.get('S2', 0)}",
            "hmh": d.get("HMH"),
            "gs": dsc.get("GS"),
            "sls": dsc.get("SLS"),
            "td": dsc.get("TD"),
            "ps": dsc.get("PS"),
        }
        trace.append(row)
        if len(trace) % 6 == 1:
            print(f"  ts={row['ts']} status={row['status']} score={row['s']}", flush=True)
        if row["status"] == "Match finished" or (row["ts"] or 0) > 3000:
            break
    except Exception as ex:
        print("  poll error", ex, flush=True)
    time.sleep(20)

ts_values = [r["ts"] for r in trace if r["ts"] is not None]
plateau = {}
for x in ts_values:
    plateau[x] = plateau.get(x, 0) + 1
stuck = {k: v for k, v in plateau.items() if v >= 4}
print("\n=== clock plateaus (same TS >=4 consecutive-ish polls) ===", flush=True)
print("  ", sorted(stuck.items())[:20], flush=True)
print("  distinct TS values:", len(set(ts_values)), "max TS:", max(ts_values, default=0), flush=True)
print("  half markers seen:", {json.dumps(r["gs"]) for r in trace}, flush=True)
json.dump({"match_id": target, "detail_SC": {k: val for k, val in sc.items() if k != "G"},
           "detail_keys": sorted(v.keys()), "trace": trace},
          open(os.path.join(here, "probe_live.json"), "w"), indent=1, default=str)
print("wrote probe_live.json", flush=True)
