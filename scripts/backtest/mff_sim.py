"""Rebuild of the 11/17 'Jev 150K Trajectories' sim on current data (through 11/26) and current account settings."""
import csv, datetime as dt, glob, os, random, statistics as st, json, sys
from collections import defaultdict
from multiprocessing import Pool

by = defaultdict(list)
ROOT = os.environ.get("TRADE_JEV_ROOT", os.path.expanduser("~/trade-jev"))
LAST = sys.argv[sys.argv.index("--last") + 1] if "--last" in sys.argv else (dt.date.today() - dt.timedelta(days=1)).isoformat()
for f in sorted(glob.glob(f"{ROOT}/runs/live-20*/jev*/trades.csv")):
    for r in csv.DictReader(open(f)):
        if r["day"] <= LAST:
            by[r["day"]].append(float(r["points"]))
DAYS = list(by.values()); ALL = [x for d in DAYS for x in d]
MU = st.mean(ALL); SD = st.stdev(ALL); N = len(ALL); SE = SD / N ** 0.5
SLIP = 1.0                      # pts per trade, copy fills vs paper
DD = 4500; TGT = 9000; BUF = 4600; FEE = 0.78; EVALFEE = 400; ND = 252; CAP = 4500
PLANS = {   # eval size (MNQ-equivalent), eval daily limit, funded size before / after the buffer locks
    "std": dict(label="6 MNQ eval", ev=6, ev_dll=2250, f1=3, f2=5),
    "agg": dict(label="1 NQ eval", ev=10, ev_dll=3000, f1=3, f2=5),
}

def run(edge, rng, p):
    shift = edge - MU - SLIP; phase = "eval"; bal = hwm = 0.0; best = 0.0; paid = 0.0; fees = EVALFEE; locked = False
    traj = []; blown = 0; fday = None
    for day in range(ND):
        if phase == "eval": n, dll = p["ev"], p["ev_dll"]
        else: n = p["f2"] if locked else p["f1"]; dll = 375 * n
        dp = 0.0; dead = False
        for pts in rng.choice(DAYS):
            x = (pts + shift) * 2 * n - FEE * n
            if dp + x <= -dll: x = -dll - dp
            dp += x; bal += x
            if phase == "funded":
                hwm = max(hwm, bal)
                if hwm >= BUF + 100: locked = True
            fl = 100.0 if (phase == "funded" and locked) else hwm - DD
            if bal <= fl: dead = True; break
            if dp <= -dll: break
            if phase == "eval" and dp >= CAP: break
        if dead:
            blown += 1; phase = "eval"; bal = hwm = best = 0.0; locked = False; fees += EVALFEE
        elif phase == "eval":
            hwm = max(hwm, bal); best = max(best, dp)
            if bal >= TGT and best <= 0.5 * bal:
                phase = "funded"; bal = hwm = 0.0; fday = fday if fday is not None else day
        else:
            if bal >= BUF + 500:
                w = bal - BUF; paid += 0.9 * w; bal -= w
        traj.append(paid - fees)
    return traj, blown, fday

T_NOW = round(MU / SE, 2); T_HALF = round(MU / SE / 2, 2)
TS = [0, 0.5, 1.0, T_HALF, 2.0, T_NOW]

def series(args):
    key, t = args
    p = PLANS[key]; edge = t * SE; rng = random.Random(7); R = [run(edge, rng, p) for _ in range(3000)]
    col = lambda d: sorted(r[0][d] for r in R)
    p10, p50, p90 = [], [], []
    for d in range(ND):
        c = col(d); p10.append(round(c[300])); p50.append(round(c[1500])); p90.append(round(c[2700]))
    fd = sorted(r[2] for r in R if r[2] is not None)
    return key, {"t": t, "edge": round(edge, 2), "now": t == T_NOW, "half": t == T_HALF, "p10": p10, "p50": p50, "p90": p90,
                 "p_blow": round(sum(r[1] > 0 for r in R) / len(R), 3), "avg_blow": round(st.mean(r[1] for r in R), 2),
                 "funded_med": (fd[len(fd) // 2] + 1) if fd else None, "p_funded": round(len(fd) / len(R), 3)}

if __name__ == "__main__":
    out = {"meta": {"n_trades": N, "n_days": len(DAYS), "mu": MU, "sd": SD, "se": SE, "slip": SLIP},
           "plans": {k: {"label": v["label"], "series": []} for k, v in PLANS.items()}}
    jobs = [(k, t) for k in PLANS for t in TS]
    with Pool(8) as pool:
        for key, s in pool.map(series, jobs):
            out["plans"][key]["series"].append(s)
            print(key, s["t"], s["edge"], [s["p50"][d] for d in (20, 62, 125, 251)], s["p10"][251], s["p90"][251],
                  s["p_blow"], s["avg_blow"], s["funded_med"], s["p_funded"], flush=True)
    print("meta", out["meta"])
    json.dump(out, open(sys.argv[1], "w"), separators=(",", ":"))
