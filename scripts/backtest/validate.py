"""Check the replay engine: re-run each day with that day's real bracket and compare with the paper trades.csv.
A good engine reproduces nearly every entry (2026-11-28: 147/150; 11/05 differs because of a mid-day restart).

  TRADE_JEV_ROOT=~/trade-jev uv run python scripts/backtest/validate.py [--last YYYY-MM-DD]
"""
import csv, glob
from collections import defaultdict
import replay as J

args = J.cli(__doc__)
days = J.load_days(args.last)
act = defaultdict(list)
for f in glob.glob(J.ROOT + "/runs/live-20*/jev*/trades.csv"):
    for r in csv.DictReader(open(f)):
        if r["day"] <= args.last:
            act[r["day"]].append(r)
tot_a = tot_r = match = n_a = n_r = 0
for d, D in days.items():
    tr = J.run_day(D, J.P(J.BASE, tp=D["real_tp"], sl=D["real_sl"]))
    a = act[d]
    sa = sum(float(r["points"]) for r in a); sr = sum(t["pts"] + J.COST_PTS for t in tr)
    ea = {(int(r["entry_ns"]) // 10**9, int(r["side"])) for r in a}; er = {(t["entry_ns"] // 10**9, t["side"]) for t in tr}
    m = len(ea & er); match += m; n_a += len(a); n_r += len(tr); tot_a += sa; tot_r += sr
    print(d, f"actual {len(a)} tr {sa:+.1f} | replay {len(tr)} tr {sr:+.1f} | same entries {m}")
print(f"TOTAL actual {n_a} {tot_a:+.1f} | replay {n_r} {tot_r:+.1f} | matched entries {match}")
