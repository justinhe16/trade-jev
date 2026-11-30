"""Jev's live paper record: t per trade and per day, with one-sided p-values, overall and for the 40/75 bracket era.

  TRADE_JEV_ROOT=~/trade-jev uv run python scripts/backtest/tstat.py [--last YYYY-MM-DD]

t = mean / (SD / sqrt(n)). p = chance pure luck (true edge 0) shows a record at least this good; it is not
"the chance it was luck", and re-checking repeatedly / choosing the bracket on the same data flatter it.
"""
import csv, glob, math, statistics as st
from collections import defaultdict
import replay as J

def t_sf(t, df):
    """One-sided Student-t tail via the regularized incomplete beta (no scipy)."""
    x = df / (df + t * t); a, b = df / 2, 0.5
    qab, qap, qam = a + b, a + 1, a - 1; c, d = 1.0, 1 - qab * x / qap; d = 1 / d; h = d
    for m in range(1, 300):
        m2 = 2 * m; aa = m * (b - m) * x / ((qam + m2) * (a + m2)); d = 1 / (1 + aa * d); c = 1 + aa / c; h *= d * c
        aa = -(a + m) * (qab + m) * x / ((a + m2) * (qap + m2)); d = 1 / (1 + aa * d); c = 1 + aa / c; h *= d * c
    ib = math.exp(math.lgamma(a + b) - math.lgamma(a) - math.lgamma(b) + a * math.log(x) + b * math.log(1 - x)) * h / a
    return ib / 2 if t > 0 else 1 - ib / 2

args = J.cli(__doc__)
by = defaultdict(list)
for f in sorted(glob.glob(J.ROOT + "/runs/live-20*/jev*/trades.csv")):
    for r in csv.DictReader(open(f)):
        if r["day"] <= args.last:
            by[r["day"]].append(float(r["points"]))
for lab, keep in [("all", lambda d: True), ("40/75 era (2026-11-12+)", lambda d: d >= "2026-11-12")]:
    ds = [d for d in sorted(by) if keep(d)]
    A = [x for d in ds for x in by[d]]; D = [sum(by[d]) for d in ds]
    ta, td = J.tstat(A), J.tstat(D)
    print(f"{lab}: {len(A)} trades, {len(D)} days, {st.mean(A):+.2f} pts/trade (SD {st.stdev(A):.1f}) | "
          f"t/trade {ta:.2f} (p {t_sf(ta, len(A) - 1):.4f}) | t/day {td:.2f} (p {t_sf(td, len(D) - 1):.4f}) | "
          f"green {sum(x > 0 for x in D)}/{len(D)}")
