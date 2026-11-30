"""Do Jev's reversals help? Price-path tests that don't depend on how Jev would have answered from another position.

1. Event test: each reversed trade held to the bracket vs the closed leg + the leg the flip opened.
2. Window test: the held trade vs EVERY actual trade from the reversal until the held trade would have resolved
   (overlapping windows merged). This is the cleanest lock-in estimate.
3. Per day: baseline vs full lock-in replay vs 2-minute min hold (these do replay Jev's answers; rough).

  TRADE_JEV_ROOT=~/trade-jev uv run python scripts/backtest/reversals.py [--last YYYY-MM-DD]
"""
import statistics as st
import numpy as np
import replay as J

args = J.cli(__doc__)
days = J.load_days(args.last); B = J.BASE; base = J.run(days, B)


def held(D, t, tp=40, sl=75):
    """The trade held to tp/sl (or session end) from its entry: (points, outcome, resolve time ns)."""
    ts, bid, ask = D["ts"], D["bid"], D["ask"]
    i = np.searchsorted(ts, t["entry_ns"], "right"); j = np.searchsorted(ts, D["end_ns"], "right") - 1
    fav = ((bid if t["side"] > 0 else ask)[i:j + 1] - t["entry_px"]) * t["side"]
    ht = np.argmax(fav >= tp) if (fav >= tp).any() else None
    hs = np.argmax(fav <= -sl) if (fav <= -sl).any() else None
    if ht is not None and (hs is None or ht < hs): return tp - J.COST_PTS, "TP", int(ts[i + ht])
    if hs is not None: return fav[hs] - J.COST_PTS, "SL", int(ts[i + hs])
    return fav[-1] - J.COST_PTS, "EOD", int(ts[j])


ds = sorted(base); mid = ds[len(ds) // 2]

print("== 1. Event test")
rows = []
for d, v in base.items():
    for k, t in enumerate(v):
        if t["reason"] != "jev": continue
        h, o, _ = held(days[d], t)
        fl = v[k + 1]["pts"] if k + 1 < len(v) and v[k + 1]["entry_ns"] == t["exit_ns"] else 0
        rows.append(dict(d=d, age=(t["exit_ns"] - t["entry_ns"]) / 6e10, leg=t["pts"], flip=fl, held=h, o=o))
if rows:
    diff = [r["held"] - r["leg"] - r["flip"] for r in rows]
    print(f"reversals {len(rows)} | closed legs {sum(r['leg'] for r in rows):+.0f} | flip legs {sum(r['flip'] for r in rows):+.0f} | "
          f"held to bracket {sum(r['held'] for r in rows):+.0f} | held better {sum(x > 0 for x in diff)}/{len(rows)} | "
          f"mean {st.mean(diff):+.1f} t {J.tstat(diff):.2f}")
    for a, b in [(0, 2), (2, 5), (5, 15), (15, 999)]:
        sub = [r for r in rows if a <= r["age"] < b]
        if sub: print(f"  reversed {a}-{b} min after entry: n {len(sub)} actual {sum(r['leg'] + r['flip'] for r in sub):+.0f} | held {sum(r['held'] for r in sub):+.0f}")

print("\n== 2. Window test")
W = []
for d, v in base.items():
    k = 0
    while k < len(v):
        t = v[k]
        if t["reason"] != "jev": k += 1; continue
        h, o, end = held(days[d], t)
        win = [t] + [u for u in v[k + 1:] if u["entry_ns"] < end]
        W.append(dict(d=d, o=o, held=h, act=sum(u["pts"] for u in win), mins=(end - t["entry_ns"]) / 6e10,
                      seq="".join(u["reason"][0] for u in win)))
        k += len(win)
for r in W:
    print(f"  {r['d']} held->{r['o']:<3} {r['held']:+6.1f} in {r['mins']:5.1f}m | actual same window {r['act']:+7.1f} ({r['seq']})")
if W:
    diff = [r["held"] - r["act"] for r in W]
    print(f"windows {len(W)} | held {sum(r['held'] for r in W):+.0f} | actual {sum(r['act'] for r in W):+.0f} | "
          f"held better {sum(x > 0 for x in diff)}/{len(W)} | mean {st.mean(diff):+.1f} t {J.tstat(diff):.2f}")
    for o in ("TP", "SL", "EOD"):
        sub = [r for r in W if r["o"] == o]
        if sub: print(f"  held would hit {o}: n {len(sub)} | held {sum(r['held'] for r in sub):+.0f} | actual {sum(r['act'] for r in sub):+.0f} | actual positive {sum(r['act'] > 0 for r in sub)}/{len(sub)}")
    for lab, f in [("1st half of days", lambda r: r["d"] < mid), ("2nd half", lambda r: r["d"] >= mid)]:
        s = [r["held"] - r["act"] for r in W if f(r)]
        if s: print(f"  {lab}: n {len(s)} mean diff {st.mean(s):+.1f}")

print("\n== 3. Per day: baseline | lock-in | min hold 120s (replays Jev's answers; rough)")
lock = J.run(days, J.P(B, rev="lock")); mh = J.run(days, J.P(B, hold_s=120))
for d in ds:
    print(d, f"{sum(t['pts'] for t in base[d]):+7.1f} {sum(t['pts'] for t in lock[d]):+7.1f} {sum(t['pts'] for t in mh[d]):+7.1f}")
