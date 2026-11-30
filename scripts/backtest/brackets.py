"""TP/SL grid on the event replay, with reversals flipping (live) and locked in. Cells: total pts (t per day).

  TRADE_JEV_ROOT=~/trade-jev uv run python scripts/backtest/brackets.py [--last YYYY-MM-DD]
"""
import replay as J

args = J.cli(__doc__)
days = J.load_days(args.last); B = J.BASE
TPS = [25, 30, 40, 50, 60, 75]; SLS = [35, 50, 60, 75, 100, 125]
for rev in ["flip", "lock"]:
    print(f"\n== rev={rev}")
    print("TP\\SL " + "".join(f"{s:>14}" for s in SLS))
    best = []
    for tp in TPS:
        cells = []
        for sl in SLS:
            s = J.summ(J.run(days, J.P(B, tp=tp, sl=sl, rev=rev)))
            cells.append(f"{s['tot']:+6.0f} ({s['t_day']:4.2f})"); best.append((round(float(s["tot"])), tp, sl, round(float(s["t_day"]), 2), int(s["green"])))
        print(f"{tp:>5} " + "".join(f"{c:>14}" for c in cells))
    print(" top 5 (total, tp, sl, t/day, green days):", sorted(best, reverse=True)[:5])
