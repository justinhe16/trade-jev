"""Rule variants vs the live baseline (40/75, reversals flip), on Jev's real answers. Columns: totals in points net of
0.25 pt commission; Δ = variant minus baseline per day (t of the paired difference, days better/worse, each half of the days).
Caveat: Jev's answers saw the ACTUAL position. Variants that hold a different position (lock-in, min hold, tighter gates)
replay answers given in another state; tighter gates (agree 5+, conf 0.8) can't be judged at all (Jev says HOLD once
in a position, so streaks stop at 4).

  TRADE_JEV_ROOT=~/trade-jev uv run python scripts/backtest/variants.py [--last YYYY-MM-DD]
"""
import replay as J

args = J.cli(__doc__)
days = J.load_days(args.last); B = J.BASE; base = J.run(days, B); ND = len(days)
V=[("Lock in: ignore reversals, bracket/EOD only",dict(rev="lock")),
   ("Reversal = exit flat (fresh streak to re-enter)",dict(rev="exit")),
   ("Breakeven stop after +15",dict(be=15,be_off=1)),("Breakeven stop after +20",dict(be=20,be_off=1)),("Breakeven stop after +25",dict(be=25,be_off=1)),
   ("Trail 25 after +25",dict(trail=25,trail_trig=25)),
   ("Time stop 15 min",dict(time_stop_min=15)),("Time stop 30 min",dict(time_stop_min=30)),
   ("Gate agree 3",dict(agree=3)),("Gate agree 5",dict(agree=5)),("Gate agree 6",dict(agree=6)),
   ("Gate conf 0.6",dict(conf=0.6)),("Gate conf 0.8",dict(conf=0.8)),
   ("Min hold 60s",dict(hold_s=60)),("Min hold 120s",dict(hold_s=120)),("Min hold 300s",dict(hold_s=300)),
   ("Cooldown 5 min after a stop",dict(cool_stop_s=300)),("Cooldown 15 min after a stop",dict(cool_stop_s=900)),
   ("No same-side re-entry 10 min after stop",dict(no_same_after_stop_s=600)),
   ("Stop for day after 2 losses",dict(max_losses=2)),("Stop for day after 3 losses",dict(max_losses=3)),
   ("Max 3 trades/day",dict(max_trades=3)),("Max 5 trades/day",dict(max_trades=5)),
   ("Skip midday 10:30-14:00",dict(skip_win=(60,270))),("Skip 12:00-14:00",dict(skip_win=(150,270))),
   ("Long only",dict(side=1)),
   ("Lock in + min hold 120s",dict(rev="lock",hold_s=120)),
]
f=lambda x: f"{x:+.2f}" if isinstance(x,float) else str(x)
b=J.summ(base)
print(f"{'variant':<48} n   tot    pts/tr  t/day green worst | Δtot  Δt  better/worse  Δ1st-half Δ2nd-half")
print(f"{'BASELINE 40/75, flip on reversals':<48} {b['n']:<3} {b['tot']:+7.0f} {b['ppt']:+6.1f} {b['t_day']:5.2f} {b['green']:>2}/{ND} {b['worst']:+5.0f}")
for lab,kw in V:
    per=J.run(days,J.P(B,**kw)); s=J.summ(per,base)
    print(f"{lab:<48} {s['n']:<3} {s['tot']:+7.0f} {s['ppt']:+6.1f} {s['t_day']:5.2f} {s['green']:>2}/{ND} {s['worst']:+5.0f} | {s['d_tot']:+5.0f} {s['d_t']:+5.2f} {s['d_better']:>2}/{s['d_worse']:<2}  {s['d_h1']:+6.0f} {s['d_h2']:+6.0f}")
