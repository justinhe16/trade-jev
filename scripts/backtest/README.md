# Jev rule backtests

Read-only analysis of Jev's live paper sessions: the edge (t-stats), the bracket, and the trade rules (reversals,
stops, gates, filters). Nothing here places orders or calls Jev.

The engine (`replay.py`) re-runs Jev's **real** per-15s answers (`runs/live-*/jev*/decisions.jsonl`) through the
paper rules on the recorded L10 touch (`data/live/*__live.parquet`): gate = 4 straight answers on one side at p ≥ 0.7,
30 s min hold, entry at the touch 250 ms after the decision, stop fills at the touch that crossed it, target at its
price, flat at session end. Commission is 0.25 pt per trade. `validate.py` checks it against the real trades
(2026-11-28: 147 of 150 entries reproduced; 11/05 differs because of a mid-day restart).

The data lives in the live checkout, so point `TRADE_JEV_ROOT` there (default `~/trade-jev`). `--last` defaults to
yesterday so a running session is left out.

```sh
export TRADE_JEV_ROOT=~/trade-jev
uv run python scripts/backtest/tstat.py        # t per trade / per day, p-values, 40/75 era
uv run python scripts/backtest/validate.py     # engine vs real trades
uv run python scripts/backtest/variants.py     # rule variants vs the live baseline
uv run python scripts/backtest/reversals.py    # do reversals help? (price-path tests)
uv run python scripts/backtest/brackets.py     # TP/SL grid, reversals flip vs locked in
uv run python scripts/backtest/mff_sim.py out.json   # MFF 150K account Monte Carlo (the trajectories artifact)
```

## Reading the results

- **t** = mean / (SD / √n). **p** is how often a zero edge would look at least this good. It is not "the chance it
  was luck", and checking repeatedly or choosing settings on the same days flatters it.
- **Jev's answers depend on its position.** Any variant that holds a different position than the live run (lock-in,
  min hold, tighter gates) replays answers Jev gave in another state, so treat those totals as rough. Tighter gates
  (agree 5+, conf 0.8) can't be judged at all: Jev answers HOLD once it is in a position, so streaks stop at 4.
- `reversals.py` sections 1–2 use price paths only (the reversed trade held to the bracket vs what actually
  happened), so they're free of that problem. Section 2, the window test, is the cleanest lock-in estimate.

## 2026-11-28 results (19 days, 2026-11-03 to 11-27)

- Record: 150 trades, +6.1 pts/trade, t 1.88/trade (p 0.03), 1.63/day (p 0.06), 14/19 green days.
- Reversals are the main leak: 30 reversals, closed legs −733 pts (10% win), the flips they opened −299.
  Window test: holding to the bracket beats what happened by +26 pts per reversal, 13 of 24 windows, t 1.1.
  Wrong flips cost ~115 pts (reversal, then the flip gets stopped); right flips save ~80.
- Lock-in (ignore reversals) replay: +660 pts, t/day 1.8 → 4.4, worst day −184 → −34. Not proven (Δ t 1.3).
- Breakeven / trailing stops, time stops, max trades per day: worse. Stop cooldowns, loss-count stops: no effect.
- 40/75 is still at or near the top of the grid; 40/100 is within noise.
- Decision: keep the live rules, rerun these at each stats check.
