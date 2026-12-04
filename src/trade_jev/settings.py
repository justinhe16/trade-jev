"""Harness settings: the one place defaults live.

The default is the registered "most consistent" setting from the 15-day replay grid
(results/FINDINGS.md): positive on 12 of 15 days, worst day −$1,065.

The bracket moved from 25/50 points to 40/75 on 2026-11-11 (owner): on the 62 live paper entries
of 11/3-11/10, ignoring Jev's exits, 40/75 was the best TP/SL cell on t per day (3.0, positive on 6 of 6 days).

The minimum hold moved from 30 s to 120 s on 2026-12-01 (owner): replaying Jev's live answers over 11/3-11/30
(scripts/backtest/variants.py), a 120 s hold added +876 points over 20 days, better on 7 days and worse on 1; the
costly reversals were whipsaws within minutes of entry. Rough: the replay reuses answers Jev gave in another position.

Reversals were turned off on 2026-12-04 (owner): an open position is held to its bracket (or the end-of-day flatten).
min_hold_s is a full day, longer than any session, so the gate never reverses. Evidence through 12/3: the price-path test
(scripts/backtest/reversals.py, actual trades vs holding each reversed trade to the bracket) favoured holding by +34 pts
per reversal (33 windows, t 1.8; +64 in the recent half, 5 of 6 windows on the 120 s days); fresh Jev replays over 23 days
had no reversals at +2,001 pts vs +1,809 with the 120 s hold (+14.6 vs +10.9 per trade, worst day -147 vs -184; per-day
difference t 0.4). No test showed reversals helping.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    min_conf: float = 0.7    # ignore Jev answers below this probability
    agree: int = 4           # consecutive same-side answers needed to act
    min_hold_s: float = 86_400  # never reverse: hold to the bracket (30 s until 12/1, 120 s until 12/4)
    stop_ticks: int = 300    # 75 points; 0 = off
    target_ticks: int = 160  # 40 points; 0 = off

    def label(self) -> str:
        return (f"conf≥{self.min_conf} agree={self.agree} hold={self.min_hold_s}s "
                f"stop={self.stop_ticks or 'off'} target={self.target_ticks or 'off'}")


DEFAULT = Settings()
