"""scripts/backtest/replay.py: the event replay used for rule backtests mirrors the paper engine's gate and bracket."""
import importlib.util
from pathlib import Path

import numpy as np

_spec = importlib.util.spec_from_file_location("bt_replay", Path(__file__).parents[1] / "scripts/backtest/replay.py")
J = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(J)

S = 1_000_000_000
T0 = 1_000 * S


def _day(mids, answers):
    """A synthetic day: one touch row per second (1 pt spread), one Jev answer every 15 s."""
    ts = np.array([T0 + i * S for i in range(len(mids))], dtype=np.int64)
    mid = np.array(mids, float)
    dec = [(T0 + k * 15 * S, a, {a: 0.9} if a else {}, "09:30:00") for k, a in enumerate(answers)]
    return dict(ts=ts, bid=mid - 0.5, ask=mid + 0.5, dec=dec, end_ns=int(ts[-1]))


def test_four_agreeing_answers_enter_and_target_fills_at_its_price():
    mids = [100.0] * 60 + [100.0 + i for i in range(1, 80)] + [180.0] * 100
    tr = J.run_day(_day(mids, ["BUY"] * 4 + [None] * 11), J.BASE)
    assert len(tr) == 1 and tr[0]["reason"] == "target"
    assert tr[0]["entry_ns"] == T0 + 45 * S  # 4th answer at 45 s, filled 250 ms later on the next row <= t
    assert tr[0]["pts"] == 40 - J.COST_PTS


def test_lock_ignores_a_reversal_that_flip_takes():
    # long at 45 s, price drifts down 20 pts, Jev says SELL x4 (from 60 s), then price rallies 80 pts
    mids = [100.0] * 60 + [100.0 - i * 0.5 for i in range(1, 41)] + [80.0 + i for i in range(1, 81)] + [160.0] * 60
    answers = ["BUY"] * 4 + ["SELL"] * 4 + [None] * 7
    flip = J.run_day(_day(mids, answers), J.BASE)
    lock = J.run_day(_day(mids, answers), J.P(J.BASE, rev="lock"))
    assert flip[0]["reason"] == "jev" and flip[1]["side"] == -1
    assert [t["reason"] for t in lock] == ["target"] and lock[0]["side"] == 1
