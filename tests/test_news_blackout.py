"""Tier-1 news blackout: calendar file, window maths (DST), executor flatten/cancel/skip behaviour, kill switch,
coverage warning. Fake clock throughout; nothing touches a broker."""

import os
from datetime import UTC, date, datetime

import pytest
from tests.test_copytrade_executor import DAY, Rig

from trade_jev.copytrade import config as cfg
from trade_jev.copytrade.daemon import Daemon
from trade_jev.copytrade.ledger import Ledger
from trade_jev.copytrade.news import CALENDAR_PATH, ET, CalendarError, NewsCalendar, parse_calendar
from trade_jev.data import et_to_ns
from trade_jev.executor.broker import FakeBroker

S = 10**9
YAML_HEAD = "timezone: America/New_York\nevents:\n"


def ev(day, hm, kind="fomc", name="FOMC decision", source="fed"):
    return f'  - {{date: {day}, time: "{hm}", name: "{name}", kind: {kind}, source: {source}}}\n'


def calendar(tmp_path, *entries, mono=lambda: 0.0):
    p = tmp_path / "cal.yaml"
    p.write_text(YAML_HEAD + "".join(entries))
    return NewsCalendar(p, mono=mono, log=lambda m: None)


# ---------------------------------------------------------------- the committed calendar file

def test_real_calendar_parses_sorted_unique_and_covers_2026_to_2028():
    events = parse_calendar(CALENDAR_PATH.read_text())       # raises on any invalid / unsorted / duplicate entry
    assert [e.at_ns for e in events] == sorted(e.at_ns for e in events)
    assert len({(e.at_ns, e.kind) for e in events}) == len(events)
    days = {datetime.fromtimestamp(e.at_ns / 1e9, ET).date() for e in events}
    assert date(2026, 1, 9) in days and date(2026, 12, 30) in days and date(2028, 1, 26) in days
    for e in events:
        assert e.local[-5:] == ("14:00" if e.kind.startswith("fomc") else "08:30"), e
    for k in ("employment", "cpi", "fomc", "fomc_minutes"):
        assert sum(e.kind == k for e in events) >= 10, k
    y27 = [e for e in events if e.local.startswith("2027") and e.kind in ("employment", "cpi", "fomc")]
    assert y27 and all(e.source in ("bls", "fed") for e in y27)


def test_real_calendar_has_the_2026_firm_dates():
    events = {e.local: e.kind for e in parse_calendar(CALENDAR_PATH.read_text())}
    assert events["2026-12-09 14:00"] == "fomc" and events["2026-12-10 08:30"] == "cpi"
    assert events["2026-12-30 14:00"] == "fomc_minutes" and events["2026-12-04 08:30"] == "employment"


@pytest.mark.parametrize("bad", [
    ev("2026-13-01", "08:30", "cpi", "CPI", "bls"),
    ev("2026-01-13", "8:30am", "cpi", "CPI", "bls"),
    ev("2026-01-13", "08:30", "nfp", "CPI", "bls"),
    ev("2026-01-13", "08:30", "cpi", "CPI", "twitter"),
    ev("2026-01-14", "08:30", "cpi", "CPI", "bls") + ev("2026-01-13", "08:30", "cpi", "CPI", "bls"),
    ev("2026-01-13", "08:30", "cpi", "CPI", "bls") * 2,
])
def test_bad_entries_are_refused(bad):
    with pytest.raises(CalendarError):
        parse_calendar(YAML_HEAD + bad)


# ---------------------------------------------------------------- windows and DST

def test_dst_same_wall_clock_different_utc(tmp_path):
    cal = calendar(tmp_path, ev("2026-01-13", "08:30", "cpi", "CPI", "bls"), ev("2026-07-14", "08:30", "cpi", "CPI", "bls"))
    winter, summer = cal.events
    utc = lambda e: datetime.fromtimestamp(e.at_ns / 1e9, UTC).strftime("%H:%M")  # noqa: E731
    assert utc(winter) == "13:30" and utc(summer) == "12:30"
    assert cal.active(winter.at_ns) is winter and cal.active(summer.at_ns) is summer
    assert cal.active(summer.at_ns + 3600 * S) is None       # the winter UTC time is not an event in July


def test_window_boundaries_are_inclusive_180s(tmp_path):
    cal = calendar(tmp_path, ev(DAY, "14:00"))
    t = et_to_ns(DAY, "14:00:00")
    assert cal.active(t - 181 * S) is None and cal.active(t - 180 * S)
    assert cal.active(t + 180 * S) and cal.active(t + 181 * S) is None
    assert cal.next_event(t - 3600 * S).kind == "fomc" and cal.next_event(t + 3600 * S) is None
    assert "13:57-14:03 ET" in cal.events[0].describe()


def test_calendar_reloads_when_the_file_changes_and_keeps_last_good_on_error(tmp_path):
    clk = [0.0]
    cal = calendar(tmp_path, ev(DAY, "14:00"), mono=lambda: clk[0])
    assert len(cal.events) == 1
    cal.path.write_text(YAML_HEAD + ev(DAY, "14:00") + ev("2026-10-06", "08:30", "cpi", "CPI", "bls"))
    os.utime(cal.path, (1, 2_000_000_000))
    cal.active(0)
    assert len(cal.events) == 1                                # throttled
    clk[0] += 61
    cal.active(0)
    assert len(cal.events) == 2
    cal.path.write_text("events: [nonsense")
    os.utime(cal.path, (1, 2_000_000_001))
    clk[0] += 61
    cal.active(0)
    assert len(cal.events) == 2 and cal.error


# ---------------------------------------------------------------- coverage warning, kill switch

def test_coverage_warning(tmp_path):
    now = et_to_ns(DAY, "10:00:00")
    assert "fewer than 30 days" in calendar(tmp_path, ev("2026-10-20", "14:00")).coverage_warning(now)
    ok = calendar(tmp_path, ev("2026-10-20", "14:00"), ev("2026-12-01", "14:00", "fomc_minutes", "FOMC minutes"))
    assert ok.coverage_warning(now) is None
    gone = NewsCalendar(tmp_path / "gone.yaml", log=lambda m: None)
    assert "NO news blackout" in gone.coverage_warning(now)


def test_daemon_warns_loudly_once_and_keeps_going(tmp_path, capsys):
    now = et_to_ns(DAY, "10:00:00")
    ledger = Ledger(tmp_path / "copy.db", now_ns=lambda: now)
    cal = calendar(tmp_path, ev("2026-10-20", "14:00"))
    d = Daemon(cfg.CopyConfig(), ledger, lambda a, k: None, now_ns=lambda: now, news=cal)
    assert "fewer than 30 days" in d.news_check_once()
    d.news_check_once()
    assert capsys.readouterr().out.count("WARNING news calendar") == 1
    texts = [r for r in ledger._q("SELECT * FROM copy_events") if r["kind"] == "news_calendar"]
    assert len(texts) == 1 and texts[0]["notify"] == 1
    assert d.status()["news"]["warning"] and d.status()["news"]["next"]


def test_kill_switch_config_and_daemon(tmp_path):
    p = tmp_path / "accounts.yaml"
    p.write_text("accounts: []\n")
    assert cfg.load(p).news_blackout is True
    p.write_text("news_blackout: false\n")
    c = cfg.load(p)
    assert c.news_blackout is False
    d = Daemon(c, Ledger(tmp_path / "c.db"), lambda a, k: None)
    assert d.news is None and d.status()["news"] == {"enabled": False} and d.news_check_once() is None
    p.write_text("news_blackout: maybe\n")
    with pytest.raises(cfg.ConfigError):
        cfg.load(p)


# ---------------------------------------------------------------- executor behaviour

class OrderBroker(FakeBroker):
    """FakeBroker plus a loose working order that outlives a flat position (an orphan limit/TP)."""

    def __init__(self):
        super().__init__()
        self.loose = []

    async def orders(self, fresh=False):
        return list(await super().orders(fresh)) + self.loose

    async def sweep(self):
        self.loose = []
        return await super().sweep()


def news_rig(tmp_path, broker=None, with_news=True, hm="13:50:00"):
    r = Rig(tmp_path, broker=broker, hm=hm)
    r.ex.news = calendar(tmp_path, ev(DAY, "14:00")) if with_news else None
    r.start()
    return r


def tick(r, seconds=0):
    r.clk.advance(seconds)
    r.hb()
    r.run(r.ex.watchdog_tick())


def test_flattens_and_cancels_at_t_minus_3_then_blocks_entries_until_t_plus_3(tmp_path):
    r = news_rig(tmp_path)
    assert r.intent(1, 1)["result"].startswith("entered")
    tick(r, 6 * 60 + 58)                                   # 13:56:58, 2 s before the window
    assert r.br.pos.side == 1 and not r.events("news_blackout")
    tick(r, 2)                                             # 13:57:00 = T-3min
    assert r.br.pos.side == 0 and r.br.bracket is None
    assert r.trades()[0]["exit_reason"] == "news"
    (e,) = r.events("news_blackout")
    assert e["notify"] == 1 and "13:57-14:03 ET" in e["detail"]
    assert r.ex.gate_reason().startswith("news blackout")
    assert r.ex.status_row()["armed"] == 0
    # signals inside the window (before and after the release) are ignored
    assert r.intent(2, 0)["result"] == "already flat"
    tick(r, 60)
    assert r.intent(3, -1)["result"].startswith("skipped: news blackout")
    tick(r, 4 * 60)                                        # 14:02:00
    assert r.intent(4, 1)["result"].startswith("skipped: news blackout")
    assert r.br.pos.side == 0 and len(r.events("news_blackout")) == 1
    # the window ends at T+3min: the old paper trade is NOT re-entered, only a fresh signal is
    tick(r, 61)                                            # 14:03:01
    assert r.ex.gate_reason() is None
    tick(r, 30)
    assert r.br.pos.side == 0 and len(r.trades()) == 1
    assert r.intent(5, 1)["result"].startswith("entered")


def test_boundary_second(tmp_path):
    r = news_rig(tmp_path, hm="13:56:59")
    r.intent(1, 1)
    r.run(r.ex.watchdog_tick())
    assert r.br.pos.side == 1                              # T-181 s: nothing yet
    r.clk.advance(1)
    r.run(r.ex.watchdog_tick())
    assert r.br.pos.side == 0                              # T-180 s


def test_cancels_orphan_working_orders_on_a_flat_account(tmp_path):
    br = OrderBroker()
    r = news_rig(tmp_path, broker=br)
    br.loose = [{"id": 7, "ordStatus": "Working"}]
    tick(r, 7 * 60)
    assert br.loose == []


def test_kill_switch_off_means_no_blackout(tmp_path):
    r = news_rig(tmp_path, with_news=False)
    assert r.intent(1, 1)["result"].startswith("entered")
    tick(r, 7 * 60 + 120)                                  # 14:00, mid-window
    assert r.br.pos.side == 1 and not r.events("news_blackout")
    assert r.ex.gate_reason() is None


def test_event_on_another_day_does_not_pause(tmp_path):
    r = Rig(tmp_path, hm="13:58:00")
    r.ex.news = calendar(tmp_path, ev("2026-10-06", "14:00"))
    r.start()
    assert r.intent(1, 1)["result"].startswith("entered")
    tick(r, 120)
    assert r.br.pos.side == 1
