"""Tier-1 news blackout: prop firms fail an account that holds a position OR a working order (TP/SL included)
within 2 minutes of a Tier 1 release. The copy executors pause every account from BLACKOUT_BEFORE_S before to
BLACKOUT_AFTER_S after each event: flatten and cancel at the start, no new entries until the end, and an
in-progress paper trade is never re-entered afterwards (the next fresh signal is the next entry).

The calendar is news_calendar.yaml next to this file (America/New_York wall-clock times, DST via zoneinfo). It is
re-read when it changes on disk, so adding dates needs no code change. A calendar that is missing, broken or
about to run out never stops trading: it is logged loudly (`coverage_warning`) and the daemon carries on.
"""

from __future__ import annotations

import bisect
import time
from dataclasses import dataclass
from datetime import date, datetime, time as dtime
from pathlib import Path
from zoneinfo import ZoneInfo

import yaml

ET = ZoneInfo("America/New_York")
CALENDAR_PATH = Path(__file__).with_name("news_calendar.yaml")
BLACKOUT_BEFORE_S = 180
BLACKOUT_AFTER_S = 180
COVERAGE_DAYS = 30
RELOAD_CHECK_S = 60.0
KINDS = ("employment", "cpi", "fomc", "fomc_minutes")
SOURCES = ("mff", "fed", "bls", "estimated")


class CalendarError(ValueError):
    pass


@dataclass(frozen=True)
class NewsEvent:
    at_ns: int            # the release instant
    name: str
    kind: str
    source: str
    local: str            # "2026-12-09 14:00" ET, for logs

    def window_ns(self, before_s: int = BLACKOUT_BEFORE_S, after_s: int = BLACKOUT_AFTER_S) -> tuple[int, int]:
        return self.at_ns - before_s * 10**9, self.at_ns + after_s * 10**9

    @property
    def key(self) -> str:
        return f"{self.kind}@{self.local}"

    def describe(self, before_s: int = BLACKOUT_BEFORE_S, after_s: int = BLACKOUT_AFTER_S) -> str:
        a, b = (datetime.fromtimestamp(x / 1e9, ET) for x in self.window_ns(before_s, after_s))
        return f"{self.name}, {a:%Y-%m-%d} {a:%H:%M}-{b:%H:%M} ET"


def parse_calendar(text: str) -> list[NewsEvent]:
    """Strict: every entry valid, dates ascending, no duplicates. Raises CalendarError."""
    try:
        doc = yaml.safe_load(text)
    except (yaml.YAMLError, ValueError) as e:
        raise CalendarError(f"unparseable yaml: {type(e).__name__}") from None
    if not isinstance(doc, dict) or not isinstance(doc.get("events"), list):
        raise CalendarError("calendar must be a mapping with an `events` list")
    if doc.get("timezone", "America/New_York") != "America/New_York":
        raise CalendarError("timezone must be America/New_York")
    out: list[NewsEvent] = []
    for i, e in enumerate(doc["events"]):
        where = f"events[{i}]"
        if not isinstance(e, dict) or set(e) != {"date", "time", "name", "kind", "source"}:
            raise CalendarError(f"{where}: needs exactly date, time, name, kind, source")
        d, t = e["date"], e["time"]
        if isinstance(d, str):
            try:
                d = date.fromisoformat(d)
            except ValueError:
                raise CalendarError(f"{where}: bad date {d!r}") from None
        if not isinstance(d, date) or isinstance(d, datetime):
            raise CalendarError(f"{where}: bad date {d!r}")
        try:
            tt = dtime.fromisoformat(t) if isinstance(t, str) else None
        except ValueError:
            tt = None
        if tt is None:
            raise CalendarError(f"{where}: time must be a quoted 'HH:MM' string")
        if e["kind"] not in KINDS:
            raise CalendarError(f"{where}: kind must be one of {KINDS}")
        if e["source"] not in SOURCES:
            raise CalendarError(f"{where}: source must be one of {SOURCES}")
        if not isinstance(e["name"], str) or not e["name"].strip():
            raise CalendarError(f"{where}: name is required")
        dt = datetime.combine(d, tt, ET)
        out.append(NewsEvent(int(dt.timestamp() * 1e9), e["name"], e["kind"], e["source"], f"{d} {tt:%H:%M}"))
    for a, b in zip(out, out[1:]):
        if b.at_ns < a.at_ns:
            raise CalendarError(f"not sorted: {b.local} after {a.local}")
    if len({(x.at_ns, x.kind) for x in out}) != len(out):
        raise CalendarError("duplicate (date, time, kind) entry")
    return out


class NewsCalendar:
    """The loaded calendar. `now_ns` is injectable; the file is re-read when its mtime changes (checked at most
    every RELOAD_CHECK_S). A reload that fails keeps the last good calendar and logs."""

    def __init__(self, path: Path = CALENDAR_PATH, before_s: int = BLACKOUT_BEFORE_S, after_s: int = BLACKOUT_AFTER_S,
                 mono=time.monotonic, log=print):
        self.path, self.before_s, self.after_s, self.mono, self.log = Path(path), before_s, after_s, mono, log
        self.events: list[NewsEvent] = []
        self._starts: list[int] = []
        self._mtime: float | None = None
        self._checked = -1e9
        self.error: str | None = None
        self.reload(force=True)

    def reload(self, force: bool = False) -> None:
        if not force and self.mono() - self._checked < RELOAD_CHECK_S:
            return
        self._checked = self.mono()
        try:
            m = self.path.stat().st_mtime
            if not force and m == self._mtime:
                return
            ev = parse_calendar(self.path.read_text())
        except (OSError, CalendarError) as e:
            self.error = f"{type(e).__name__}: {e}"
            self.log(f"[copy] NEWS CALENDAR PROBLEM ({self.path.name}): {self.error}; keeping {len(self.events)} events")
            return
        self.events, self._mtime, self.error = ev, m, None
        self._starts = [e.window_ns(self.before_s, self.after_s)[0] for e in ev]

    def active(self, now_ns: int) -> NewsEvent | None:
        """The event whose window [T-before, T+after] contains now (the one starting latest if windows overlap)."""
        self.reload()
        i = bisect.bisect_right(self._starts, now_ns)
        for e in reversed(self.events[max(0, i - 6):i]):
            a, b = e.window_ns(self.before_s, self.after_s)
            if a <= now_ns <= b:
                return e
        return None

    def next_event(self, now_ns: int) -> NewsEvent | None:
        """The active event, else the next one whose window has not started."""
        self.reload()
        if (e := self.active(now_ns)):
            return e
        i = bisect.bisect_right(self._starts, now_ns)
        return self.events[i] if i < len(self.events) else None

    def coverage_warning(self, now_ns: int, days: int = COVERAGE_DAYS) -> str | None:
        """Why the calendar cannot be trusted for the next `days` days (None = fine). Never blocks trading."""
        self.reload()
        if self.error and not self.events:
            return f"news calendar unusable ({self.error}): NO news blackout is in force"
        horizon = now_ns + days * 86400 * 10**9
        if not self.events or self.events[-1].at_ns < horizon:
            last = self.events[-1].local if self.events else "none"
            return f"news calendar ends {last}: fewer than {days} days of coverage, add dates to news_calendar.yaml"
        return None

    def status(self, now_ns: int) -> dict:
        e = self.next_event(now_ns)
        return {"enabled": True, "events": len(self.events), "error": self.error,
                "next": e.describe(self.before_s, self.after_s) if e else None,
                "active": bool(e and e.window_ns(self.before_s, self.after_s)[0] <= now_ns),
                "warning": self.coverage_warning(now_ns)}
