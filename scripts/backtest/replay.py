"""Event replay of Jev's real per-15s answers (decisions.jsonl) through alternative trade rules, on the recorded L10 touch.
Read-only. Mirrors harness.Book + policies.Gated: gate = last `agree` answers same side with p >= min_conf; 30s min hold;
entry at the touch 250ms after the decision; stop fills at the touch that crossed it, target at its price; flat at session end.
Caveat: Jev's answers saw the ACTUAL position, so rules that change the position replay answers it gave in another state."""
import argparse, datetime as dt, glob, json, math, os, statistics as st
from collections import defaultdict
import numpy as np, pyarrow.parquet as pq, pyarrow.compute as pc

# Live data lives in the live checkout (runs/, data/live/), not in a worktree: set TRADE_JEV_ROOT to point there.
ROOT = os.environ.get("TRADE_JEV_ROOT", os.path.expanduser("~/trade-jev"))
COST_PTS = 0.25          # 2 x $2.50 commission on NQ = 0.25 pt; paper P&L points are gross, so we subtract this per trade
LAT = 250_000_000

def default_last() -> str:
    """The last complete session: yesterday or earlier (today's may still be running)."""
    return (dt.date.today() - dt.timedelta(days=1)).isoformat()


def cli(desc: str) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description=desc)
    ap.add_argument("--last", default=default_last(), help="last day to include (YYYY-MM-DD); default yesterday")
    return ap.parse_args()


def load_days(last: str | None = None):
    last = last or default_last()
    days = {}
    for f in sorted(glob.glob(f"{ROOT}/runs/live-20*/jev*/decisions.jsonl")):
        for line in open(f):
            r = json.loads(line)
            if r["day"] > last: continue
            days.setdefault(r["day"], []).append(r)
    out = {}
    for d, recs in sorted(days.items()):
        recs.sort(key=lambda r: r["t_ns"])
        cfgs = glob.glob(f"{ROOT}/runs/live-{d}*/config.json")
        pfs = glob.glob(f"{ROOT}/data/live/*__{d}__live.parquet")
        if not cfgs or not pfs:
            continue
        cfg = json.load(open(cfgs[0]))["config"]
        pf = pfs[0]
        t = pq.read_table(pf, columns=["ts_event", "bid_px", "ask_px"])
        ts = t.column("ts_event").cast("int64").to_numpy()
        bid = pc.list_element(t.column("bid_px"), 0).to_numpy(zero_copy_only=False).astype(float)
        ask = pc.list_element(t.column("ask_px"), 0).to_numpy(zero_copy_only=False).astype(float)
        ok = ~(np.isnan(bid) | np.isnan(ask))
        dec = [(r["t_ns"], r.get("raw_action"), (r.get("probs") or {}), r["time_et"]) for r in recs]
        out[d] = dict(ts=ts[ok], bid=bid[ok], ask=ask[ok], dec=dec, end_ns=recs[-1]["t_ns"] + 15_000_000_000,
                      real_tp=cfg["target_ticks"] / 4, real_sl=cfg["stop_ticks"] / 4)
    return out

def et_min(time_et):  # minutes after 09:30
    h, m, s = map(int, time_et.split(":")); return (h - 9) * 60 + m - 30 + s / 60

class P(dict):
    __getattr__ = dict.get

# Current live settings: 40/75 bracket, gate conf>=0.7 x4, 30s min hold, reversals flip the position.
BASE = P(tp=40, sl=75, rev="flip", agree=4, conf=0.7, hold_s=30, be=0, be_off=0.0, trail=0, trail_trig=0,
         cool_stop_s=0, no_same_after_stop_s=0, skip_open_min=0, cutoff_min=None, max_losses=0, max_trades=0,
         side=0, time_stop_min=0, tp_after_min=None, skip_win=None)

def run_day(D, p):
    ts, bid, ask = D["ts"], D["bid"], D["ask"]
    trades = []; hist = []
    pos = None   # dict(side, px, ns, row, mfe, stop, tgt)
    watch = 0; last_stop = None; losses = 0; ntr = 0

    def close(row, px, reason):
        nonlocal pos, last_stop, losses
        pts = (px - pos["px"]) * pos["side"] - COST_PTS
        trades.append(dict(side=pos["side"], entry_ns=pos["ns"], exit_ns=int(ts[row]), entry_px=pos["px"], exit_px=px,
                           reason=reason, pts=pts, mfe=pos["mfe"], mae=pos["mae"], entry_min=pos["emin"], n=len(trades)))
        if reason == "stop": last_stop = (int(ts[row]), pos["side"])
        if pts < 0: losses += 1
        pos = None

    def check(upto):
        nonlocal watch
        lo = watch; watch = max(watch, upto + 1)
        if pos is None or upto < lo: return
        s = pos["side"]
        touch = bid[lo:upto + 1] if s > 0 else ask[lo:upto + 1]
        fav = (touch - pos["px"]) * s
        mfe_run = np.maximum.accumulate(np.maximum(fav, pos["mfe"]))
        stop_lvl = np.full(len(fav), -p.sl, float)
        if p.be: stop_lvl = np.where(mfe_run >= p.be, np.maximum(stop_lvl, p.be_off), stop_lvl)
        if p.trail: stop_lvl = np.where(mfe_run >= p.trail_trig, np.maximum(stop_lvl, mfe_run - p.trail), stop_lvl)
        tgt = p.tp
        if p.tp_after_min is not None:  # shrink target after N minutes in trade
            age = (ts[lo:upto + 1] - pos["ns"]) / 6e10
            tgt_arr = np.where(age >= p.tp_after_min[0], p.tp_after_min[1], tgt)
        else:
            tgt_arr = np.full(len(fav), tgt, float) if tgt else np.full(len(fav), np.inf)
        # stop level uses mfe up to the previous row (no same-row look-ahead)
        prev_mfe = np.concatenate([[pos["mfe"]], mfe_run[:-1]])
        stop_lvl_prev = np.full(len(fav), -p.sl, float)
        if p.be: stop_lvl_prev = np.where(prev_mfe >= p.be, np.maximum(stop_lvl_prev, p.be_off), stop_lvl_prev)
        if p.trail: stop_lvl_prev = np.where(prev_mfe >= p.trail_trig, np.maximum(stop_lvl_prev, prev_mfe - p.trail), stop_lvl_prev)
        hs = fav <= stop_lvl_prev; ht = fav >= tgt_arr
        if p.time_stop_min:
            age = (ts[lo:upto + 1] - pos["ns"]) / 6e10; htime = age >= p.time_stop_min
        else: htime = np.zeros(len(fav), bool)
        hit = hs | ht | htime
        if not hit.any():
            pos["mfe"] = max(pos["mfe"], float(fav.max())); pos["mae"] = min(pos["mae"], float(fav.min())); return
        k = int(np.argmax(hit))
        pos["mfe"] = max(pos["mfe"], float(fav[:k + 1].max())); pos["mae"] = min(pos["mae"], float(fav[:k + 1].min()))
        if ht[k] and not hs[k]:
            close(lo + k, pos["px"] + tgt_arr[k] * s, "target")
        elif hs[k]:
            lvl = stop_lvl_prev[k]
            reason = "stop" if lvl <= -p.sl + 1e-9 else ("be" if (p.be and lvl == p.be_off and not (p.trail and prev_mfe[k] >= p.trail_trig)) else "trail")
            close(lo + k, float(touch[k]), reason)
        else:
            close(lo + k, float(touch[k]), "time")

    def enter(side, t_ns, emin):
        nonlocal pos, watch, ntr
        f = int(np.searchsorted(ts, t_ns + LAT, "right") - 1)
        check(f)
        if pos is not None and pos["side"] == side: return
        if pos is not None and p.rev == "lock": return
        px = float(ask[f] if side > 0 else bid[f])
        if pos is not None: close(f, px, "jev")
        if p.rev == "exit" and trades and trades[-1]["exit_ns"] == int(ts[f]) and trades[-1]["reason"] == "jev":
            hist.clear(); watch = f + 1; return   # exit-only: go flat, need a fresh streak to re-enter
        if blocked(side, int(ts[f]), emin): watch = f + 1; return
        pos = dict(side=side, px=px, ns=int(ts[f]), mfe=0.0, mae=0.0, emin=emin); ntr += 1
        watch = f + 1

    def blocked(side, now, emin):
        if p.side and side != p.side: return True
        if emin < p.skip_open_min: return True
        if p.cutoff_min is not None and emin >= p.cutoff_min: return True
        if p.skip_win and p.skip_win[0] <= emin < p.skip_win[1]: return True
        if p.max_losses and losses >= p.max_losses: return True
        if p.max_trades and ntr >= p.max_trades: return True
        if last_stop:
            if p.cool_stop_s and now - last_stop[0] < p.cool_stop_s * 1e9: return True
            if p.no_same_after_stop_s and side == last_stop[1] and now - last_stop[0] < p.no_same_after_stop_s * 1e9: return True
        return False

    for t_ns, raw, probs, tet in D["dec"]:
        row = int(np.searchsorted(ts, t_ns, "right") - 1)
        if row < 0: continue
        check(row)
        hist.append(raw if raw and probs.get(raw, 0) >= p.conf else None)
        last = hist[-p.agree:]
        side = last[0] if len(last) == p.agree and len(set(last)) == 1 else None
        if side not in ("BUY", "SELL"): continue
        if pos is not None and t_ns - pos["ns"] < p.hold_s * 1e9: continue
        sd = 1 if side == "BUY" else -1
        if pos is not None and pos["side"] == sd: continue
        enter(sd, t_ns, et_min(tet))
    last = int(np.searchsorted(ts, D["end_ns"], "right") - 1)
    check(last)
    if pos is not None: close(last, float(bid[last] if pos["side"] > 0 else ask[last]), "eod")
    return trades

def tstat(v):
    v = list(v)
    if len(v) < 3 or st.stdev(v) == 0: return float("nan")
    return st.mean(v) / (st.stdev(v) / math.sqrt(len(v)))

def run(days, p, subset=None):
    per = {}
    for d, D in days.items():
        if subset and d not in subset: continue
        per[d] = run_day(D, p)
    return per

def summ(per, base_per=None):
    tr = [t["pts"] for v in per.values() for t in v]; dd = {d: sum(t["pts"] for t in v) for d, v in per.items()}
    out = dict(n=len(tr), tot=sum(tr), ppt=st.mean(tr) if tr else 0, win=sum(x > 0 for x in tr) / max(1, len(tr)),
               t_tr=tstat(tr), t_day=tstat(dd.values()), green=sum(x > 0 for x in dd.values()), nd=len(dd),
               worst=min(dd.values()))
    if base_per:
        diff = [dd[d] - sum(t["pts"] for t in base_per[d]) for d in dd]
        out["d_tot"] = sum(diff); out["d_t"] = tstat(diff); out["d_better"] = sum(x > 0 for x in diff); out["d_worse"] = sum(x < 0 for x in diff)
        ds = sorted(dd); h = len(ds) // 2
        out["d_h1"] = sum(diff[i] for i, d in enumerate(ds) if i < h); out["d_h2"] = sum(diff[i] for i, d in enumerate(ds) if i >= h)
    return out
