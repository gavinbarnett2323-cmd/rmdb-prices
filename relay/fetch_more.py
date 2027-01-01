# -*- coding: utf-8 -*-
"""fetch_more.py (2027-01-01): prices for the companies the vault's hubs list but its Charts page had no chart for (relay/more_list.txt).

Gavin, 2027-01-01: "theres so many tickers we dont even have within our system ... track down all the tickers we have that are listed but not in the
system so we can view them [with] full integration". About 2,430 companies: too many for the one-at-a-time history job and for chart_tail.json, so they
have their own job and their own branches, and nothing the older jobs write changes.

    python3 relay/fetch_more.py history    every session each one ever traded           -> branch more-history   h00.json.gz ... and index.json
    python3 relay/fetch_more.py tail       the last 40 finished sessions                 -> branch more           more_tail.json.gz
    python3 relay/fetch_more.py live       today's session so far, market hours only     -> branch more-live      more_live.json

Prices are adjusted the way chart_tail.json adjusts them (raw open, high and low times Adj Close / Close; close = Adj Close). f = the days the
factor Close / Adj Close changes, so the page can show a price without the dividend adjustment. Yahoo through yfinance, in batches, no key.
Each branch is one commit, replaced every run, so the repo's history does not grow. Coverage under 80% writes nothing and the run goes red.
Public prices and ticker names only. CANONICAL COPY: vault Investing/engine/relay/fetch_more.py."""
import datetime as dt, gzip, json, math, os, sys, time
import numpy as np, pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__)); OUT = os.path.join(os.path.dirname(HERE), "more_out")
YMAP = {"BRKB": "BRK-B", "BFB": "BF-B", "UHALB": "UHAL-B"}; KEEP = 40; SHARD = 150; FLOOR = "1993-01-29"
ymap = lambda t: YMAP.get(t, t.replace(".", "-"))
names = lambda: list(dict.fromkeys(l.split("#")[0].strip().upper() for l in open(os.path.join(HERE, "more_list.txt")) if l.split("#")[0].strip()))
now = lambda: dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def rp(x):
    """the page's own rounding: 2 decimals at $10 and up, 3 at $1, 4 below"""
    if x is None or not math.isfinite(x): return None
    a = abs(x); return round(float(x), 2 if a >= 10 else 3 if a >= 1 else 4)


def dl(ys, **kw):
    """{yahoo symbol: frame with Open High Low Close Adj Close Volume}; a batch that fails is tried again, then in halves"""
    import yfinance as yf
    for k in range(3):
        try:
            df = yf.download(ys, interval="1d", auto_adjust=False, actions=False, group_by="ticker", progress=False, threads=True, **kw)
            if df is not None and len(df):
                out = {}
                for y in ys:
                    try: d = df[y] if isinstance(df.columns, pd.MultiIndex) else df
                    except KeyError: continue
                    d = d.dropna(subset=["Close", "Adj Close"])
                    if len(d): d = d.copy(); d.index = pd.DatetimeIndex(d.index).tz_localize(None).normalize(); out[y] = d[~d.index.duplicated(keep="last")].sort_index()
                if len(out) >= 0.5 * len(ys) or len(ys) < 8: return out
        except Exception as e: print("  batch of %d: %s %s" % (len(ys), type(e).__name__, str(e)[:120]), flush=True)
        time.sleep(4 + 8 * k)
    if len(ys) < 8: return {}
    h = len(ys) // 2; a = dl(ys[:h], **kw); a.update(dl(ys[h:], **kw)); return a


def every(L, size, **kw):
    """(ticker, frame) for the whole list; whatever is missing after the first pass is asked for once more"""
    got, left = {}, list(L)
    for turn in (1, 2):
        for i in range(0, len(left), size):
            part = left[i:i + size]; r = dl([ymap(t) for t in part], **kw)
            for t in part:
                if ymap(t) in r: got[t] = r[ymap(t)]
            print("  pass %d: %d of %d asked, %d in hand" % (turn, min(i + size, len(left)), len(left), len(got)), flush=True); time.sleep(1.5)
        left = [t for t in L if t not in got]
        if not left: break
        size = 25
    return got


def adj(d):
    """open, high, low, close adjusted, volume, factor: as lists on the frame's own days"""
    c, ac = d["Close"].to_numpy(float), d["Adj Close"].to_numpy(float); f = ac / c; q = lambda k: np.where(np.isfinite(d[k].to_numpy(float)) & (d[k].to_numpy(float) > 0), d[k].to_numpy(float) * f, ac)
    return q("Open"), q("High"), q("Low"), ac, np.nan_to_num(d["Volume"].to_numpy(float)), c / ac


def enough(n, L):
    if n < 0.8 * len(L): print("only %d of %d priced: nothing written" % (n, len(L))); sys.exit(2)


def write(name, o, gz=True):
    os.makedirs(OUT, exist_ok=True); b = json.dumps(o, separators=(",", ":")).encode(); b = gzip.compress(b, 9, mtime=0) if gz else b; open(os.path.join(OUT, name), "wb").write(b); print("wrote %s, %.1f MB" % (name, len(b) / 1e6), flush=True)


def history():
    L = names(); print("history for", len(L), flush=True); ix, none, n = {}, [], 0
    for s in range(0, len(L), SHARD):
        part = L[s:s + SHARD]; got = every(part, 50, period="max"); cal = sorted({d for x in got.values() for d in x.index if d >= pd.Timestamp(FLOOR)}); pos = {d: i for i, d in enumerate(cal)}; T = {}
        for t in part:
            d = got.get(t); d = d[d.index >= FLOOR] if d is not None else None; d = d[(d["Close"] > 0) & (d["Adj Close"] > 0)] if d is not None else None
            if d is None or not len(d): none.append(t); continue
            o, h, l, c, v, f = adj(d); i = [pos[x] for x in d.index]; miss = sorted(set(range(i[0], i[-1] + 1)) - set(i)); F, last = [], None
            for x, z in zip(d.index, f):
                if last is None or abs(z / last - 1) > 1e-5: F.append([x.strftime("%Y-%m-%d"), round(float(z), 6)]); last = z
            T[t] = {"a": i[0], "b": i[-1], "x": miss, "o": [rp(z) for z in o], "h": [rp(z) for z in h], "l": [rp(z) for z in l], "c": [rp(z) for z in c], "v": [int(z) for z in v], "f": F}
            ix[t] = ["h%02d.json.gz" % (s // SHARD), d.index[0].strftime("%Y-%m-%d"), d.index[-1].strftime("%Y-%m-%d"), len(d)]
        n += len(T); write("h%02d.json.gz" % (s // SHARD), {"cal": [d.strftime("%Y-%m-%d") for d in cal], "t": T})
    enough(n, L); write("index.json", {"built": now(), "source": "Yahoo through yfinance", "n": n, "none": none, "t": ix}, False); print("no price at all:", none, flush=True)


def tail():
    L = names(); print("tail for", len(L), flush=True); start = (dt.date.today() - dt.timedelta(days=80)).isoformat(); spy = dl(["SPY"], start=start)["SPY"]; et = dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=4); cal = list(spy.index)
    if cal[-1].date() == et.date() and (et.hour, et.minute) < (17, 15): cal = cal[:-1]                # a session still open, or closed minutes ago, is not a finished bar
    cal = cal[-KEEP:]; got = every(L, 100, start=start); T, none = {}, []
    for t in L:
        d = got.get(t); d = d.reindex(pd.DatetimeIndex(cal)) if d is not None else None
        if d is None or not d["Close"].notna().any(): none.append(t); continue
        o, h, l, c, v, f = adj(d); T[t] = {"o": [rp(z) for z in o], "h": [rp(z) for z in h], "l": [rp(z) for z in l], "c": [rp(z) for z in c], "v": [int(z) for z in v], "f": [None if not math.isfinite(z) else round(float(z), 6) for z in f]}
    enough(len(T), L); write("more_tail.json.gz", {"built": now(), "as_of": cal[-1].strftime("%Y-%m-%d"), "calendar": [d.strftime("%Y-%m-%d") for d in cal], "n": len(T), "none": none, "tickers": T}); print("no price:", none, flush=True)


def live():
    from zoneinfo import ZoneInfo
    ny = dt.datetime.now(ZoneInfo("America/New_York")); ok = ny.weekday() < 5 and (9, 40) <= (ny.hour, ny.minute) <= (16, 45)
    if not ok and "--force" not in sys.argv: print("market closed (%s New York): nothing written" % ny.strftime("%a %H:%M")); return
    L = names(); spy = dl(["SPY"], period="5d")["SPY"]; day = spy.index[-1]
    if day.date() != ny.date() and "--force" not in sys.argv: print("Yahoo's newest session is %s, a holiday here: nothing written" % day.date()); return
    got = every(L, 150, period="5d"); Q, gaps = {}, []
    for t in L:
        d = got.get(t)
        if d is None or d.index[-1] != day: gaps.append(t); continue
        r = d.iloc[-1]; p = float(d["Close"].iloc[-2]) if len(d) > 1 else None; Q[t] = [rp(float(r["Open"])), rp(float(r["High"])), rp(float(r["Low"])), rp(float(r["Close"])), int(r["Volume"] or 0), rp(p)]
    enough(len(Q) + (0 if len(Q) < .6 * len(L) else len(L)), L); write("more_live.json", {"as_of": now(), "ny_time": ny.strftime("%Y-%m-%d %H:%M"), "session": day.strftime("%Y-%m-%d"), "state": "open" if (ny.hour, ny.minute) < (16, 0) and day.date() == ny.date() else "closed", "q": Q, "gaps": gaps}, False)


if __name__ == "__main__":
    {"history": history, "tail": tail, "live": live}[sys.argv[1]]()
