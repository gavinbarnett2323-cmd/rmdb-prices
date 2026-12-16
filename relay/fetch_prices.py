# -*- coding: utf-8 -*-
"""Price relay (yfinance) — runs on a GitHub Actions runner (real egress). Batched, FREE, no API key.
Raw Stooq/Yahoo HTTP endpoints 404/401 from datacenter IPs; yfinance handles Yahoo's cookie+crumb and
browser-impersonation. Writes prices.json = [{"symbol","price","low","high","asof"}] — the exact shape
sweep_prices.py --from-file consumes. The Claude price-sweep task then just web_fetches the committed
prices.json (one static raw.githubusercontent.com read) — near-zero usage, no flaky calls.

HARDENED 2026-07-06 (Gavin's standing order: "every single one gets run through"). Root cause of the
3-day staleness: a single 1,046-ticker yf.download returned an empty frame (Yahoo throttling / yfinance
break), the old code wrote rows=[] UNCONDITIONALLY, overwrote the last-good prices.json with [], committed
it, and every daily sweep since merged nothing while the header still stamped "now". Fixes:
  (1) CHUNKED + RETRIED fetch (batches, N retries) instead of one fragile mega-call — the actual coverage fix.
  (2) CARRY-FORWARD last-good per ticker — any name that fails THIS run keeps its prior price + honest asof,
      so every ticker always carries a value and nothing silently vanishes from the board.
  (3) EMPTY-WRITE GUARD — if fresh coverage < MIN_FRESH_FRAC (or zero), REFUSE to overwrite the good file
      and sys.exit(1) so the Actions run goes RED and Gavin is notified, instead of silently shipping [].

LOW/HIGH ADDED 2026-08-29 (Gavin caught it: a NOW GTC limit at $124.00 filled, but the board never knew —
it only ever stored ONE close-ish price per ticker per day, so it could not tell that the session's LOW
touched the resting limit, only that the last price it saw was above it). yfinance's same 5d/1d download
already returns Low/High columns at zero extra API cost — this just keeps them instead of discarding them.
Every ticker now carries {price, low, high, asof} so sweep_prices.py can answer "did today's range cross
a resting limit or buy_trigger" retroactively, without any additional fetch or usage.
BAR-ANCHORED STAMPS 2026-12-15. GitHub ran this relay's cron 15 to 18 hours late (the 12/14 evening runs fired
mid-session on 12/15), and on the evening of 12/15 Yahoo's daily bar for that day came back with Low/High but a
NaN Close. The old code took `closes.ffill().iloc[-1]` (so the 12/14 close) beside the LAST row's low/high (the
12/15 range) and stamped both with the fetch time: 1,161 of 1,163 names carried Monday's close under Tuesday's
date, some outside their own low/high. Now price, low and high all come from ONE row, the last row with a real
close that is a FINISHED session (a bar dated today on the Eastern clock while the cash session is still open is
partial and skipped: the relay is end of day by design), and `asof` is that bar's own session ("YYYY-MM-DD 21:00
UTC", which sweep_prices._asof_day reads back as that date). `fetched` carries the runner's clock.
"""
import json, os, datetime, sys, time
import yfinance as yf
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
PRICES = os.path.join(HERE, "prices.json")

# Yahoo uses '-' where our keys use no separator for share classes (BRK.B -> BRK-B).
YMAP = {"BRKB": "BRK-B", "BFB": "BF-B"}
def ymap(t): return YMAP.get(t, t)

BATCH = 150            # tickers per yf.download call (a 1,046 mega-call is what broke)
RETRIES = 3            # attempts per batch
SLEEP = 2.0            # seconds between retries / batches (be gentle on Yahoo)
MIN_FRESH_FRAC = 0.60  # refuse to publish if fewer than this frac of tickers priced FRESH this run


def _load_last_good():
    """Prior prices.json as {symbol: {"price","low","high","asof"}} for carry-forward. Missing/empty -> {}.
    Back-compat: a prices.json written before 2026-08-29 has no low/high — those come back as None, which
    the touch-detection in sweep_prices.py treats as "no range known" rather than a false touch."""
    try:
        data = json.load(open(PRICES))
        return {r["symbol"]: {"price": r["price"], "low": r.get("low"), "high": r.get("high"),
                               "asof": r.get("asof")}
                for r in data if r.get("price") is not None}
    except Exception:
        return {}


def _session_now():
    """(today on the US/Eastern clock, cash session still open?). 16:10 leaves the closing print time to land."""
    try:
        from zoneinfo import ZoneInfo
        n = datetime.datetime.now(ZoneInfo("America/New_York"))
    except Exception:
        n = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(hours=5)
    return n.date(), (n.weekday() < 5 and n.time() < datetime.time(16, 10))


def _fetch_batch(ysyms):
    """Return {yahoo_symbol: {"price","low","high"}} for one batch, with retries. {} on total failure.
    Close/Low/High all come off the SAME yf.download call — pulling all three costs nothing extra."""
    for attempt in range(1, RETRIES + 1):
        try:
            df = yf.download(ysyms, period="5d", interval="1d", progress=False,
                             threads=True, auto_adjust=False)
            if df is None or getattr(df, "empty", True):
                raise ValueError("empty frame")
            if isinstance(df.columns, pd.MultiIndex):
                closes, lows, highs = df["Close"], df["Low"], df["High"]
            elif "Close" in df.columns:
                closes = df[["Close"]].rename(columns={"Close": ysyms[0]})
                lows = df[["Low"]].rename(columns={"Low": ysyms[0]})
                highs = df[["High"]].rename(columns={"High": ysyms[0]})
            else:
                closes = df; lows = df; highs = df
            # ONE row per symbol (2026-12-15): the last row with a real close that is a finished session. Never a
            # forward-filled close beside another day's range, never today's bar while the session is open.
            today_et, open_now = _session_now()
            out = {}
            for ys in ysyms:
                try:
                    col = closes[ys].dropna()
                    if open_now and len(col) and pd.Timestamp(col.index[-1]).date() >= today_et:
                        col = col.iloc[:-1]
                    if not len(col):
                        continue
                    ix = col.index[-1]
                    lo = lows[ys].get(ix) if ys in lows.columns else None
                    hi = highs[ys].get(ix) if ys in highs.columns else None
                    out[ys] = {
                        "price": float(col.iloc[-1]),
                        "low": float(lo) if lo is not None and pd.notna(lo) else None,
                        "high": float(hi) if hi is not None and pd.notna(hi) else None,
                        "bar": pd.Timestamp(ix).strftime("%Y-%m-%d"),
                    }
                except Exception:
                    pass
            if out:
                return out
            raise ValueError("no non-NaN closes")
        except Exception as e:
            print("  batch attempt %d/%d failed: %s" % (attempt, RETRIES, e), flush=True)
            time.sleep(SLEEP)
    return {}


def _notice(title, msg):
    """One GitHub Actions notice (readable later through the check run's annotations, since the run log's host is
    not reachable from the vault). Single line, capped."""
    m = str(msg).replace("%", "%25").replace("\r", " ").replace("\n", " | ")[:3000]
    print("::notice title=%s::%s" % (title, m), flush=True)


def _rows(df, n=3):
    try:
        d = df.tail(n)
        return "; ".join("%s -> %s" % (repr(ix), {str(c): (None if pd.isna(v) else round(float(v), 4)) for c, v in row.items()}) for ix, row in d.iterrows())
    except Exception as e:
        return "rows ERR %r" % e


def _diag():
    """What Yahoo is handing this runner for SPY right now, by four roads (2026-12-16: Tuesday's bar came back with a
    Low and a High but no Close for 14 hours while Yahoo's own page showed 688.57). Never fatal."""
    import platform
    now = datetime.datetime.now(datetime.timezone.utc)
    _notice("diag0 versions", "yfinance %s pandas %s python %s utc %s session_now %s" % (getattr(yf, "__version__", "?"), pd.__version__, platform.python_version(), now.strftime("%Y-%m-%d %H:%M"), _session_now()))
    try:
        df = yf.download(["SPY", "^VIX", "TSLA"], period="5d", interval="1d", progress=False, threads=True, auto_adjust=False)
        _notice("diag1 download batch SPY", _rows(df.xs("SPY", axis=1, level=1)) if isinstance(df.columns, pd.MultiIndex) else _rows(df))
        _notice("diag1 download batch VIX", _rows(df.xs("^VIX", axis=1, level=1)) if isinstance(df.columns, pd.MultiIndex) else "n/a")
    except Exception as e:
        _notice("diag1 download batch", "ERR %r" % e)
    try:
        _notice("diag2 Ticker.history period5d", _rows(yf.Ticker("SPY").history(period="5d", interval="1d", auto_adjust=False)))
    except Exception as e:
        _notice("diag2 Ticker.history period5d", "ERR %r" % e)
    try:
        st = (now - datetime.timedelta(days=9)).strftime("%Y-%m-%d")
        _notice("diag3 Ticker.history start", _rows(yf.Ticker("SPY").history(start=st, interval="1d", auto_adjust=False)))
    except Exception as e:
        _notice("diag3 Ticker.history start", "ERR %r" % e)
    try:
        url = "https://query1.finance.yahoo.com/v8/finance/chart/SPY?range=5d&interval=1d"
        try:
            from curl_cffi import requests as _rq
            js = _rq.get(url, impersonate="chrome", timeout=25).json()
        except Exception:
            import urllib.request as _u
            js = json.loads(_u.urlopen(_u.Request(url, headers={"User-Agent": "Mozilla/5.0"}), timeout=25).read())
        r0 = js["chart"]["result"][0]; q = r0["indicators"]["quote"][0]; m = r0.get("meta", {})
        ts = [datetime.datetime.fromtimestamp(t, datetime.timezone.utc).strftime("%m-%d %H:%M") for t in r0.get("timestamp", [])]
        _notice("diag4 raw chart", "ts %s close %s high %s low %s vol %s | meta regularMarketPrice %s regularMarketTime %s previousClose %s chartPreviousClose %s tradingPeriod %s" % (
            ts, q.get("close"), q.get("high"), q.get("low"), q.get("volume"), m.get("regularMarketPrice"), m.get("regularMarketTime"), m.get("previousClose"), m.get("chartPreviousClose"), (m.get("currentTradingPeriod") or {}).get("regular")))
    except Exception as e:
        _notice("diag4 raw chart", "ERR %r" % e)
    try:
        fi = yf.Ticker("SPY").fast_info
        _notice("diag5 fast_info", {k: fi.get(k) for k in ("lastPrice", "previousClose", "regularMarketPreviousClose", "dayHigh", "dayLow", "open")})
    except Exception as e:
        _notice("diag5 fast_info", "ERR %r" % e)


def main():
    tk = [l.strip().upper() for l in open(os.path.join(HERE, "tickers.txt"))
          if l.strip() and not l.startswith("#")]
    asof = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    last_good = _load_last_good()
    try:
        _diag()
    except Exception as _e:
        print("diag failed (never fatal): %r" % _e, flush=True)
    print("yfinance", getattr(yf, "__version__", "?"), "| fetching", len(tk),
          "tickers in batches of", BATCH, "| last-good has", len(last_good), "names", flush=True)

    fresh = {}   # our-ticker -> {"price","low","high"} (priced THIS run)
    ysyms_all = [ymap(t) for t in tk]
    for i in range(0, len(ysyms_all), BATCH):
        chunk = ysyms_all[i:i + BATCH]
        got = _fetch_batch(chunk)
        # map yahoo symbols back to our ticker keys
        for t in tk:
            if ymap(t) in got:
                g = got[ymap(t)]
                fresh[t] = {"price": round(g["price"], 2),
                            "low": round(g["low"], 2) if g.get("low") is not None else None,
                            "high": round(g["high"], 2) if g.get("high") is not None else None,
                            "bar": g.get("bar")}
        print("  batch %d-%d: +%d priced (running %d/%d)"
              % (i, i + len(chunk), len(got), len(fresh), len(tk)), flush=True)
        time.sleep(SLEEP)

    frac = len(fresh) / max(1, len(tk))
    # GUARD: never overwrite good data with a bad run. Go RED so Gavin is notified.
    if frac < MIN_FRESH_FRAC:
        print("RELAY GUARD TRIPPED: only %d/%d (%.0f%%) priced fresh — below %.0f%% floor. "
              "NOT overwriting prices.json (keeping last-good). Exiting non-zero."
              % (len(fresh), len(tk), 100 * frac, 100 * MIN_FRESH_FRAC), flush=True)
        sys.exit(1)

    # Build full output: fresh where we have it, carry-forward last-good (with its OLD asof) elsewhere,
    # so EVERY ticker is present. Honest per-ticker asof = never fake a "now" onto a carried price, and a
    # carried row's low/high is the OLD session's range, not today's — still useful for "when did this last
    # touch X", never mistaken for today's touch since asof makes the date explicit.
    rows, carried, no_range = [], 0, 0
    for t in tk:
        if t in fresh:
            f = fresh[t]
            rows.append({"symbol": t, "price": f["price"], "low": f["low"], "high": f["high"],
                         "asof": (f["bar"] + " 21:00 UTC") if f.get("bar") else asof, "fetched": asof})
            if f["low"] is None or f["high"] is None:
                no_range += 1
        elif t in last_good:
            lg = last_good[t]
            rows.append({"symbol": t, "price": lg["price"], "low": lg.get("low"), "high": lg.get("high"),
                         "asof": lg.get("asof")})
            carried += 1
    json.dump(rows, open(PRICES, "w"), indent=0)
    if no_range:
        print("  note: %d fresh-priced ticker(s) had no low/high this run (price-only fallback)" % no_range,
              flush=True)

    bars = {}
    for f in fresh.values():
        bars[f.get("bar")] = bars.get(f.get("bar"), 0) + 1
    print("  sessions priced this run: %s" % ", ".join("%s x%d" % (b, n) for b, n in sorted(bars.items(), key=lambda kv: str(kv[0]))), flush=True)

    never = [t for t in tk if t not in fresh and t not in last_good]
    print("relay(yfinance): %d fresh + %d carried = %d/%d published as of %s | never-priced(%d): %s"
          % (len(fresh), carried, len(rows), len(tk), asof, len(never),
             ",".join(never[:30]) + ("..." if len(never) > 30 else "")), flush=True)


if __name__ == "__main__":
    main()
