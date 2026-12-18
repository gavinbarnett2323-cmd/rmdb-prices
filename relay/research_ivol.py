# -*- coding: utf-8 -*-
"""Options fear data job (2026-12-17). Gavin: "okay lets start tracking this. are you sure theres no way to get past
history on this information. look deep", then "bet conduct this plan".

The BTC stress section has DVOL, Deribit's 30 day implied volatility index. Gavin wants the same reading for any stock.
No free source publishes a ready made index for single stocks, so this job builds the record from three places:

  dolt   DoltHub's public database post-no-preference/options, table volatility_history: a 30 day implied volatility
         (iv_current) and a realized volatility (hv_current) per stock per day, February 2019 on (weekly at first, then
         three days a week, now every weekday). Pulled through DoltHub's free CSV API, no key: the whole table in one streamed
         download each run, kept only for the tickers here.
  fred   Cboe's volatility indexes on FRED, no key: VIX and its 3 month, Nasdaq 100, Russell 2000, Dow, emerging
         markets, Brazil, gold, oil, and the five single stock indexes Cboe still publishes (Apple, Amazon, Google,
         Goldman Sachs, IBM), daily from 2010 or earlier. Built the way DVOL and the VIX are built.
  own    Our own record, so it does not depend on anyone else: each weekday after the close, every optionable ticker's
         option chain from Yahoo (yfinance), turned into a 30 day implied volatility by the VIX method (out of the money
         puts and calls of the two expiries around 30 days, interpolated to 30 days), plus the at the money implied
         volatility and the put skew (the 90% put's implied volatility less the at the money one) from Yahoo's own
         per contract figures. There is no archive of past chains, so this record starts on its first run.

Output: the folder given as argv[1]; the workflow publishes it to the ORPHAN branch research-ivol, folder data/.
A rerun reuses argv[2] (the last run's data). A block that fails keeps the last run's file and says so in report.json.
Honest limits: DoltHub covers many names, not all, and has missing days; FRED's single stock indexes cover five names;
our own record is only as old as this job. Research only. Nothing on the decision path reads it.
"""
import csv
import datetime
import gzip
import io
import json
import math
import os
import shutil
import sys
import threading
import time
import traceback
import urllib.parse
from concurrent.futures import ThreadPoolExecutor

import requests
import warnings
warnings.filterwarnings("ignore", category=DeprecationWarning)

HERE = os.path.dirname(os.path.abspath(__file__))
NOW = datetime.datetime.now(datetime.timezone.utc)
DEFAULT_BLOCKS = "fred,dolt,own"
DOLT = "https://www.dolthub.com/api/v1alpha1/post-no-preference/options/master"
FRED_IDS = ["VIXCLS", "VXVCLS", "VXNCLS", "RVXCLS", "VXDCLS", "VXEEMCLS", "VXEWZCLS", "GVZCLS", "OVXCLS",
            "VXAPLCLS", "VXAZNCLS", "VXGOGCLS", "VXGSCLS", "VXIBMCLS", "VXSLVCLS", "VXFXICLS", "VXXLECLS", "VXGDXCLS"]
REP = {"at": NOW.strftime("%Y-%m-%dT%H:%M:%SZ"), "blocks": {}}
LOCK = threading.Lock()
S = requests.Session()
S.headers["User-Agent"] = "rmdb-prices research-ivol (github actions; research only)"


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def universe():
    seen, out = set(), []
    for fn in ("tickers.txt", "chart_extra.txt", "ivol_extra.txt"):
        p = os.path.join(HERE, fn)
        if not os.path.exists(p):
            continue
        for line in open(p):
            t = line.split("#")[0].strip().upper()
            if not t or t.startswith("^") or "=" in t or t in seen:
                continue
            seen.add(t); out.append(t)
    lim = int(os.environ.get("LIMIT", "0") or 0)
    return out[:lim] if lim > 0 else out


def read_rows(path):
    if not os.path.exists(path):
        return []
    with gzip.open(path, "rt", newline="") as f:
        r = csv.reader(f); next(r, None)
        return [row for row in r]


def write_rows(path, header, rows):
    with gzip.open(path, "wt", newline="") as f:
        w = csv.writer(f); w.writerow(header); w.writerows(rows)


def get(url, tries=5, timeout=90):
    last = None
    for k in range(tries):
        try:
            r = S.get(url, timeout=timeout)
            if r.status_code == 200:
                return r
            last = "HTTP %d" % r.status_code
        except Exception as e:
            last = "%s: %s" % (type(e).__name__, str(e)[:120])
        time.sleep(2 + 3 * k)
    raise RuntimeError(last)


# ---------------------------------------------------------------- fred
def block_fred(OUT, PREV, uni):
    out, bad = {}, {}
    old = {}
    p = os.path.join(PREV, "fred.json")
    if os.path.exists(p):
        try: old = json.load(open(p))
        except Exception: old = {}
    for sid in FRED_IDS:
        try:
            txt = get("https://fred.stlouisfed.org/graph/fredgraph.csv?id=" + sid).text
            d, v = [], []
            for line in txt.splitlines()[1:]:
                a = line.split(",")
                if len(a) < 2 or a[1] in ("", "."):
                    continue
                try: v.append(round(float(a[1]), 2)); d.append(a[0])
                except ValueError: pass
            if not d:
                raise RuntimeError("no rows")
            out[sid] = {"d": d, "v": v}
        except Exception as e:
            bad[sid] = str(e)[:160]
            if sid in old: out[sid] = old[sid]
    json.dump(out, open(os.path.join(OUT, "fred.json"), "w"), separators=(",", ":"))
    return {"series": len(out), "failed": bad, "last": {k: v["d"][-1] for k, v in out.items()}}


# ---------------------------------------------------------------- dolt
DH = ["date", "ticker", "iv", "hv", "iv_hi", "iv_lo"]


def dq(sql):
    r = get(DOLT + "?q=" + urllib.parse.quote(sql), timeout=120).json()
    st = r.get("query_execution_status")
    if st not in ("Success", "RowLimit"):
        raise RuntimeError("dolthub: %s %s" % (st, str(r.get("query_execution_message"))[:160]))
    return r.get("rows") or [], st


def dsym(t):
    return t.replace("-", ".")


def drow(x, t):
    f = lambda k: "" if x.get(k) in (None, "") else x[k]
    return [x["date"], t, f("iv_current"), f("hv_current"), f("iv_year_high"), f("iv_year_low")]


DOLT_CSV = "https://www.dolthub.com/csv/post-no-preference/options/master/volatility_history"


def block_dolt(OUT, PREV, uni):
    """the whole volatility_history table through DoltHub's CSV API (one streamed download), kept only for the universe.
    Bulk SQL queries proved too slow (40 seconds or more each, 2026-12-17), so the table is read in one pass every run."""
    old = read_rows(os.path.join(PREV, "dolt.csv.gz"))
    keep = {(r[0], r[1]): r for r in old}
    back = {dsym(t): t for t in uni}
    t0, n_all, n_kept, bad, nbytes = time.time(), 0, 0, 0, [0]
    last_err = None
    for k in range(3):
        try:
            with S.get(DOLT_CSV, stream=True, timeout=(60, 900)) as r:
                if r.status_code != 200:
                    raise RuntimeError("HTTP %d" % r.status_code)

                def lines():
                    for raw in r.iter_lines(chunk_size=1 << 20):
                        nbytes[0] += len(raw) + 1
                        yield raw.decode("utf-8", "replace")
                rd = csv.reader(lines())
                head = next(rd)
                ix = {h: n for n, h in enumerate(head)}
                need = ["date", "act_symbol", "iv_current", "hv_current", "iv_year_high", "iv_year_low"]
                miss = [h for h in need if h not in ix]
                if miss:
                    raise RuntimeError("columns missing: %s (have %s)" % (miss, head))
                for row in rd:
                    n_all += 1
                    if n_all % 1000000 == 0:
                        log("dolt: %d rows read, %d kept, %.0f MB, %.0f s" % (n_all, n_kept, nbytes[0] / 1e6, time.time() - t0))
                    try:
                        t = back.get(row[ix["act_symbol"]])
                    except IndexError:
                        bad += 1; continue
                    if not t:
                        continue
                    x = {h: row[ix[h]] for h in need}
                    keep[(x["date"], t)] = drow(x, t); n_kept += 1
            last_err = None
            break
        except Exception as e:
            last_err = "%s: %s" % (type(e).__name__, str(e)[:200])
            log("dolt: try %d failed after %d rows: %s" % (k + 1, n_all, last_err))
            n_all = n_kept = 0; nbytes[0] = 0
            time.sleep(20 + 40 * k)
    if last_err:
        raise RuntimeError(last_err)
    rows = sorted(keep.values(), key=lambda r: (r[1], r[0]))
    write_rows(os.path.join(OUT, "dolt.csv.gz"), DH, rows)
    tick = {}
    for r in rows: tick[r[1]] = r[0]
    first = min((r[0] for r in rows), default=None)
    return {"rows": len(rows), "tickers": len(tick), "table_rows": n_all, "kept": n_kept, "bad_lines": bad, "mb": round(nbytes[0] / 1e6, 1),
            "seconds": round(time.time() - t0), "first": first, "newest": max(tick.values()) if tick else None,
            "not_in_dolthub": len([t for t in uni if t not in tick])}


# ---------------------------------------------------------------- own (Yahoo chains, VIX method)
OH = ["date", "ticker", "spot", "iv30", "atm30", "put90", "skew", "exp1", "exp2", "n_strikes"]


def var_vix(calls, puts, F, T, r):
    """the VIX formula's variance for one expiry, from mid prices of out of the money options"""
    q = {}
    for df, kind in ((calls, "c"), (puts, "p")):
        for _, x in df.iterrows():
            b, a = x.get("bid"), x.get("ask")
            if b is None or a is None or not (a > 0) or not (b > 0) or a < b:
                continue
            q.setdefault(float(x["strike"]), {})[kind] = (b + a) / 2
    ks = sorted(q)
    if len(ks) < 5:
        return None, 0
    below = [k for k in ks if k <= F]
    if not below:
        return None, 0
    K0 = below[-1]
    used, tot = 0, 0.0
    for i, k in enumerate(ks):
        if k < K0: p = q[k].get("p")
        elif k > K0: p = q[k].get("c")
        else:
            a = [v for v in (q[k].get("p"), q[k].get("c")) if v is not None]
            p = sum(a) / len(a) if a else None
        if p is None:
            continue
        dk = (ks[min(i + 1, len(ks) - 1)] - ks[max(i - 1, 0)]) / (2 if 0 < i < len(ks) - 1 else 1)
        tot += dk / (k * k) * math.exp(r * T) * p; used += 1
    if used < 5:
        return None, used
    v = 2 / T * tot - (F / K0 - 1) ** 2 / T
    return (v if v > 0 else None), used


def own_ticker(t, today, r):
    import yfinance as yf
    tk = yf.Ticker(t)
    exps = list(tk.options or [])
    if not exps:
        return None
    td = datetime.date.fromisoformat(today)
    dte = [(e, (datetime.date.fromisoformat(e) - td).days) for e in exps]
    dte = [(e, d) for e, d in dte if d >= 7]
    if not dte:
        return None
    lo = [x for x in dte if x[1] <= 30]; hi = [x for x in dte if x[1] > 30]
    pick = ([lo[-1]] if lo else []) + ([hi[0]] if hi else [])
    spot = None
    try: spot = float(tk.fast_info["last_price"])
    except Exception: pass   # yfinance warns fast_info is deprecated; the chain's own underlying price is the fallback below
    vs, atm, p90, n = [], [], [], 0
    for e, d in pick:
        ch = tk.option_chain(e)
        c, p = ch.calls, ch.puts
        if spot is None:
            try: spot = float((ch.underlying or {}).get("regularMarketPrice"))
            except Exception: pass
        if not spot:
            return None
        T = (d + 0.7) / 365.0   # to the close on expiry day, roughly
        cm = c.assign(m=(c["bid"] + c["ask"]) / 2).set_index("strike")["m"]
        pm = p.assign(m=(p["bid"] + p["ask"]) / 2).set_index("strike")["m"]
        both = [k for k in cm.index if k in pm.index and cm[k] > 0 and pm[k] > 0]
        F = spot
        if both:
            k = min(both, key=lambda k: abs(cm[k] - pm[k]))
            F = k + math.exp(r * T) * (cm[k] - pm[k])
        v, used = var_vix(c, p, F, T, r)
        n += used
        vs.append((d, v))
        def ivat(df, K):
            df = df[(df["impliedVolatility"] > 0.01) & (df["impliedVolatility"] < 5)]
            if df.empty: return None
            i = (df["strike"] - K).abs().idxmin()
            return float(df.loc[i, "impliedVolatility"]) if abs(df.loc[i, "strike"] / K - 1) < 0.05 else None
        a = [x for x in (ivat(c, spot), ivat(p, spot)) if x]
        atm.append((d, sum(a) / len(a) if a else None)); p90.append((d, ivat(p, 0.9 * spot)))

    def interp(pts):
        pts = [(d, v) for d, v in pts if v is not None]
        if not pts: return None
        if len(pts) == 1: return pts[0][1]
        (d1, v1), (d2, v2) = pts[0], pts[1]
        w = (d2 - 30) / (d2 - d1) if d2 != d1 else 1
        return w * v1 + (1 - w) * v2
    vv = [(d, v * d) for d, v in vs if v is not None]   # total variance, interpolated in time like the VIX
    iv30 = None
    if len(vv) == 2:
        (d1, w1), (d2, w2) = vv
        tv = w1 + (w2 - w1) * (30 - d1) / (d2 - d1) if d2 != d1 else w1
        iv30 = math.sqrt(max(tv / 30, 0))
    elif len(vv) == 1:
        iv30 = math.sqrt(vv[0][1] / vv[0][0])
    a30, p30 = interp(atm), interp(p90)
    rnd = lambda x: "" if x is None else round(x, 4)
    return [today, t, round(spot, 4), rnd(iv30), rnd(a30), rnd(p30), rnd(None if (p30 is None or a30 is None) else p30 - a30),
            pick[0][0] if pick else "", pick[1][0] if len(pick) > 1 else "", n]


def block_own(OUT, PREV, uni):
    try:
        from zoneinfo import ZoneInfo
        today = datetime.datetime.now(ZoneInfo("America/New_York")).date().isoformat()
    except Exception:
        today = datetime.date.today().isoformat()
    if datetime.date.fromisoformat(today).weekday() >= 5:
        shutil.copyfile(os.path.join(PREV, "own.csv.gz"), os.path.join(OUT, "own.csv.gz")) if os.path.exists(os.path.join(PREV, "own.csv.gz")) else None
        return {"skipped": "weekend", "date": today}
    r = 0.04
    try:
        txt = get("https://fred.stlouisfed.org/graph/fredgraph.csv?id=DTB3").text.strip().splitlines()
        for line in reversed(txt[1:]):
            a = line.split(",")
            if len(a) > 1 and a[1] not in ("", "."):
                r = float(a[1]) / 100; break
    except Exception:
        pass
    old = [x for x in read_rows(os.path.join(PREV, "own.csv.gz")) if x[0] != today]
    rows, errs, empty = [], {}, []
    pause = [0.0]   # a shared cool down: Yahoo rate limits the whole runner, so every thread waits it out

    def one(t, slow):
        msg = ""
        for k in range(4):
            wait = pause[0] - time.time()
            if wait > 0: time.sleep(wait)
            time.sleep(slow)
            try:
                x = own_ticker(t, today, r)
                with LOCK:
                    if x: rows.append(x); errs.pop(t, None)
                    else: empty.append(t)
                return
            except Exception as e:
                msg = "%s: %s" % (type(e).__name__, str(e)[:120])
                if "RateLimit" in msg or "Too Many" in msg:
                    with LOCK: pause[0] = max(pause[0], time.time() + 90)
                else:
                    time.sleep(3 + 5 * k)
        with LOCK: errs[t] = msg
    with ThreadPoolExecutor(2) as ex:
        list(ex.map(lambda t: one(t, 0.8), uni))
    # an empty options list is also what a rate limited answer looks like, so the empties and the errors get one slow
    # second pass after a cool down
    again = sorted(set(empty) | set(errs))
    log("own: first pass %d rows, %d empty, %d errors; second pass on %d" % (len(rows), len(empty), len(errs), len(again)))
    empty.clear()
    if again:
        time.sleep(120)
        for t in again:
            one(t, 1.5)
    none = len(set(empty))
    allr = sorted(old + rows, key=lambda x: (x[1], x[0]))
    write_rows(os.path.join(OUT, "own.csv.gz"), OH, allr)
    return {"date": today, "rate": r, "today_rows": len(rows), "no_options": none, "n_errors": len(errs),
            "errors": dict(list(errs.items())[:20]), "with_iv30": sum(1 for x in rows if x[3] != ""), "total_rows": len(allr)}


BLOCKS = {"fred": block_fred, "dolt": block_dolt, "own": block_own}


def main():
    OUT = sys.argv[1] if len(sys.argv) > 1 else os.path.join(HERE, "research", "ivol")
    PREV = sys.argv[2] if len(sys.argv) > 2 else os.path.join(OUT, "_none")
    os.makedirs(OUT, exist_ok=True)
    uni = universe()
    want = [b.strip() for b in (os.environ.get("BLOCKS", "").strip() or DEFAULT_BLOCKS).split(",") if b.strip()]
    REP["universe"] = len(uni); REP["asked"] = want
    log("options fear job:", len(uni), "tickers, blocks", want)
    secs = {}
    for b in want:
        fn = BLOCKS.get(b)
        if fn is None:
            REP["blocks"][b] = {"error": "no such block"}; continue
        t0 = time.time()
        try:
            REP["blocks"][b] = fn(OUT, PREV, uni)
        except Exception as e:
            REP["blocks"][b] = {"error": "%s: %s" % (type(e).__name__, str(e)[:200]), "trace": traceback.format_exc()[-1200:], "kept_last_run": True}
            for f in {"fred": ["fred.json"], "dolt": ["dolt.csv.gz"], "own": ["own.csv.gz"]}.get(b, []):
                if os.path.exists(os.path.join(PREV, f)) and not os.path.exists(os.path.join(OUT, f)):
                    shutil.copyfile(os.path.join(PREV, f), os.path.join(OUT, f))
        secs[b] = round(time.time() - t0)
        log(b, "done in", secs[b], "s:", json.dumps({k: v for k, v in REP["blocks"][b].items() if k != "trace"}, default=str)[:900])
    REP["seconds"] = secs
    json.dump(REP, open(os.path.join(OUT, "report.json"), "w"), indent=1, default=str)
    log("report written")


if __name__ == "__main__":
    main()
