# -*- coding: utf-8 -*-
"""Options fear data job (2026-12-17). Gavin: "okay lets start tracking this. are you sure theres no way to get past
history on this information. look deep", then "bet conduct this plan".

The BTC stress section has DVOL, Deribit's 30 day implied volatility index. Gavin wants the same reading for any stock.
No free source publishes a ready made index for single stocks, so this job builds the record from three places:

  dolt   DoltHub's public database post-no-preference/options, table volatility_history: a 30 day implied volatility
         (iv_current) and a realized volatility (hv_current) per stock per day, 2021 on (weekly at first, then three
         days a week, now every weekday). Pulled through DoltHub's free SQL API, no key. A ticker seen for the first
         time gets its whole history; after that only the days after the last one already stored.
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
    for fn in ("tickers.txt", "chart_extra.txt"):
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


def dolt_ticker(t, after):
    rows, last = [], after
    for _ in range(40):
        sql = ("SELECT date, iv_current, hv_current, iv_year_high, iv_year_low FROM volatility_history WHERE act_symbol='%s' "
               "AND date > '%s' ORDER BY date LIMIT 1000" % (dsym(t).replace("'", ""), last))
        got, st = dq(sql)
        rows += [drow(x, t) for x in got]
        if len(got) < 1000 and st != "RowLimit":
            break
        if not got:
            break
        last = got[-1]["date"]
    return rows


def dolt_since(after, want):
    """every symbol's rows after a date, keyset paged; kept only for the universe"""
    rows, d, s = [], after, ""
    back = {dsym(t): t for t in want}
    for _ in range(400):
        sql = ("SELECT date, act_symbol, iv_current, hv_current, iv_year_high, iv_year_low FROM volatility_history "
               "WHERE date > '%s' OR (date = '%s' AND act_symbol > '%s') ORDER BY date, act_symbol LIMIT 1000" % (d, d, s)) if s else \
              ("SELECT date, act_symbol, iv_current, hv_current, iv_year_high, iv_year_low FROM volatility_history "
               "WHERE date > '%s' ORDER BY date, act_symbol LIMIT 1000" % d)
        got, st = dq(sql)
        for x in got:
            if x["act_symbol"] in back:
                rows.append(drow(x, back[x["act_symbol"]]))
        if (len(got) < 1000 and st != "RowLimit") or not got:
            break
        d, s = got[-1]["date"], got[-1]["act_symbol"].replace("'", "")
    return rows


def block_dolt(OUT, PREV, uni):
    old = read_rows(os.path.join(PREV, "dolt.csv.gz"))
    have = {}
    for r in old:
        have[r[1]] = max(have.get(r[1], ""), r[0])
    keep = {(r[0], r[1]): r for r in old}
    new_t = [t for t in uni if t not in have]
    errs, n_new = {}, 0
    # 1. whole history for tickers not seen before (a ticker DoltHub does not carry stays "not seen" and is asked again
    #    only once a week, so a missing name does not cost a request every day)
    tried = {}
    p = os.path.join(PREV, "dolt_tried.json")
    if os.path.exists(p):
        try: tried = json.load(open(p))
        except Exception: tried = {}
    week_ago = (NOW - datetime.timedelta(days=7)).strftime("%Y-%m-%d")
    ask = [t for t in new_t if tried.get(t, "") < week_ago]
    log("dolt: %d tickers new, %d asked" % (len(new_t), len(ask)))

    def one(t):
        try:
            rows = dolt_ticker(t, "2000-01-01")
            with LOCK:
                for r in rows: keep[(r[0], r[1])] = r
                tried[t] = NOW.strftime("%Y-%m-%d")
            return len(rows)
        except Exception as e:
            with LOCK: errs[t] = str(e)[:160]
            return 0
    with ThreadPoolExecutor(6) as ex:
        n_new = sum(ex.map(one, ask))
    # 2. every symbol's newest days, from the oldest last date among names already stored (capped at 60 days back)
    n_inc = 0
    if have:
        start = max(min(have.values()), (NOW - datetime.timedelta(days=60)).strftime("%Y-%m-%d"))
        try:
            rows = dolt_since(start, [t for t in uni if t in have])
            for r in rows: keep[(r[0], r[1])] = r
            n_inc = len(rows)
        except Exception as e:
            errs["_since"] = str(e)[:200]
    rows = sorted(keep.values(), key=lambda r: (r[1], r[0]))
    write_rows(os.path.join(OUT, "dolt.csv.gz"), DH, rows)
    json.dump(tried, open(os.path.join(OUT, "dolt_tried.json"), "w"))
    tick = {}
    for r in rows: tick[r[1]] = r[0]
    return {"rows": len(rows), "tickers": len(tick), "new_rows_backfill": n_new, "new_rows_daily": n_inc,
            "newest": max(tick.values()) if tick else None, "n_errors": len(errs), "errors": dict(list(errs.items())[:20])}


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
    except Exception: pass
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
    rows, errs, none = [], {}, 0

    def one(t):
        nonlocal none
        for k in range(3):
            try:
                x = own_ticker(t, today, r)
                with LOCK:
                    if x: rows.append(x)
                    else: none += 1
                return
            except Exception as e:
                msg = "%s: %s" % (type(e).__name__, str(e)[:120])
                time.sleep(3 + 5 * k)
        with LOCK: errs[t] = msg
    with ThreadPoolExecutor(4) as ex:
        list(ex.map(one, uni))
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
            for f in {"fred": ["fred.json"], "dolt": ["dolt.csv.gz", "dolt_tried.json"], "own": ["own.csv.gz"]}.get(b, []):
                if os.path.exists(os.path.join(PREV, f)) and not os.path.exists(os.path.join(OUT, f)):
                    shutil.copyfile(os.path.join(PREV, f), os.path.join(OUT, f))
        secs[b] = round(time.time() - t0)
        log(b, "done in", secs[b], "s:", json.dumps({k: v for k, v in REP["blocks"][b].items() if k != "trace"}, default=str)[:900])
    REP["seconds"] = secs
    json.dump(REP, open(os.path.join(OUT, "report.json"), "w"), indent=1, default=str)
    log("report written")


if __name__ == "__main__":
    main()
