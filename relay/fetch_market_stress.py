#!/usr/bin/env python3
"""Stock market stress relay (2026-12-16): the inputs of the S&P 500 holder, leverage and fear reading that Yahoo stock bars do not carry.

  yahoo    S&P 500 and Nasdaq 100 futures (front month) with their indexes, total return indexes and the 13 week bill rate, to measure
           the financing cost built into the futures; VIX, 3 month VIX and 9 day VIX closes
  cboe     the equity put/call ratio, from Cboe's own daily market statistics (the last sessions)
  cftc     asset manager and leveraged fund positions in E-mini S&P 500 futures (weekly, public reporting API)
  aaii     the AAII survey, weekly bulls, neutral and bears
  ssga     SPY's shares outstanding and net asset value by day (the fund's own history file)

Writes relay/market_stress_recent.json (every run: the last 160 sessions and 80 weeks) and relay/market_stress_history.json.gz (a push, a run by
hand, and Saturdays: everything). A source that fails is named in "status" and keeps the last file's values. Public data, no keys, display only."""
import datetime as dt
import gzip
import io
import json
import math
import os
import re
import sys
import time

import pandas as pd
import requests
import yfinance as yf

HERE = os.path.dirname(os.path.abspath(__file__))
RECENT, HIST = os.path.join(HERE, "market_stress_recent.json"), os.path.join(HERE, "market_stress_history.json.gz")
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"}
SYMS = ["ES=F", "^GSPC", "^SP500TR", "NQ=F", "^NDX", "^IRX", "^VIX", "^VIX3M", "^VIX9D"]
NEED = {"ES=F", "^GSPC", "^SP500TR", "^IRX", "^VIX"}
KEEP, WEEKS, PC_DAYS = 160, 80, 14
num = lambda x, nd=6: (lambda v: round(v, nd) if math.isfinite(v) else None)(float(x)) if x is not None and str(x) not in ("", "nan", "None") else None


def web(u, **k):
    h = dict(UA); h.update(k.pop("headers", {}))
    return requests.get(u, headers=h, timeout=60, **k)


def yahoo():
    out = {}
    today = dt.datetime.now(dt.timezone.utc)
    for s in SYMS:
        df = None
        for a in range(4):
            try:
                df = yf.Ticker(s).history(period="max", interval="1d", auto_adjust=False, actions=False)
                if df is not None and len(df):
                    break
            except Exception as e:
                print(s, type(e).__name__, str(e)[:120], flush=True)
            time.sleep(2 + 3 * a)
        if df is None or not len(df):
            if s in NEED:
                raise RuntimeError("no bars for " + s)
            print("yahoo", s, "no bars, left out", flush=True); continue
        df = df.dropna(subset=["Close"])
        d = [x.strftime("%Y-%m-%d") for x in pd.DatetimeIndex(df.index).tz_localize(None)]
        c = [num(x, 4) for x in df["Close"]]
        if d and d[-1] == today.strftime("%Y-%m-%d") and today.hour < 21:      # a session that is still trading is left out
            d, c = d[:-1], c[:-1]
        out[s] = {"d": d, "c": c}
        print("yahoo %-9s %5d %s .. %s" % (s, len(d), d[0], d[-1]), flush=True)
    return out


def cboe(days):
    out = {}
    for day in days:
        r = web("https://cdn.cboe.com/data/us/options/market_statistics/daily/%s_daily_options" % day)
        if not r.ok:
            print("cboe", day, r.status_code, flush=True); continue
        hits = []

        def walk(x):
            if isinstance(x, dict):
                if "EQUITY PUT/CALL RATIO" in str(x.get("name") or x.get("label") or "").upper():
                    hits.append(x.get("value"))
                for v in x.values():
                    walk(v)
            elif isinstance(x, list):
                for v in x:
                    walk(v)
        walk(r.json())
        v = [float(h) for h in hits if h not in (None, "")]
        if v and 0.1 < v[0] < 5:
            out[day] = v[0]
        time.sleep(0.5)
    if not out:
        raise RuntimeError("no equity put/call values")
    print("cboe", out, flush=True)
    return out


def cftc():
    q = ("https://publicreporting.cftc.gov/resource/gpe5-46if.json?$select=report_date_as_yyyy_mm_dd,open_interest_all,asset_mgr_positions_long,"
         "asset_mgr_positions_short,lev_money_positions_long,lev_money_positions_short&$where=cftc_contract_market_code='13874A'"
         "&$order=report_date_as_yyyy_mm_dd&$limit=5000")
    r = web(q); r.raise_for_status()
    rows = [[x["report_date_as_yyyy_mm_dd"][:10]] + [num(x.get(k), 0) for k in ("open_interest_all", "asset_mgr_positions_long", "asset_mgr_positions_short",
            "lev_money_positions_long", "lev_money_positions_short")] for x in r.json()]
    if len(rows) < 500:
        raise RuntimeError("only %d rows" % len(rows))
    print("cftc", len(rows), rows[-1], flush=True)
    return rows


def aaii():
    r = web("https://www.aaii.com/files/surveys/sentiment.xls", headers={"Referer": "https://www.aaii.com/sentimentsurvey/sent_results"}); r.raise_for_status()
    x = pd.read_excel(io.BytesIO(r.content), sheet_name=0, header=None)
    rows = []
    for a in x.itertuples(index=False):
        try:
            d = pd.Timestamp(a[0]); b = [float(a[1]), float(a[2]), float(a[3])]
        except Exception:
            continue
        if d.year >= 1987 and all(0 <= v <= 1 for v in b):
            rows.append([d.strftime("%Y-%m-%d")] + [round(v, 6) for v in b])
    if len(rows) < 1000:
        raise RuntimeError("only %d rows" % len(rows))
    print("aaii", len(rows), rows[-1], flush=True)
    return rows


def ssga():
    r = web("https://www.ssga.com/library-content/products/fund-data/etfs/us/navhist-us-en-spy.xlsx"); r.raise_for_status()
    x = pd.read_excel(io.BytesIO(r.content), header=None)
    h = next(i for i in range(min(12, len(x))) if str(x.iloc[i, 0]).strip().lower() == "date")
    cols = [str(c).strip().lower() for c in x.iloc[h]]
    iN, iS = cols.index("nav"), next(i for i, c in enumerate(cols) if "shares" in c)
    rows = []
    for a in x.iloc[h + 1:].itertuples(index=False):
        try:
            rows.append([pd.Timestamp(a[0]).strftime("%Y-%m-%d"), round(float(a[iN]), 4), int(float(a[iS]))])
        except Exception:
            continue
    rows.sort()
    if len(rows) < 500:
        raise RuntimeError("only %d rows" % len(rows))
    print("ssga", len(rows), rows[0], rows[-1], flush=True)
    return rows


def main():
    old = {}
    try:
        old = json.load(gzip.open(HIST, "rt"))
    except Exception:
        try:
            old = json.load(open(RECENT))
        except Exception:
            old = {}
    out = {"_doc": "Inputs of the S&P 500 stress reading (relay/fetch_market_stress.py). Public data, display only.",
           "generated_utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%MZ"), "status": {}}
    for k, f in (("yahoo", yahoo), ("cftc", cftc), ("aaii", aaii), ("ssga", ssga)):
        try:
            out[k] = f(); out["status"][k] = "ok"
        except Exception as e:
            out["status"][k] = "%s: %s" % (type(e).__name__, str(e)[:200]); out[k] = old.get(k)
            print(k, "FAILED", out["status"][k], flush=True)
    pc = dict(old.get("cboe") or {})
    try:
        days = [d for d in (out["yahoo"] or {}).get("^VIX", {}).get("d", [])[-PC_DAYS:] if d not in pc]
        if days:
            pc.update(cboe(days))
        out["status"]["cboe"] = "ok"
    except Exception as e:
        out["status"]["cboe"] = "%s: %s" % (type(e).__name__, str(e)[:200])
    out["cboe"] = pc
    if not out.get("yahoo"):
        print("no yahoo data: nothing written"); return 1
    full = os.environ.get("FULL") == "1" or dt.datetime.now(dt.timezone.utc).weekday() == 5 or not os.path.exists(HIST)
    if full:
        with open(HIST, "wb") as f:
            f.write(gzip.compress(json.dumps(out, separators=(",", ":")).encode(), 9, mtime=0))
    rec = dict(out)
    rec["yahoo"] = {s: {"d": v["d"][-KEEP:], "c": v["c"][-KEEP:]} for s, v in out["yahoo"].items()}
    for k in ("cftc", "aaii"):
        rec[k] = (out[k] or [])[-WEEKS:]
    rec["ssga"] = (out["ssga"] or [])[-KEEP:]
    json.dump(rec, open(RECENT, "w"), separators=(",", ":"))
    print("written", "with history" if full else "recent only", json.dumps(out["status"]), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
