# -*- coding: utf-8 -*-
"""BTC stress relay (2026-12-10) for the Charts page's BTC stress section (Investing/Charts/btc_stress.py in the vault).

Gavin, 2026-12-10: "a few of these have N/A can we add this to github in a way where we can source any data missing".

Every input the BTC stress composite needs, for the last 150 complete UTC days, from the same free public sources the vault's
Chrome pull used (the vault's machines reach only GitHub, so this runner fetches for them):
  Coin Metrics community API  price, MVRV, hash rate, issuance, fees (BTC); USDT and USDC prices
  alternative.me              Fear and Greed
  DefiLlama                   total stablecoin supply
  Deribit                     DVOL; BTC-PERPETUAL funding (hourly, summed by UTC day, kept with 20 hours or more)
  Binance data dumps          open interest (daily metrics files, the day's last reading); USDT perpetual funding
                              (monthly files only, so finished months; a day is kept only when all its payments are in)
Same transforms as import_bundle() and the page's live code, so a day from here equals a day from a Chrome pull.

Writes relay/btc_stress_recent.json: {_doc, generated_utc, first, last, status, last_by_col, d, cols}. Read by the vault's
btc_stress.sync_relay() at every Charts build and by the page before it asks the sources directly.
Rails: today's UTC day is still forming, so it is dropped. A source that fails keeps the previous file's values for its
columns and status says so. No BTC price at all: nothing is written and it exits 1 so the Action goes red. Display only:
nothing on the decision path reads this file.
"""
import concurrent.futures as cf
import datetime as dt
import io
import json
import os
import sys
import time
import urllib.error
import urllib.request
import zipfile

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "btc_stress_recent.json")
DAYS = 150
UA = {"User-Agent": "Mozilla/5.0 (rmdb btc stress relay; github actions)", "Accept": "application/json,*/*"}
COLS = ["price", "mvrv", "hashrate", "iss_usd", "fee_btc", "usdt_px", "usdc_px", "fng", "stable_usd_m", "dvol",
        "fund_deribit", "fund_binance", "oi_btc"]
SOURCES = {"Coin Metrics": ["price", "mvrv", "hashrate", "iss_usd", "fee_btc", "usdt_px", "usdc_px"],
           "alternative.me": ["fng"], "DefiLlama": ["stable_usd_m"], "Deribit": ["dvol", "fund_deribit"],
           "Binance open interest": ["oi_btc"], "Binance funding": ["fund_binance"]}
BN = "https://data.binance.vision/data/futures/um/"

TODAY = dt.datetime.now(dt.timezone.utc).date()
END = TODAY - dt.timedelta(days=1)
START = END - dt.timedelta(days=DAYS - 1)
DATES = [(START + dt.timedelta(days=i)).isoformat() for i in range(DAYS)]
IN = set(DATES)


def day(ms):
    return dt.datetime.fromtimestamp(ms / 1000.0, dt.timezone.utc).date().isoformat()


def get(url, timeout=60, tries=4, raw=False):
    last = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
                b = r.read()
            return b if raw else json.loads(b.decode("utf-8"))
        except urllib.error.HTTPError as e:
            if e.code == 404:
                raise
            last = e
            time.sleep((10 if e.code == 429 else 3) * (k + 1))
        except Exception as e:
            last = e
            time.sleep(3 * (k + 1))
    raise last


def put(V, c, d, v):
    try:
        x = float(v)
    except (TypeError, ValueError):
        return
    if d in IN and x == x and abs(x) != float("inf"):
        V.setdefault(c, {})[d] = x


def unzip_text(b):
    z = zipfile.ZipFile(io.BytesIO(b))
    return z.read(z.namelist()[0]).decode("utf-8", "replace")


def coinmetrics(V):
    base = ("https://community-api.coinmetrics.io/v4/timeseries/asset-metrics?frequency=1d&page_size=1000&start_time="
            + START.isoformat() + "&end_time=" + END.isoformat())

    def pages(u):
        out = []
        for _ in range(20):
            j = get(u)
            out += j.get("data") or []
            u = j.get("next_page_url")
            if not u:
                break
            time.sleep(1)
        return out
    for r in pages(base + "&assets=btc&metrics=PriceUSD,CapMVRVCur,HashRate,IssTotUSD,FeeTotNtv"):
        d = r["time"][:10]
        for c, k in (("price", "PriceUSD"), ("mvrv", "CapMVRVCur"), ("hashrate", "HashRate"), ("iss_usd", "IssTotUSD"),
                     ("fee_btc", "FeeTotNtv")):
            put(V, c, d, r.get(k))
    time.sleep(1)
    for r in pages(base + "&assets=usdt,usdc&metrics=PriceUSD"):
        put(V, "usdt_px" if r.get("asset") == "usdt" else "usdc_px", r["time"][:10], r.get("PriceUSD"))
    if not V.get("price"):
        raise RuntimeError("no BTC price rows")


def fng(V):
    for r in get("https://api.alternative.me/fng/?limit=%d&format=json" % (DAYS + 10)).get("data") or []:
        put(V, "fng", day(int(r["timestamp"]) * 1000), r.get("value"))
    if not V.get("fng"):
        raise RuntimeError("no rows")


def llama(V):
    for r in get("https://stablecoins.llama.fi/stablecoincharts/all", timeout=120):
        d = day(int(r["date"]) * 1000)
        if d in IN:
            v = (r.get("totalCirculatingUSD") or {}).get("peggedUSD") or (r.get("totalCirculating") or {}).get("peggedUSD")
            if v is not None:
                put(V, "stable_usd_m", d, float(v) / 1e6)
    if not V.get("stable_usd_m"):
        raise RuntimeError("no rows")


def deribit(V):
    D = "https://www.deribit.com/api/v2/public/"
    s0 = int(dt.datetime(START.year, START.month, START.day, tzinfo=dt.timezone.utc).timestamp() * 1000)
    now = int(time.time() * 1000)
    v = get(D + "get_volatility_index_data?currency=BTC&resolution=1D&start_timestamp=%d&end_timestamp=%d" % (s0, now))
    for r in ((v.get("result") or {}).get("data") or []):
        put(V, "dvol", day(r[0]), r[4])
    hours = {}   # timestamp -> interest_1h; chunks overlap at their edges, so each hour is counted once
    s = s0
    while s < now:
        e = min(s + 30 * 86400000, now)
        for r in get(D + "get_funding_rate_history?instrument_name=BTC-PERPETUAL&start_timestamp=%d&end_timestamp=%d" % (s, e)).get("result") or []:
            if r.get("interest_1h") is not None:
                hours[int(r["timestamp"])] = float(r["interest_1h"])
        s = e
        time.sleep(0.3)
    tot, n = {}, {}
    for t, x in hours.items():
        d = day(t - 1)   # the hour ending at t
        tot[d] = tot.get(d, 0.0) + x
        n[d] = n.get(d, 0) + 1
    for d in tot:
        if n[d] >= 20:
            put(V, "fund_deribit", d, tot[d])
    if not V.get("dvol"):
        raise RuntimeError("no DVOL rows")


def binance_oi(V, prev):
    have = prev.get("oi_btc") or {}
    recent = (END - dt.timedelta(days=2)).isoformat()
    want = [d for d in DATES if d not in have or d >= recent]

    def one(d):
        try:
            t = unzip_text(get(BN + "daily/metrics/BTCUSDT/BTCUSDT-metrics-%s.zip" % d, raw=True, tries=3))
        except urllib.error.HTTPError as e:
            return d, None, (None if e.code == 404 else str(e))
        except Exception as e:
            return d, None, str(e)
        rows = sorted((l.split(",") for l in t.splitlines() if l[:2] == "20"), key=lambda c: c[0])
        return d, (round(float(rows[-1][2])) if rows else None), None
    errs = 0
    with cf.ThreadPoolExecutor(8) as ex:
        for d, v, err in ex.map(one, want):
            errs += err is not None
            if v is not None:
                put(V, "oi_btc", d, v)
    for d, v in have.items():
        if d not in (V.get("oi_btc") or {}):
            put(V, "oi_btc", d, v)
    if errs > len(want) // 2:
        raise RuntimeError("%d of %d open interest files failed" % (errs, len(want)))


def binance_funding(V):
    months = sorted({d[:7] for d in DATES})
    y, m = int(months[-1][:4]), int(months[-1][5:])
    months.append("%04d-%02d" % (y + (m == 12), 1 if m == 12 else m + 1))   # the next month's first payment closes the last day
    tot, n, need, got = {}, {}, {}, 0
    for mo in months:
        try:
            t = unzip_text(get(BN + "monthly/fundingRate/BTCUSDT/BTCUSDT-fundingRate-%s.zip" % mo, raw=True, tries=3))
        except urllib.error.HTTPError as e:
            if e.code == 404:
                continue
            raise
        got += 1
        for l in t.splitlines():
            c = l.split(",")
            if len(c) < 3 or not c[0][:1].isdigit():
                continue
            iv = int(float(c[1])) or 8
            d = day(round(int(c[0]) / 3600000.0) * 3600000 - 1)   # a payment covers the hours before it
            tot[d] = tot.get(d, 0.0) + float(c[2])
            n[d] = n.get(d, 0) + 1
            need[d] = 24 // iv
    for d in tot:
        if n[d] == need[d]:
            put(V, "fund_binance", d, tot[d])
    if not got:
        raise RuntimeError("no monthly funding files")


def main():
    prev, old = {}, None
    try:
        old = json.load(open(OUT, encoding="utf-8"))
        for c, vals in (old.get("cols") or {}).items():
            prev[c] = {d: v for d, v in zip(old["d"], vals) if v is not None}
    except Exception:
        old = None
    V, status = {}, {}
    jobs = [("Coin Metrics", coinmetrics), ("alternative.me", fng), ("DefiLlama", llama), ("Deribit", deribit),
            ("Binance open interest", lambda W: binance_oi(W, prev)), ("Binance funding", binance_funding)]
    for name, fn in jobs:
        W = {}
        try:
            fn(W)
            for c in SOURCES[name]:
                if W.get(c):
                    V[c] = W[c]
            status[name] = "ok"
        except Exception as e:
            status[name] = "failed (%s); kept the previous file's values" % str(e)[:160]
            for c in SOURCES[name]:
                for d, v in (prev.get(c) or {}).items():
                    put(V, c, d, v)
        print("%-22s %s" % (name, status[name]), flush=True)
    if not V.get("price"):
        print("no BTC price at all: nothing written")
        return 1
    obj = {"_doc": "BTC stress composite inputs, last %d complete UTC days (relay/fetch_btc_stress.py). Read by the vault's "
                   "Investing/Charts/btc_stress.py sync_relay() and the Charts page. Display only." % DAYS,
           "generated_utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%MZ"),
           "first": DATES[0], "last": DATES[-1], "status": status,
           "last_by_col": {c: max(V[c]) for c in COLS if V.get(c)},
           "d": DATES, "cols": {c: [(V.get(c) or {}).get(d) for d in DATES] for c in COLS}}
    if old and {k: v for k, v in old.items() if k != "generated_utc"} == {k: v for k, v in obj.items() if k != "generated_utc"}:
        print("unchanged since %s: nothing written" % old.get("generated_utc"))
        return 0
    with open(OUT + ".tmp", "w", encoding="utf-8") as f:
        json.dump(obj, f, separators=(",", ":"))
    os.replace(OUT + ".tmp", OUT)
    print("wrote %s: %s to %s, newest by input %s" % (os.path.basename(OUT), DATES[0], DATES[-1], json.dumps(obj["last_by_col"])))
    return 0


if __name__ == "__main__":
    sys.exit(main())
