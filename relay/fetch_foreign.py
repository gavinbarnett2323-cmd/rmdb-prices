#!/usr/bin/env python3
"""fetch_foreign.py (2026-12-23): Brazil's own market inputs for the Charts page's Foreign Market hub. Gavin, 2026-12-23 15:10 PT: "specific inputs
to the Brazilian market, just like how we have in the crisis detector for the American markets ... start [with Brazil]".

Public sources, no keys: Banco Central do Brasil (SGS), B3 (interest rate futures, through github.com/crdcj/pyield-data), Cboe, Yahoo.
Writes relay/foreign_brazil.json.gz: {"generated_utc", "status": {name: "ok" or the error}, "series": {name: {"d": [...], "v": [...]}}}
A source that fails keeps the series from the last good run and says so in status; nothing is filled in or guessed. Display only."""
import csv, datetime as dt, gzip, io, json, math, os, time
import requests

HERE = os.path.dirname(os.path.abspath(__file__)); OUT = os.path.join(HERE, "foreign_brazil.json.gz")
H = {"User-Agent": "Mozilla/5.0 (research data relay)", "Accept": "*/*"}
TODAY = dt.date.today()


def get(url, tries=3, timeout=120):
    e = None
    for k in range(tries):
        try:
            r = requests.get(url, headers=H, timeout=timeout); r.raise_for_status(); return r
        except Exception as x:  # noqa
            e = x; time.sleep(4 * (k + 1))
    raise e


def ser(m):
    ks = sorted(k for k in m if m[k] is not None and math.isfinite(m[k])); return {"d": ks, "v": [round(m[k], 6) for k in ks]}


def sgs(code, first):
    m = {}; y = first
    while y <= TODAY.year:   # the API takes at most 10 years of a daily series a call
        y2 = min(y + 8, TODAY.year); end = "31/12/%d" % y2 if y2 < TODAY.year else TODAY.strftime("%d/%m/%Y")
        r = requests.get("https://api.bcb.gov.br/dados/serie/bcdata.sgs.%d/dados?formato=json&dataInicial=01/01/%d&dataFinal=%s" % (code, y, end), headers=H, timeout=120)
        if r.status_code != 404:
            r.raise_for_status()
            for x in r.json():
                d, mo, yy = x["data"].split("/"); m["%s-%s-%s" % (yy, mo, d)] = float(x["valor"])
        y = y2 + 1; time.sleep(1)
    if not m: raise RuntimeError("no rows")
    return ser(m)


def di5():
    """Brazil's market interest rate 5 years out, percent a year: B3's DI futures (settlement rates of the January contracts, straight line between
    the two either side of 5 years). From 2018. The daily B3 table as kept by github.com/crdcj/pyield-data; the Treasury's own site does not answer GitHub."""
    import pandas as pd
    d = pd.read_parquet(io.BytesIO(get("https://github.com/crdcj/pyield-data/releases/latest/download/b3_futures.parquet", timeout=300).content), columns=["TradDt", "TckrSymb", "AdjstdQtTax"])
    d = d[d.TckrSymb.str.match(r"^DI1F\d\d$") & (d.AdjstdQtTax > 0)].copy(); d["d"] = pd.to_datetime(d.TradDt)
    d["y"] = (pd.to_datetime("20" + d.TckrSymb.str[4:] + "-01-01") - d.d).dt.days / 365.25; m = {}
    for t, g in d.groupby("d"):
        lo, hi = g[g.y <= 5].sort_values("y").tail(1), g[g.y > 5].sort_values("y").head(1)
        if len(lo) and len(hi):
            y0, y1, r0, r1 = float(lo.y.iloc[0]), float(hi.y.iloc[0]), float(lo.AdjstdQtTax.iloc[0]), float(hi.AdjstdQtTax.iloc[0])
            m[t.strftime("%Y-%m-%d")] = r0 + (r1 - r0) * (5 - y0) / (y1 - y0)
    if not m: raise RuntimeError("no rows")
    return ser(m)


def cboe(s):
    m = {}
    for r in csv.reader(io.StringIO(get("https://cdn.cboe.com/api/global/us_indices/daily_prices/%s_History.csv" % s).text)):
        try: m[dt.datetime.strptime(r[0], "%m/%d/%Y").strftime("%Y-%m-%d")] = float(r[-1])
        except (ValueError, IndexError): continue
    if not m: raise RuntimeError("no rows")
    return ser(m)


def yahoo(s):
    import yfinance as yf
    df = yf.Ticker(s).history(period="max", interval="1d", auto_adjust=False, actions=False)
    if df is None or not len(df): raise RuntimeError("no rows")
    c = df["Close"].dropna(); return ser({i.strftime("%Y-%m-%d"): float(x) for i, x in c.items()})


def main():
    old = {}
    if os.path.exists(OUT):
        try: old = json.load(gzip.open(OUT, "rt")).get("series", {})
        except Exception: old = {}  # noqa
    S, st = {}, {}
    def run(name, fn):
        try: S[name] = fn(); st[name] = "ok"
        except Exception as e:  # noqa
            st[name] = "%s: %s" % (type(e).__name__, str(e)[:140])
            if name in old: S[name] = old[name]
        print(name, st[name], len(S.get(name, {}).get("d", [])), (S.get(name, {}).get("d") or ["-"])[-1], flush=True)
    run("usdbrl", lambda: sgs(1, 1999)); run("selic", lambda: sgs(432, 1999)); run("reserves", lambda: sgs(13621, 1999))
    run("di5", di5)
    run("vxewz", lambda: cboe("VXEWZ"))
    for n, s in (("ibov", "^BVSP"), ("brl_yahoo", "BRL=X"), ("brent", "BZ=F"), ("soy", "ZS=F"), ("iron_vale", "VALE"), ("petrobras", "PBR"), ("itau", "ITUB"), ("bradesco", "BBD"), ("us10", "^TNX")):
        run(n, lambda s=s: yahoo(s))
    with gzip.open(OUT, "wt") as f:
        json.dump({"_doc": "Brazil inputs for the vault's Foreign Market hub (relay/fetch_foreign.py). Display only.", "generated_utc": dt.datetime.utcnow().strftime("%Y-%m-%dT%H:%MZ"), "status": st, "series": S}, f, separators=(",", ":"))
    if not any(v == "ok" for v in st.values()): raise SystemExit("every source failed")


if __name__ == "__main__":
    main()
