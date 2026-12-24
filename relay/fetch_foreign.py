#!/usr/bin/env python3
"""fetch_foreign.py (2026-12-23): Brazil's (and since the evening China's and South Korea's) own market inputs for the Charts page's Foreign Market hub. Gavin, 2026-12-23 15:10 PT: "specific inputs
to the Brazilian market, just like how we have in the crisis detector for the American markets ... start [with Brazil]".

Public sources, no keys: Banco Central do Brasil (SGS), Tesouro Nacional (Tesouro Direto prices and yields), the Federal Reserve's H.10 rates, Cboe, Yahoo.
Writes relay/foreign_brazil.json.gz: {"generated_utc", "status": {name: "ok" or the error}, "series": {name: {"d": [...], "v": [...]}}}
A source that fails keeps the series from the last good run and says so in status; nothing is filled in or guessed. Display only."""
import csv, datetime as dt, gzip, io, json, math, os, time
import requests

HERE = os.path.dirname(os.path.abspath(__file__)); OUT = os.path.join(HERE, "foreign_brazil.json.gz")
H = {"User-Agent": "Mozilla/5.0 (research data relay)", "Accept": "*/*"}
TODAY = dt.date.today()


def get(url, tries=2, timeout=45):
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
        r = requests.get("https://api.bcb.gov.br/dados/serie/bcdata.sgs.%d/dados?formato=json&dataInicial=01/01/%d&dataFinal=%s" % (code, y, end), headers=H, timeout=45)
        if r.status_code != 404:
            r.raise_for_status()
            for x in r.json():
                d, mo, yy = x["data"].split("/"); m["%s-%s-%s" % (yy, mo, d)] = float(x["valor"])
        y = y2 + 1; time.sleep(1)
    if not m: raise RuntimeError("no rows")
    return ser(m)


def tesouro():
    """The yield on Brazil's fixed rate Treasury bonds nearest 8 years to maturity (the morning buying rate), one a day"""
    p = get("https://www.tesourotransparente.gov.br/ckan/api/3/action/package_show?id=taxas-dos-titulos-ofertados-pelo-tesouro-direto").json()
    u = [r["url"] for r in p["result"]["resources"] if "csv" in (r.get("format", "") + r["url"]).lower()][0]
    b = get(u, timeout=120).content; t = b.decode("utf-8-sig", "replace") if b"\xc3" in b[:4000] else b.decode("latin-1")
    best = {}
    for r in csv.reader(io.StringIO(t), delimiter=";"):
        if len(r) < 4 or "refixado" not in r[0]: continue
        try:
            v = dt.datetime.strptime(r[1], "%d/%m/%Y"); d = dt.datetime.strptime(r[2], "%d/%m/%Y"); y = float(r[3].replace(".", "").replace(",", "."))
        except ValueError: continue
        yrs = (v - d).days / 365.25; k = d.strftime("%Y-%m-%d")
        if y <= 0 or yrs < 2: continue
        if k not in best or abs(yrs - 8) < abs(best[k][0] - 8): best[k] = (yrs, y)
    if not best: raise RuntimeError("no rows")
    return ser({k: x[1] for k, x in best.items()}), ser({k: x[0] for k, x in best.items()})


def cboe(s):
    m = {}
    for r in csv.reader(io.StringIO(get("https://cdn.cboe.com/api/global/us_indices/daily_prices/%s_History.csv" % s).text)):
        try: m[dt.datetime.strptime(r[0], "%m/%d/%Y").strftime("%Y-%m-%d")] = float(r[-1])
        except (ValueError, IndexError): continue
    if not m: raise RuntimeError("no rows")
    return ser(m)


def h10(country):
    """The Federal Reserve's daily H.10 rate (local currency per dollar), from the public mirror github.com/datasets/exchange-rates"""
    m = {}
    for r in csv.reader(io.StringIO(get("https://raw.githubusercontent.com/datasets/exchange-rates/main/data/daily.csv").text)):
        try:
            if r[1] == country: m[dt.date.fromisoformat(r[0]).isoformat()] = float(r[2])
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
    S, st = {}, {}; T0 = time.time()
    def run(name, fn):
        try:
            if time.time() - T0 > 840: raise RuntimeError("skipped, the run is over 14 minutes")
            S[name] = fn(); st[name] = "ok"
        except Exception as e:  # noqa
            st[name] = "%s: %s" % (type(e).__name__, str(e)[:140])
            if name in old: S[name] = old[name]
        print(name, st[name], len(S.get(name, {}).get("d", [])), (S.get(name, {}).get("d") or ["-"])[-1], flush=True)
    run("usdbrl", lambda: sgs(1, 1999)); run("selic", lambda: sgs(432, 1999)); run("reserves", lambda: sgs(13621, 1999))
    run("vxewz", lambda: cboe("VXEWZ"))
    for n, s in (("ibov", "^BVSP"), ("brl_yahoo", "BRL=X"), ("brent", "BZ=F"), ("soy", "ZS=F"), ("iron_vale", "VALE"), ("petrobras", "PBR"), ("itau", "ITUB"), ("bradesco", "BBD"), ("us10", "^TNX")):
        run(n, lambda s=s: yahoo(s))
    # China (cn_) and South Korea (kr_), added 2026-12-23. Same output file, so the workflow needs no change.
    run("cn_vxfxi", lambda: cboe("VXFXI")); run("cn_usd", lambda: h10("China")); run("kr_usd", lambda: h10("South Korea"))
    for n, s in (("cn_usd_yahoo", "CNY=X"), ("kr_usd_yahoo", "KRW=X"), ("copper", "HG=F"), ("cn_coland", "0688.HK"), ("cn_crland", "1109.HK"), ("cn_vanke", "2202.HK"),
                 ("cn_icbc", "1398.HK"), ("cn_ccb", "0939.HK"), ("cn_boc", "3988.HK"), ("cn_tencent", "0700.HK"), ("cn_alibaba", "BABA"),
                 ("kr_samsung", "005930.KS"), ("kr_hynix", "000660.KS"), ("kr_kb", "KB"), ("kr_shinhan", "SHG"), ("kr_hyundai", "005380.KS"), ("kr_posco", "PKX")):
        run(n, lambda s=s: yahoo(s))
    t = {}
    def ty(): t["x"] = tesouro(); return t["x"][0]
    run("yield_long", ty); run("yield_long_years", lambda: t["x"][1])
    with gzip.open(OUT, "wt") as f:
        json.dump({"_doc": "Brazil, China (cn_) and South Korea (kr_) inputs for the vault's Foreign Market hub (relay/fetch_foreign.py). Display only.", "generated_utc": dt.datetime.utcnow().strftime("%Y-%m-%dT%H:%MZ"), "status": st, "series": S}, f, separators=(",", ":"))
    if not any(v == "ok" for v in st.values()): raise SystemExit("every source failed")


if __name__ == "__main__":
    main()
