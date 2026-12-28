#!/usr/bin/env python3
"""fetch_foreign.py (2026-12-23, fifteen more countries 2026-12-27): eighteen countries' own market inputs for the Charts page's Foreign markets hub. Gavin, 2026-12-23 15:10 PT: "specific inputs
to the Brazilian market, just like how we have in the crisis detector for the American markets ... start [with Brazil]".

Public sources, no keys: Banco Central do Brasil (SGS), Tesouro Nacional (Tesouro Direto prices and yields), the Federal Reserve's H.10 rates, Cboe, the ECB
(daily government bond stress by country), the Bank of England, the Bank of Canada, Japan's Ministry of Finance, Yahoo.
Writes relay/foreign_inputs.json.gz (the workflow publishes it to branch foreign; the first run starts from the old relay/foreign_brazil.json.gz): {"generated_utc", "status": {name: "ok" or the error}, "series": {name: {"d": [...], "v": [...]}}}
A source that fails keeps the series from the last good run and says so in status; nothing is filled in or guessed. Display only."""
import csv, datetime as dt, gzip, io, json, math, os, time
import requests

HERE = os.path.dirname(os.path.abspath(__file__)); OUT = os.path.join(HERE, "foreign_inputs.json.gz"); OLD = os.path.join(HERE, "foreign_brazil.json.gz")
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


_FX = {}
def h10(country):
    """The Federal Reserve's daily H.10 rate (local currency per dollar), from the public mirror github.com/datasets/exchange-rates (one download for every country)"""
    m = {}
    if "t" not in _FX: _FX["t"] = get("https://raw.githubusercontent.com/datasets/exchange-rates/main/data/daily.csv", timeout=90).text
    for r in csv.reader(io.StringIO(_FX["t"])):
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


def clean(x):
    """drops a single bad print: a day more than 1.8 times away from both the 3 prints before and the 3 after, when those two agree (Standard Bank's 229.00 for 22,900 on 2025-04-25)"""
    d, v = x["d"], x["v"]; n = len(v); med = lambda a: sorted(a)[len(a) // 2]; bad = set()
    for i in range(3, n - 3):
        a, b = med(v[i - 3:i]), med(v[i + 1:i + 4])
        if min(a, b, v[i]) > 0 and abs(math.log(a / b)) < .4 and min(abs(math.log(v[i] / a)), abs(math.log(v[i] / b))) > .6: bad.add(i)
    if bad: print("   bad prints dropped:", [(d[i], v[i]) for i in sorted(bad)][:6], flush=True)
    return {"d": [q for i, q in enumerate(d) if i not in bad], "v": [q for i, q in enumerate(v) if i not in bad]}


def since(x, day="1998-01-01"):
    k = next((i for i, q in enumerate(x["d"]) if q >= day), len(x["d"])); return {"d": x["d"][k:], "v": x["v"][k:]}


def ecb(cc):
    """The ECB's daily composite indicator of stress in one country's government bond market (SovCISS), 0 to 1. Published weekly"""
    m = {}; t = get("https://data-api.ecb.europa.eu/service/data/CISS/D.%s.Z0Z.4F.EC.SOV_CIN.IDX?format=csvdata&detail=dataonly" % cc, timeout=90).text
    for r in csv.DictReader(io.StringIO(t)):
        try: m[dt.date.fromisoformat(r["TIME_PERIOD"]).isoformat()] = float(r["OBS_VALUE"])
        except (ValueError, KeyError, TypeError): continue
    if not m: raise RuntimeError("no rows")
    return ser(m)


def boe():
    """The Bank of England's 10 year nominal par yield on UK government bonds (IUDMNPY), daily, about a week behind"""
    m = {}; u = "https://www.bankofengland.co.uk/boeapps/database/_iadb-fromshowcolumns.asp?csv.x=yes&Datefrom=01/Jan/2000&Dateto=now&SeriesCodes=IUDMNPY&CSVF=TN&UsingCodes=Y&VPD=Y&VFD=N"
    for r in csv.reader(io.StringIO(get(u, timeout=60).text)):
        try: m[dt.datetime.strptime(r[0], "%d %b %Y").strftime("%Y-%m-%d")] = float(r[1])
        except (ValueError, IndexError): continue
    if not m: raise RuntimeError("no rows")
    return ser(m)


def boc():
    """The Bank of Canada's 10 year benchmark government bond yield, daily"""
    k = "BD.CDN.10YR.DQ.YLD"; m = {}
    for o in get("https://www.bankofcanada.ca/valet/observations/%s/json?start_date=2001-01-01" % k, timeout=60).json()["observations"]:
        try: m[o["d"]] = float(o[k]["v"])
        except (ValueError, KeyError, TypeError): continue
    if not m: raise RuntimeError("no rows")
    return ser(m)


def mof():
    """Japan's Ministry of Finance: the 10 year government bond yield, daily (the history file, then this month's)"""
    m = {}; b = "https://www.mof.go.jp/english/policy/jgbs/reference/interest_rate/"
    for u in (b + "historical/jgbcme_all.csv", b + "jgbcme.csv"):
        rows = list(csv.reader(io.StringIO(get(u, timeout=60).content.decode("utf-8", "replace")))); h = next(r for r in rows if r and r[0] == "Date"); j = h.index("10Y")
        for r in rows:
            try: y, mo, d = map(int, r[0].split("/")); m[dt.date(y, mo, d).isoformat()] = float(r[j])
            except (ValueError, IndexError): continue
    if not m: raise RuntimeError("no rows")
    return ser(m)


# 2026-12-27: the fifteen added countries' shares and indexes (name on the hub: Yahoo symbol)
MORE = dict(x.split("=", 1) for x in """toyota=TM sony=SONY honda=HMC mufg=MUFG smfg=SMFG mizuho=MFG india_vix=^INDIAVIX hdfc=HDB icici=IBN infosys=INFY wipro=WIT tsmc=TSM mediatek=2454.TW umc=UMC ase=ASX honhai=2317.TW
 fubon=2881.TW cathay=2882.TW shk=0016.HK ckasset=1113.HK henderson=0012.HK hsbc_hk=0005.HK bochk=2388.HK aia=1299.HK hkex=0388.HK cba=CBA.AX westpac=WBC.AX nab=NAB.AX anz=ANZ.AX bhp=BHP rio=RIO fortescue=FMG.AX
 hsbc=HSBC barclays=BCS lloyds=LYG natwest=NWG shell=SHEL bp=BP deutsche=DBK.DE commerz=CBK.DE vw=VOW3.DE bmw=BMW.DE mercedes=MBG.DE siemens=SIE.DE basf=BAS.DE ttf=TTF~F bnp=BNP.PA socgen=GLE.PA agricole=ACA.PA
 lvmh=MC.PA hermes=RMS.PA kering=KER.PA unicredit=UCG.MI intesa=ISP.MI eni=ENI.MI enel=ENEL.MI santander=SAN.MC bbva=BBVA.MC caixa=CABK.MC iberdrola=IBE.MC telefonica=TEF.MC nestle=NESN.SW novartis=NOVN.SW roche=RO.SW ubs=UBSG.SW
 royal=RY td=TD scotia=BNS bmo=BMO cnq=CNQ suncor=SU banorte=GFNORTEO.MX walmex=WALMEX.MX amx=AMX femsa=FMX cemex=CX rajhi=1120.SR snb=1180.SR aramco=2222.SR sabic=2010.SR
 standard=SBK.JO firstrand=FSR.JO absa=ABG.JO anglo=AGL.JO impala=IMP.JO sibanye=SBSW naspers=NPN.JO""".split())
MONEY = {"japan": ("Japan", "JPY=X"), "india": ("India", "INR=X"), "taiwan": ("Taiwan", "TWD=X"), "australia": ("Australia", "AUD=X"), "uk": ("United Kingdom", "GBP=X"), "euro": ("Euro", "EUR=X"), "swiss": ("Switzerland", "CHF=X"),
         "canada": ("Canada", "CAD=X"), "mexico": ("Mexico", "MXN=X"), "safrica": ("South Africa", "ZAR=X")}


def main():
    old = {}
    for p in (OUT, OLD):
        if old or not os.path.exists(p): continue
        try: old = json.load(gzip.open(p, "rt")).get("series", {})
        except Exception: old = {}  # noqa
    S, st = {}, {}; T0 = time.time()
    def run(name, fn):
        try:
            if time.time() - T0 > 1500: raise RuntimeError("skipped, the run is over 25 minutes")
            x = fn()
            if name in old and len(x["d"]) < .8 * len(old[name]["d"]): raise RuntimeError("came back short, %d prints against %d before" % (len(x["d"]), len(old[name]["d"])))
            S[name] = x; st[name] = "ok"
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
    # fifteen more countries, added 2026-12-27
    for n, s in MORE.items(): run(n, lambda s=s.replace("~", "="): since(clean(yahoo(s)))); time.sleep(.25)
    for n, (c, s) in MONEY.items(): run("fx_" + n, lambda c=c: since(h10(c))); run("fx_%s_y" % n, lambda s=s: since(clean(yahoo(s)), "2024-01-01"))
    for c in ("DE", "FR", "IT", "ES"): run("sov_" + c.lower(), lambda c=c: ecb(c))
    run("y_uk", boe); run("y_canada", boc); run("y_japan", lambda: since(mof()))
    t = {}
    def ty(): t["x"] = tesouro(); return t["x"][0]
    run("yield_long", ty); run("yield_long_years", lambda: t["x"][1])
    with gzip.open(OUT, "wt") as f:
        json.dump({"_doc": "Eighteen countries' inputs for the vault's Foreign markets hub (relay/fetch_foreign.py). Display only.", "generated_utc": dt.datetime.utcnow().strftime("%Y-%m-%dT%H:%MZ"), "status": st, "series": S}, f, separators=(",", ":"))
    if not any(v == "ok" for v in st.values()): raise SystemExit("every source failed")


if __name__ == "__main__":
    main()
