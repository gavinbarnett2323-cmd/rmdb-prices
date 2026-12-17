#!/usr/bin/env python3
"""Ticker funding relay (2026-12-16): who is paying whom to hold a position in each ticker on the Charts page.

  perps    the funding rate of perpetual futures on single stocks and funds: Hyperliquid (its builder markets), Binance, Bitget and Gate.
           A market counts only when its price matches the stock's own close, because many crypto coins share a stock's ticker.
  borrow   what Interactive Brokers charges a year to borrow the shares, its public short stock file. One reading a day: there is no free
           history, so this file is the record.
  short    FINRA's short interest, twice a month since December 2017: shares short and average daily volume.
  lev      dollars traded each day in the funds that hold a ticker with 1x to 3x leverage, long and short (TSLL, NVDL, TQQQ and about 400 more),
           each times its leverage, in thousands: [day, long, short]. Funds are found by name in Nasdaq's own symbol list; bars from Yahoo.
  svol     FINRA's daily short sale volume off the exchanges since August 2018: shorted shares per 1,000 traded, {"d": days, "s": {ticker: [...]}}.

Funding is kept per UTC day and venue as percent a year: [day, above neutral, as charged]. Neutral is the rate a venue charges when nobody is
leaning (Hyperliquid builds in about 5.5% a year, the others 0 on stocks): the most common rate of that market that month.

size = dollars of open bets right now on Hyperliquid and Bitget (the recent file only).

Writes relay/ticker_funding_recent.json every run (60 days of funding and borrow fees, the last 6 short interest reports) and
relay/ticker_funding_history.json.gz on a push, a run by hand, Saturdays, or when a new market was filled in. A source that fails is named in
"status" and keeps the last file's rows. Public data, no keys, display only."""
import calendar
import collections
import csv
import datetime as dt
import ftplib
import gzip
import io
import json
import os
import time
import traceback
import zipfile

import requests

HERE = os.path.dirname(os.path.abspath(__file__))
RECENT, HIST, TAIL = (os.path.join(HERE, f) for f in ("ticker_funding_recent.json", "ticker_funding_history.json.gz", "chart_tail.json"))
UA = {"User-Agent": "rmdb-prices ticker funding relay (github.com/gavinbarnett2323-cmd/rmdb-prices)"}
KEEP, KEEP_SI, FULL = 60, 6, os.environ.get("FULL") == "1"
T0, BUDGET_HL = time.time(), 80 * 60
NOW = dt.datetime.now(dt.timezone.utc); TODAY = NOW.strftime("%Y%m%d")
S = requests.Session(); S.headers.update(UA)
day = lambda ms: dt.datetime.fromtimestamp(ms / 1000, dt.timezone.utc).strftime("%Y%m%d")


def get(u, tries=4, **k):
    err = None
    for a in range(tries):
        try:
            r = S.get(u, timeout=60, **k)
            if r.status_code == 200:
                return r
            err = RuntimeError("%d %s" % (r.status_code, u.split("?")[0]))
            if r.status_code in (403, 404, 451):
                break
        except requests.RequestException as e:
            err = e
        time.sleep(2 + 4 * a)
    raise err


def closes():
    """{ticker: last close} for everything the Charts page carries"""
    t = json.load(open(TAIL, encoding="utf-8"))["tickers"]; out = {}
    for k, v in t.items():
        c = [x for x in (v.get("c") or []) if x]
        if c and "." not in k:
            out[k] = float(c[-1])
    return out


PX = closes()
SIZE = {}                                                                             # {ticker: {venue: dollars of open bets right now}}: a rate on a tiny market means little
ALIAS = {"BRK.B": "BRKB", "BRK-B": "BRKB", "BRKB": "BRKB"}
PROXY = {"SP500": ("SPY", 9.5, 10.6), "XYZ100": ("QQQ", 38.0, 45.0), "GOLD": ("GLD", 10.3, 12.0), "SILVER": ("SLV", 1.02, 1.25)}   # the fund's own index or metal, by price ratio


def match(name, px, tol=0.15):
    """the Charts ticker a market tracks, or None: same name and the same price"""
    t = ALIAS.get(name, name)
    if t == "BTC":
        return "BTC" if px and px > 5000 else None
    if t in PX and px and abs(px / PX[t] - 1) <= tol:
        return t
    f, lo, hi = PROXY.get(name, (None, 0, 0))
    return f if f in PX and px and lo <= px / PX[f] <= hi else None


def daily(prints, prior=None, per=24):
    """[(ms, rate)] -> [[day, above neutral %/yr, as charged %/yr]] for complete UTC days. A day's prints add up to that day's cost, times 365.
    prior = the last stored row, whose neutral rate stands in when a short pull has no clear one; per = its prints a day"""
    prints = sorted(set(prints)); by = collections.OrderedDict(); months = collections.defaultdict(collections.Counter)
    for ms, r in prints:
        by.setdefault(day(ms), []).append(r); months[day(ms)[:6]][round(r, 9)] += 1
    base, last = {}, (prior[2] - prior[1]) / 36500 / per if prior else 0.0
    for m in sorted(months):
        v, n = months[m].most_common(1)[0]
        if n >= 0.15 * sum(months[m].values()) and v >= 0:
            last = v
        base[m] = last
    return [[d, round(36500 * sum(x - base[d[:6]] for x in v), 2), round(36500 * sum(v), 2)] for d, v in by.items() if d < TODAY]


# ---------------------------------------------------------------------------------------------------------------------------- the venues
def hyperliquid(old):
    def info(b):
        for a in range(6):
            r = S.post("https://api.hyperliquid.xyz/info", json=b, timeout=60)
            if r.status_code == 200:
                return r.json()
            time.sleep(8 + 8 * a)
        raise RuntimeError("hyperliquid %d" % r.status_code)
    pick = {}
    for d in [x["name"] for x in info({"type": "perpDexs"}) if x]:
        m = info({"type": "metaAndAssetCtxs", "dex": d}); time.sleep(0.5)
        for u, c in zip(m[0]["universe"], m[1]):
            if u.get("isDelisted") or not c.get("markPx"):
                continue
            t = match(u["name"].split(":")[-1], float(c["markPx"])); oi = float(c.get("openInterest") or 0) * float(c["markPx"])
            if t and (t not in pick or oi > pick[t][1]):
                pick[t] = (u["name"], oi); SIZE.setdefault(t, {})["hl"] = int(oi)
    out, late = {}, []
    for t, (coin, _) in sorted(pick.items(), key=lambda z: -z[1][1]):
        have = old.get(t, {}).get("hl") or []
        # go back 3 days so a day cut short last time is whole again; the month so far is needed for the neutral rate
        start = int(dt.datetime(2025, 10, 13, tzinfo=dt.timezone.utc).timestamp() * 1000)
        if have:
            a = dt.datetime.strptime(have[-1][0], "%Y%m%d").replace(tzinfo=dt.timezone.utc) - dt.timedelta(days=3); start = int(a.timestamp() * 1000)
        if time.time() - T0 > BUDGET_HL:
            late.append(t); continue
        pr = []
        while True:
            rows = info({"type": "fundingHistory", "coin": coin, "startTime": start}); pr += [(x["time"] // 3600000 * 3600000, float(x["fundingRate"])) for x in rows]
            time.sleep(2.4 if len(rows) > 200 else 1.2)
            if len(rows) < 500:
                break
            start = rows[-1]["time"] + 1
        out[t] = daily(pr, have[-1] if have else None)
    return out, "ok, %d markets%s" % (len(out), (", next run: " + " ".join(late)) if late else "")


def bitget(old):
    B = "https://api.bitget.com/api/v2/mix/market/"; K = {x["symbol"]: x for x in get(B + "tickers?productType=usdt-futures").json()["data"]}; px = {k: float(x.get("markPrice") or 0) for k, x in K.items()}; out = {}
    for c in get(B + "contracts?productType=usdt-futures").json()["data"]:
        t = match(c["baseCoin"], px.get(c["symbol"])) if c.get("isRwa") == "YES" else None
        if not t:
            continue
        SIZE.setdefault(t, {})["bg"] = int(float(K[c["symbol"]].get("holdingAmount") or 0) * px[c["symbol"]])
        have = old.get(t, {}).get("bg") or []; stop = have[-1][0] if have else "20250101"; pr = []
        for p in range(1, 40):
            rows = get(B + "history-fund-rate?symbol=%s&productType=usdt-futures&pageSize=100&pageNo=%d" % (c["symbol"], p)).json().get("data") or []; time.sleep(0.12)
            pr += [(int(x["fundingTime"]), float(x["fundingRate"])) for x in rows]
            if len(rows) < 100 or day(int(rows[-1]["fundingTime"])) < stop:
                break
        if pr:
            out[t] = daily(pr)
    return out, "ok, %d markets" % len(out)


def gate(old):
    G = "https://api.gateio.ws/api/v4/futures/usdt/"; out = {}
    for c in get(G + "contracts").json():
        t = match(c["name"].replace("_USDT", ""), float(c.get("mark_price") or 0)) if c.get("contract_type") == "stocks" else None
        if not t:
            continue
        rows = get(G + "funding_rate?contract=%s&limit=1000" % c["name"]).json(); time.sleep(0.12)
        if rows:
            out[t] = daily([(int(x["t"]) * 1000, float(x["r"])) for x in rows])
    return out, "ok, %d markets" % len(out)


def binance(old):
    """Binance's public data bucket: a file a month per market, so the newest month is missing until it ends"""
    for t in ("LTC", "COMP"):                                                          # two coins the first run took for stocks
        old.get(t, {}).pop("bn", None)
    L, D = "https://s3-ap-northeast-1.amazonaws.com/data.binance.vision", "https://data.binance.vision/"; names, mark = [], ""
    import re
    while True:
        t = get(L + "?delimiter=/&prefix=data/futures/um/monthly/fundingRate/" + ("&marker=" + requests.utils.quote(mark) if mark else "")).text
        names += [x.split("/")[-2] for x in re.findall(r"<CommonPrefixes><Prefix>([^<]+)</Prefix>", t)]; m = re.search(r"<NextMarker>([^<]+)", t)
        if not m:
            break
        mark = m.group(1)
    out, zf = {}, lambda r: list(csv.reader(io.TextIOWrapper(zipfile.ZipFile(io.BytesIO(r.content)).open(zipfile.ZipFile(io.BytesIO(r.content)).namelist()[0]), "utf-8")))
    for s in names:
        if not s.endswith("USDT") or (s[:-4] not in PX and s != "BTCUSDT"):
            continue
        px = None
        for k in (2, 3, 4):                                                          # the last daily bar the bucket has
            d = (NOW - dt.timedelta(days=k)).strftime("%Y-%m-%d")
            try:
                px = float(zf(get(D + "data/futures/um/daily/klines/%s/1d/%s-1d-%s.zip" % (s, s, d), tries=1))[-1][4]); break
            except Exception:
                continue
        t = match(s[:-4], px)
        if not t:
            continue
        keys = re.findall(r"<Key>([^<]+\.zip)</Key>", get(L + "?prefix=data/futures/um/monthly/fundingRate/%s/" % s).text); have = old.get(t, {}).get("bn") or []; pr = []
        for k in sorted(keys):
            if have and k[-11:-4].replace("-", "") <= have[-1][0][:6]:
                continue
            for r in zf(get(D + k)):
                if r and r[0].isdigit():
                    pr.append((int(r[0]) // 60000 * 60000, float(r[2])))
        if t != "BTC" and pr:                                                          # no stock had a perpetual before October 2025: older rows are a crypto coin with the same name
            if any(day(x[0]) == "20250930" for x in pr) and any(day(x[0]) == "20251001" for x in pr):
                continue                                                               # and that coin still trades (Litecoin as LTC), so this is not the stock
            pr = [x for x in pr if x[0] >= 1759276800000]
        if pr:
            out[t] = daily(pr)
        elif have:
            out[t] = []
    return out, "ok, %d markets" % len(out)


INDEX_FUNDS = {"SPY": "SSO:2 UPRO:3 SPXL:3 SPUU:2 SH:-1 SDS:-2 SPXU:-3 SPXS:-3", "QQQ": "QLD:2 TQQQ:3 PSQ:-1 QID:-2 SQQQ:-3", "IWM": "UWM:2 TNA:3 URTY:3 RWM:-1 TWM:-2 TZA:-3 SRTY:-3", "DIA": "DDM:2 UDOW:3 DOG:-1 DXD:-2 SDOW:-3",
               "SMH": "SOXL:3 USD:2 SOXS:-3 SSG:-2", "SOXX": "SOXL:3 USD:2 SOXS:-3 SSG:-2", "XLK": "TECL:3 ROM:2 TECS:-3 REW:-2", "XLF": "FAS:3 UYG:2 FAZ:-3 SKF:-2", "XLE": "ERX:2 DIG:2 ERY:-2 DUG:-2", "XBI": "LABU:3 LABD:-3", "XOP": "GUSH:2 DRIP:-2",
               "KRE": "DPST:3", "XLV": "CURE:3 RXL:2", "ITB": "NAIL:3", "GDX": "NUGT:2 DUST:-2", "GDXJ": "JNUG:2 JDST:-2", "GLD": "UGL:2 GLL:-2", "SLV": "AGQ:2 ZSL:-2", "TLT": "TMF:3 UBT:2 TMV:-3 TBT:-2", "EEM": "EDC:3 EDZ:-3 EUM:-1", "FXI": "YINN:3 YANG:-3",
               "USO": "UCO:2 SCO:-2", "UNG": "BOIL:2 KOLD:-2", "IBIT": "BITX:2 BITU:2 SBIT:-2 BITI:-1", "BTC": "BITX:2 BITU:2 SBIT:-2 BITI:-1", "ETHA": "ETHU:2 ETHT:2 ETHD:-2"}


def lev_funds():
    """{fund: (ticker it follows, leverage, minus when short)}, read from the funds' own names"""
    import re
    txt = get("https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqtraded.txt").text; out = {}
    U = r"((?-i:[A-Z]{1,5}(?:\.[AB])?))"; X = r"(\d(?:\.\d+)?)\s*X"
    pats = [(re.compile(X + r"\s+(Long|Short|Inverse)\s+" + U + r"\b", re.I), lambda m: (m[3], float(m[1]), m[2])), (re.compile(r"Daily\s+" + U + r"\s+(Bull|Bear)\s+" + X, re.I), lambda m: (m[1], float(m[3]), m[2])),
            (re.compile(r"^Corgi\s+" + U + r"\s+" + X + r"\s+Daily", re.I), lambda m: (m[1], float(m[2]), "Long")), (re.compile(r"^ProShares\s+(UltraShort|Ultra)\s+" + U + r"$", re.I), lambda m: (m[2], 2.0, "Short" if m[1].lower() == "ultrashort" else "Long"))]
    for x in txt.splitlines():
        p = x.split("|")
        if len(p) < 9 or p[5] != "Y" or p[7] != "N" or "Income" in p[2]:
            continue
        for rx, f in pats:
            m = rx.search(p[2].strip())
            if m:
                t, k, side = f(m); t = ALIAS.get(t, t)
                if t in PX and t != p[1] and t not in ("US", "ALL", "DJ", "AI"):
                    out[p[1]] = (t, -k if side.lower() in ("short", "bear", "inverse") else k)
                break
    for t, v in INDEX_FUNDS.items():
        for z in v.split():
            a, k = z.split(":"); out.setdefault(a, (t, float(k)))
    return out


def lev(full):
    """{ticker: [[day, long $k, short $k]]}"""
    import yfinance as yf
    F = lev_funds(); extra = {}
    for t, v in INDEX_FUNDS.items():                                                   # a fund can stand for two tickers (SOXL for SMH and SOXX)
        for z in v.split():
            extra.setdefault(z.split(":")[0], set()).add(t)
    names, D, got = sorted(F), {}, 0
    for i in range(0, len(names), 80):
        ch = names[i:i + 80]; df = yf.download(ch, start="2019-01-01" if full else (NOW - dt.timedelta(days=12)).strftime("%Y-%m-%d"), auto_adjust=False, progress=False, threads=True, group_by="ticker")
        for f in ch:
            try:
                q = df[f][["Close", "Volume"]].dropna()
            except KeyError:
                continue
            if not len(q):
                continue
            got += 1; k = F[f][1]
            for x, c, v in zip(q.index, q["Close"], q["Volume"]):
                for t in (extra.get(f) or {F[f][0]}):
                    r = D.setdefault(t, {}).setdefault(x.strftime("%Y%m%d"), [0.0, 0.0]); r[0 if k > 0 else 1] += abs(k) * float(c) * float(v) / 1000
        time.sleep(2)
    if got < 200:
        raise RuntimeError("only %d of %d funds answered" % (got, len(names)))
    return {t: [[d, int(round(a)), int(round(b))] for d, (a, b) in sorted(v.items()) if a + b > 0] for t, v in D.items()}, "ok, %d funds on %d tickers" % (got, len(D))


def borrow():
    """{ticker: [fee %/yr, shares available]} from the broker's public file"""
    txt, err = None, None
    for h in ("ftp2.interactivebrokers.com", "ftp3.interactivebrokers.com"):
        try:
            b = io.BytesIO(); f = ftplib.FTP(h, timeout=60); f.login("shortstock", ""); f.retrbinary("RETR usa.txt", b.write); f.quit(); txt = b.getvalue().decode("latin-1"); break
        except Exception as e:
            err = e
    if not txt:
        raise RuntimeError("short stock file: %s" % err)
    L = txt.splitlines(); hd = next(x for x in L if x.startswith("#SYM")).lstrip("#").split("|"); i = {k: n for n, k in enumerate(hd)}; stamp = L[0].split("|")[1].replace(".", ""); out = {}
    for x in L:
        p = x.split("|")
        if x.startswith("#") or len(p) < len(hd) - 1 or p[i["CUR"]] != "USD":
            continue
        t = ALIAS.get(p[0].replace(" ", "."), p[0])
        if t in PX:
            try:
                out[t] = [round(float(p[i["FEERATE"]]), 3), int(p[i["AVAILABLE"]].lstrip(">") or 0)]
            except ValueError:
                continue
    if len(out) < 800:
        raise RuntimeError("short stock file: only %d of our tickers" % len(out))
    return stamp, out


def short_interest(full):
    """{settlement date: {ticker: [shares short, average daily volume]}}"""
    out, y, m, n = {}, NOW.year, NOW.month, 0
    while (y, m) >= ((2017, 12) if full else (NOW.year - (NOW.month <= 3), (NOW.month - 4) % 12 + 1)):
        for base in (calendar.monthrange(y, m)[1], 15):
            for back in range(5):
                d = dt.date(y, m, base) - dt.timedelta(days=back)
                if d.weekday() > 4 or d >= NOW.date():
                    continue
                r = S.get("https://cdn.finra.org/equity/otcmarket/biweekly/shrt%s.csv" % d.strftime("%Y%m%d"), timeout=120); time.sleep(0.2)
                if r.status_code != 200 or "|" not in r.text[:400]:
                    continue
                L = r.text.lstrip("\ufeff").splitlines(); h = [x.strip('" ').lower() for x in L[0].split("|")]; a, b, c = h.index("symbolcode"), h.index("currentshortpositionquantity"), h.index("averagedailyvolumequantity"); q = {}
                for x in L[1:]:
                    p = [z.strip('" ') for z in x.split("|")]
                    if len(p) > max(a, b, c):
                        t = ALIAS.get(p[a], p[a])
                        if t in PX:
                            try:
                                q[t] = [int(float(p[b] or 0)), int(float(p[c] or 0))]
                            except ValueError:
                                pass
                out[d.strftime("%Y%m%d")] = q; n += 1; break
        m -= 1
        if not m:
            y, m = y - 1, 12
    if not out:
        raise RuntimeError("no short interest file answered")
    return out


def short_volume(have, full):
    """{day: {ticker: shorted shares per 1,000}} for the weekdays not in `have`"""
    from concurrent.futures import ThreadPoolExecutor
    d, days = dt.date(2018, 8, 1) if full else NOW.date() - dt.timedelta(days=12), []
    while d <= NOW.date():
        if d.weekday() < 5 and d.strftime("%Y%m%d") not in have:
            days.append(d.strftime("%Y%m%d"))
        d += dt.timedelta(days=1)

    def one(k):
        for a in range(4):
            try:
                r = requests.get("https://cdn.finra.org/equity/regsho/daily/CNMSshvol%s.txt" % k, headers=UA, timeout=60)
            except requests.RequestException:
                time.sleep(3 + 5 * a); continue
            if r.status_code in (403, 404):
                return k, None                                                         # a holiday, or not posted yet
            if r.status_code == 200 and "|" in r.text[:200]:
                break
            time.sleep(3 + 5 * a)
        else:
            return k, "failed"
        L = r.text.splitlines(); h = [x.strip().lower() for x in L[0].split("|")]; a, b, c = h.index("symbol"), h.index("shortvolume"), h.index("totalvolume"); q = {}
        for x in L[1:]:
            p = x.split("|")
            if len(p) > max(a, b, c):
                t = ALIAS.get(p[a].replace("/", "."), p[a])
                try:
                    if t in PX and float(p[c]) > 0:
                        q[t] = int(round(1000 * float(p[b]) / float(p[c])))
                except ValueError:
                    pass
        return k, q
    with ThreadPoolExecutor(4) as ex:
        got = list(ex.map(one, days))
    bad = [k for k, q in got if q == "failed"]; out = {k: q for k, q in got if isinstance(q, dict)}
    if not out and (bad or not have):
        raise RuntimeError("no file answered (%d days asked)" % len(days))
    return out, "ok, %d new days%s" % (len(out), ", %d failed" % len(bad) if bad else "")


def wide(day_rows, keep=None):
    d = sorted(day_rows)[-(keep or 10 ** 6):]; T = sorted({t for k in d for t in day_rows[k]})
    return {"d": d, "s": {t: [day_rows[k].get(t) for k in d] for t in T}}


def main():
    rd = lambda p, o: json.load(o(p)) if os.path.exists(p) else {}
    H, R = rd(HIST, lambda p: gzip.open(p, "rt")), rd(RECENT, lambda p: open(p, encoding="utf-8")); full = FULL or not H; st = {}
    perps = H.get("perps") or {}; fee = H.get("borrow") or {}; si = H.get("short") or {}; lv = H.get("lev") or {}; sv = {}
    for Q in (H, R):
        q = Q.get("svol") or {"d": [], "s": {}}
        for i, k in enumerate(q["d"]):
            sv.setdefault(k, {}).update({t: a[i] for t, a in q["s"].items() if a[i] is not None})

    def lay(dst, src):                                                                # newer rows win
        for t, v in src.items():
            for k, rows in v.items():
                m = {r[0]: r for r in dst.setdefault(t, {}).get(k) or []}; m.update({r[0]: r for r in rows}); dst[t][k] = [m[d] for d in sorted(m)]
    lay(perps, R.get("perps") or {}); fee.update(R.get("borrow") or {}); si.update(R.get("short") or {}); known = {t: set(v) for t, v in perps.items()}; new = False
    for k, f in (("gt", gate), ("bg", bitget), ("bn", binance), ("hl", hyperliquid)):
        try:
            got, st[k] = f(perps); lay(perps, {t: {k: r} for t, r in got.items() if r}); new |= any(k not in known.get(t, ()) for t in got)
        except Exception as e:
            st[k] = "failed: %s" % str(e)[:160]; traceback.print_exc()
        print(k, st[k], "%.0fs" % (time.time() - T0), flush=True)
    try:
        d, b = borrow(); fee[d] = b; st["borrow"] = "ok, %d tickers" % len(b)
    except Exception as e:
        st["borrow"] = "failed: %s" % str(e)[:160]; traceback.print_exc()
    try:
        q = short_interest(full or len(si) < 100); si.update(q); st["short"] = "ok, %d reports, newest %s" % (len(q), max(q))
    except Exception as e:
        st["short"] = "failed: %s" % str(e)[:160]; traceback.print_exc()
    try:
        lay(lv_ := {t: {"x": v} for t, v in lv.items()}, {t: {"x": v} for t, v in (R.get("lev") or {}).items()}); q, st["lev"] = lev(full or not lv); lay(lv_, {t: {"x": v} for t, v in q.items()}); lv = {t: v["x"] for t, v in lv_.items()}
    except Exception as e:
        st["lev"] = "failed: %s" % str(e)[:160]; traceback.print_exc()
    try:
        q, st["svol"] = short_volume(sv, full or len(sv) < 1000); sv.update(q)
    except Exception as e:
        st["svol"] = "failed: %s" % str(e)[:160]; traceback.print_exc()
    print("svol", st["svol"], "| lev", st["lev"], "| borrow", st["borrow"], "| short", st["short"], "%.0fs" % (time.time() - T0), flush=True)
    if not any(v.startswith("ok") for v in st.values()):
        raise SystemExit("every source failed")
    doc = {"_doc": "Funding, borrow fee and short interest per ticker (relay/fetch_ticker_funding.py). perps: {ticker: {venue: [[day, above neutral %/yr, as charged %/yr]]}}. Public data, display only.", "generated_utc": NOW.strftime("%Y-%m-%dT%H:%MZ"), "status": st}
    cut = (NOW - dt.timedelta(days=KEEP)).strftime("%Y%m%d"); rec = {t: {k: r for k, rows in v.items() if (r := [x for x in rows if x[0] >= cut])} for t, v in perps.items()}
    json.dump({**doc, "perps": {t: v for t, v in rec.items() if v}, "borrow": {d: v for d, v in fee.items() if d >= cut}, "short": {d: si[d] for d in sorted(si)[-KEEP_SI:]}, "lev": {t: r for t, v in lv.items() if (r := [x for x in v if x[0] >= cut])}, "svol": wide(sv, 42), "size": SIZE}, open(RECENT, "w"), separators=(",", ":"))
    if full or new or NOW.weekday() == 5:
        with open(HIST, "wb") as f:
            f.write(gzip.compress(json.dumps({**doc, "perps": perps, "borrow": fee, "short": si, "lev": lv, "svol": wide(sv)}, separators=(",", ":")).encode(), 9, mtime=0))
    print("%d tickers with a perpetual, %d borrow days, %d short interest reports; recent %.2f MB%s" % (len(perps), len(fee), len(si), os.path.getsize(RECENT) / 1e6, ", history %.2f MB" % (os.path.getsize(HIST) / 1e6) if os.path.exists(HIST) else ""))


if __name__ == "__main__":
    main()
