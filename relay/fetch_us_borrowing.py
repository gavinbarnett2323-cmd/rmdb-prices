# -*- coding: utf-8 -*-
"""US borrowing relay (2026-12-16): what it costs, and who is doing it, when US stocks are held or shorted with borrowed money.

Gavin, 2026-12-16 17:14 PT: "instead of funding rates i want you to build a very similar tool using most borrowing on US stocks happens elsewhere, through margin
loans, options and private deals between banks and funds. Those rates mostly aren't public."

Three parts, each its own step of us_borrowing.yml:
  market   hedge fund borrowing from their brokers and equity hedge fund leverage (Office of Financial Research, from SEC Form PF, quarterly since 2013),
           and what the big dealers lend and borrow against stocks (New York Fed primary dealer statistics, weekly since 2013)
  swaps    the private deals. Every US mutual fund and ETF lists its swaps in SEC Form N-PORT: the stock, the bank, the amount and the rate over the base
           rate. SEC's quarterly data sets since 2019. Only rows on ONE stock or ETF are kept, for the tickers in relay/tickers.txt.
           side L: the fund pays the bank to hold the stock (rate = what it pays over the base). side S: the fund is short through the bank (rate = what it
           gives up under the base to borrow the shares, so +1.58 means shorting costs 1.58% a year)
  options  the borrowing cost inside option prices, per ticker per day since 2019 (options_carry.c does the arithmetic on the public options table
           post-no-preference/options on DoltHub, CC BY-SA 4.0: credit it and share alike). The slope of the forward price from one expiration to the next,
           percent a year, with dividends added back and the extra value of using an option early taken out of both sides (a put any time, a call the day
           before the stock pays). An expiration within a week after an ex dividend day is skipped, because a date off by one day would swamp it. Dividends
           still to come are a guess from last year's dates and the last payment, so the newest 100 days are worked out again on every run
Writes relay/us_borrowing.json.gz (market + swaps) and relay/us_borrowing_options.json.gz. Public data, no keys, display only.
CANONICAL COPY: Investing/engine/relay/ in the vault."""
import csv, datetime as dt, functools, gzip, io, json, math, os, re, struct, subprocess, sys, time, traceback, zlib

import requests

HERE = os.path.dirname(os.path.abspath(__file__)); OUT, OPT = os.path.join(HERE, "us_borrowing.json.gz"), os.path.join(HERE, "us_borrowing_options.json.gz")
SVER = 5   # the same for the bank deals
VER = 3   # raise it when the arithmetic changes: the next run works the whole history out again
S = requests.Session(); NOW = dt.datetime.now(dt.timezone.utc)
OFR = {"pb": "FPF-BORROW_PRIMEBROKER_SUM", "eqlev": "FPF-STRATEGY_EQUITY_LEVERAGERATIO_GAVWMEAN", "eqbor": "FPF-STRATEGY_EQUITY_BORROWING_SUM", "eqlong": "FPF-ASSETCLASS_EQUITIES_LGNE_SUM", "eqshort": "FPF-ASSETCLASS_EQUITIES_SGNE_SUM", "use": "SCOOS-NET_HF_LEVERAGEUSE"}
NYF = {"lent": "PDSOOS-ETOT", "borrowed": "PDSIOSB-ETOT", "revrepo": "PDSIRRA-ETOT", "repo": "PDSORA-ETOT"}
BANKS = [("goldman", "Goldman Sachs"), ("morgan stanley", "Morgan Stanley"), ("jpmorgan|jp morgan|j.p. morgan|jpm", "JPMorgan"), ("bank of america|merrill|bofa", "Bank of America"), ("citi", "Citi"), ("nomura", "Nomura"), ("barclays", "Barclays"), ("bnp", "BNP Paribas"),
         ("ubs", "UBS"), ("credit suisse", "Credit Suisse"), ("deutsche", "Deutsche Bank"), ("societe|socgen", "Societe Generale"), ("cantor|^cf secured", "Cantor"), ("clear street", "Clear Street"), ("natixis", "Natixis"), ("wells fargo", "Wells Fargo"), ("bmo|bank of montreal", "BMO"),
         ("cowen", "TD Cowen"), ("toronto|^td ", "TD"), ("royal bank|rbc", "RBC"), ("marex", "Marex"), ("jane street", "Jane Street"), ("national bank of canada", "National Bank of Canada"), ("scotia|nova scotia", "Scotiabank"), ("hsbc", "HSBC"), ("macquarie", "Macquarie"), ("jefferies", "Jefferies"), ("mizuho", "Mizuho"), ("canadian imperial|cibc", "CIBC")]


def ua():   # SEC wants a contact: the SEC_UA secret, else the one fetch_flow.py already uses (the same rule as research_filed.py)
    u = os.environ.get("SEC_UA", "").strip()
    if not u:
        try: u = re.search(r'^UA\s*=\s*(["\'])(.*?)\1', open(os.path.join(HERE, "fetch_flow.py"), encoding="utf-8").read(), re.M).group(2)
        except Exception: u = "rmdb-prices research relay"
    return {"User-Agent": u}


def get(u, tries=4, **k):
    for a in range(tries):
        try:
            r = S.get(u, timeout=120, **k)
            if r.status_code in (200, 206): return r
            if r.status_code == 404: break
        except requests.RequestException:
            pass
        time.sleep(4 + 6 * a)
    raise RuntimeError("no answer from " + u.split("?")[0])


def rd(p): return json.loads(gzip.open(p, "rt", encoding="utf-8").read()) if os.path.exists(p) else {}


def wr(p, o):
    with open(p + ".tmp", "wb") as f: f.write(gzip.compress(json.dumps(o, separators=(",", ":"), allow_nan=False).encode(), 9, mtime=0))
    os.replace(p + ".tmp", p); print("%s %.2f MB" % (os.path.basename(p), os.path.getsize(p) / 1e6), flush=True)


def tickers():
    """relay/tickers.txt and every name on the Charts page (the keys of chart_factors.json.gz)"""
    a = {x.strip().upper() for x in open(os.path.join(HERE, "tickers.txt"), encoding="utf-8") if x.strip() and not x.startswith("#")}; f = os.path.join(HERE, "chart_factors.json.gz"); return sorted(a | set((rd(f).get("f") or {}) if os.path.exists(f) else {}))


# ------------------------------------------------------------------------------------------------------------------------------------- market
def market():
    o = {}
    for k, m in OFR.items():
        try: o[k] = [[d, v] for d, v in get("https://data.financialresearch.gov/hf/v1/series/timeseries?mnemonic=" + m).json() if v is not None]
        except Exception as e: print("ofr", k, e)
    for k, m in NYF.items():
        try: o[k] = [[r["asofdate"], float(r["value"])] for r in get("https://markets.newyorkfed.org/api/pd/get/%s.json" % m).json()["pd"]["timeseries"] if re.match(r"^-?[\d.]+$", str(r["value"]))]
        except Exception as e: print("ny fed", k, e)
    print({k: (len(v), v[-1]) for k, v in o.items()}, flush=True); return o


# ------------------------------------------------------------------------------------------------------------------------------------- swaps
class Zip:
    """one quarter's data set, read a table at a time without downloading the rest"""
    def __init__(self, u):
        self.u, self.h = u, ua(); r = get(u, headers={**self.h, "Range": "bytes=-70000"}); b = r.content; tot = int(r.headers["Content-Range"].split("/")[1]); e = b.rfind(b"PK\x05\x06"); n, _, co = struct.unpack("<HII", b[e + 10:e + 20]); p = len(b) - (tot - co); self.f = {}
        for _ in range(n):
            cz, _, nl, xl, cl = struct.unpack("<IIHHH", b[p + 20:p + 34]); at = struct.unpack("<I", b[p + 42:p + 46])[0]; self.f[b[p + 46:p + 46 + nl].decode().split("/")[-1].split(".")[0].upper()] = (at, cz); p += 46 + nl + xl + cl

    def rows(self, name):
        at, cz = self.f[name]; r = get(self.u, headers={**self.h, "Range": "bytes=%d-%d" % (at, at + cz + 600)}, stream=True); z, tail, skip, left, hd = zlib.decompressobj(-15), b"", None, cz, None
        for c in r.iter_content(1 << 20):
            if skip is None: skip = 30 + sum(struct.unpack("<HH", c[26:30])); c = c[skip:]
            c = c[:left]; left -= len(c); L = (tail + z.decompress(c)).split(b"\n"); tail = L.pop()
            for x in L:
                x = x.rstrip(b"\r").decode("utf-8", "replace").split("\t")
                if hd is None: hd = x; yield x
                else: yield x
            if left <= 0: break
        if tail.strip(): yield tail.rstrip(b"\r").decode("utf-8", "replace").split("\t")


def table(z, name):
    it = z.rows(name); h = next(it); return {k: i for i, k in enumerate(h)}, it


def bank(s):
    s = (s or "").strip().lower()
    for p, n in BANKS:
        if re.search(p, s): return n
    if s in ("", "n/a", "na", "none", "unknown"): return "Not named"
    return re.sub(r"\s+(securities|inc|llc|plc|na|n\.a\.|ltd|ag|sa|co|corp).*$", "", s, flags=re.I).title()[:24] or "Not named"


def num(x):
    try: return float(x)
    except Exception: return None


@functools.lru_cache(200000)
def plain(s):
    """a company's name without the parts that funds write in different ways"""
    s = re.sub(r"[^A-Z0-9 ]", " ", (s or "").upper().replace(".COM", " ").replace("'", "")); return " ".join(w for w in s.split() if w not in NOISE)


NOISE = set("INC CORP CORPORATION CO COMPANY LTD LIMITED PLC LLC LP NV SA AG SE THE CLASS CL A B COM COMMON STOCK STK ORD SHS SHARES ADR SPONSORED SWAP TRS TOTAL RETURN EQUITY USD NEW HOLDINGS HLDGS HOLDING HLDG GROUP N/A NA".split())


# deals on an index itself go to the fund people know it by
INDEX = {"S P 500": "SPY", "NASDAQ 100": "QQQ", "RUSS 2000": "IWM", "RUSSELL 2000": "IWM", "ICE SEMICONDUCTOR": "SOXX", "NYSE SEMICONDUCTOR": "SOXX", "TECHNOLOGY SELECT SECTOR": "XLK", "FINANCIAL SELECT SECTOR": "XLF", "FINANCIALS SELECT SECTOR": "XLF",
         "ENERGY SELECT SECTOR": "XLE", "HEALTH CARE SELECT SECTOR": "XLV", "UTILITIES SELECT SECTOR": "XLU", "INDUSTRIAL SELECT SECTOR": "XLI", "INDUSTRIALS SELECT SECTOR": "XLI", "REAL ESTATE SELECT SECTOR": "XLRE", "CONSUMER DISCRETIONARY SELECT SECTOR": "XLY",
         "S P BIOTECHNOLOGY SELECT INDUSTRY": "XBI", "S P REGIONAL BANKS SELECT INDUSTRY": "KRE", "DOW JONES INDUSTRIAL AVERAGE": "DIA", "FTSE CHINA 50": "FXI", "MSCI EMERGING MARKETS": "EEM", "MSCI SOUTH KOREA": "EWY", "NYSE ARCA GOLD MINERS": "GDX", "GOLD MINERS": "GDX"}
SMALL = set("INDEX INDX SMALL ETF CAPPED TRUST ISHARES SPDR FUND TR ICE DAILY BULL BEAR 2X 3X".split()) - {"ICE"}


def index_of(s): return INDEX.get(" ".join(w for w in plain(s).split() if w not in SMALL))


def quarter(q, U, CU, miss=None, fresh=False, funds=None):
    """-> rows [report date, ticker, L or S, dollars in millions, rate over the base, bank, base, which fund]. funds: {fund id: [number, name]}, filled as they come up. miss: a list that collects the big deals left out, and why"""
    z = Zip("https://www.sec.gov/files/dera/data/form-n-port-data-sets/%s_nport.zip" % q); h, it = table(z, "DESC_REF_OTHER"); ref, raw = {}, {}
    for r in it: raw.setdefault(r[h["HOLDING_ID"]], []).append(r[2:9])
    hc, hi, ht = (h[k] - 2 for k in ("CUSIP", "ISIN", "TICKER")); real = lambda s: s if len(s) == 9 and len(set(s)) > 2 else ""
    for i, L in raw.items():   # some funds write one stock on three lines, one for each kind of number. Two companies on one swap is a basket, and that is nobody's rate
        if len({plain(x[0]) for x in L}) > 1: continue
        one = lambda k, f: next((f(x[k]) for x in L if len(x) > k and f(x[k])), ""); nm = L[0][0]
        ref[i] = (one(hc, lambda s: real(s.strip().upper())), one(ht, lambda s: "" if s.strip().upper() in ("N/A", "NA") else re.sub(r"[^A-Z0-9]", "", s.upper().split(" ")[0] if s.strip() else "")), one(hi, lambda s: s.strip().upper() if len(s.strip()) == 12 else ""),
                  plain(nm) if plain(nm) not in ("", "N") and not any(re.search(b, nm.lower()) for b, _ in BANKS) and (len(L[0]) < 2 or plain(L[0][1]) in ("", "N", plain(nm))) else "")
    h, it = table(z, "NONFOREIGN_EXCHANGE_SWAP"); sw, H, own = {}, h, set()
    for r in it:
        i = r[h["HOLDING_ID"]]; m = abs(num(r[h["NOTIONAL_AMOUNT"]]) or 0) if len(r) > h["NOTIONAL_AMOUNT"] else 0
        if ref.get(i) and r[h["CURRENCY_CODE"]] in ("USD", ""): sw[i] = r
        elif i not in raw and r[h["CURRENCY_CODE"]] in ("USD", "", "N/A") and "Fixed" not in (r[h["FIXED_OR_FLOATING_RECEIPT"]], r[h["FIXED_OR_FLOATING_PAYMENT"]]): sw[i] = r; own.add(i)   # no line on what it follows: the contract's own words or the holding's name say
        elif miss is not None and m > 5e7 and i in raw and r[h["CURRENCY_CODE"]] in ("USD", "") and len(raw[i]) < 5: miss.append(["more than one name", round(m / 1e6), raw[i], "|".join(r[2:])[:260]])
    names, isbank = {}, functools.lru_cache(None)(lambda s: any(re.search(b, s.lower()) for b, _ in BANKS))
    h, it = table(z, "DERIVATIVE_COUNTERPARTY"); cp = {}
    for r in it:
        if r[h["HOLDING_ID"]] in sw: cp.setdefault(r[h["HOLDING_ID"]], r[h["DERIVATIVE_COUNTERPARTY_NAME"]])
    h, it = table(z, "SUBMISSION"); sub = {r[h["ACCESSION_NUMBER"]]: dt.datetime.strptime(r[h["REPORT_DATE"]], "%d-%b-%Y").strftime("%Y%m%d") for r in it if r[h["REPORT_DATE"]]}
    h, it = table(z, "FUND_REPORTED_HOLDING"); a, b, c, d, e, n = (h[k] for k in ("HOLDING_ID", "ACCESSION_NUMBER", "PAYOFF_PROFILE", "ASSET_CAT", "ISSUER_CUSIP", "ISSUER_NAME")); hold, eq = {}, {}
    for r in it:
        if len(r) <= d: continue
        if r[a] in sw:
            hold[r[a]] = (r[b], r[c])
            if r[a] in own:
                m = re.search(r"Swap Contract of ([^|]+)", "|".join(sw[r[a]])); t = h.get("ISSUER_TITLE", n); L = ([m.group(1)] if m else []) + [r[t], r[n]]; raw[r[a]] = [L]; k = re.search(r"Daily ([A-Z]{1,5}) (?:Bull|Bear)", r[t])
                ref[r[a]] = (real(r[e].strip().upper()), k.group(1) if k and k.group(1) in U else "", "", next((plain(x) for x in L if plain(x) not in ("", "N") and not isbank(x)), ""))
        elif r[d] == "EC" and real(r[e]):
            eq[r[a]] = cu = r[e].upper()
            k = plain(r[n]); v = names.setdefault(k, {}); v[cu] = v.get(cu, 0) + 1
    if fresh or len(CU) < 3000 or q.endswith("q4"):   # which ticker a CUSIP is: from the funds' own stock holdings, the ticker most of them write. The newest quarter wins
        h, it = table(z, "IDENTIFIERS"); vote = {}; a, b = h["HOLDING_ID"], h["IDENTIFIER_TICKER"]
        for r in it:
            c = eq.get(r[a])
            if c and len(r) > b and r[b]: t = re.sub(r"[^A-Z0-9]", "", r[b].upper().split(" ")[0]); vote.setdefault(c, {}); vote[c][t] = vote[c].get(t, 0) + 1
        for c, v in vote.items():
            if fresh or c not in CU: CU[c] = max(v.items(), key=lambda x: x[1])[0]
    who = {}
    try:
        h, it = table(z, "FUND_REPORTED_INFO"); a, b, c = (h[k] for k in ("ACCESSION_NUMBER", "SERIES_ID", "SERIES_NAME"))
        for r in it: who[r[a]] = (r[b] if r[b] not in ("", "N/A") else r[c], r[c])
    except Exception as e: print(q, "no fund names:", type(e).__name__, str(e)[:80], flush=True)
    out = []; funds = {} if funds is None else funds
    for i, r in sw.items():
        big = miss is not None and abs(num(r[H["NOTIONAL_AMOUNT"]]) or 0) > 5e7 if len(r) > H["NOTIONAL_AMOUNT"] else False; why = lambda s: miss.append([s, round(abs(num(r[H["NOTIONAL_AMOUNT"]]) or 0) / 1e6), raw.get(i, [])[:2], "|".join(r[2:])[:260]]) if big and any(ref.get(i) or ()) else None   # noqa
        if i not in hold: why("no holding row"); continue
        cu, tk, isin, nm = ref[i]; t = CU.get(cu) or CU.get(isin[2:11] if isin.startswith("US") else "") or (tk if tk in U else None)
        for k in ([plain(x) for x in raw[i][0] if not isbank(x)] if i in own else [nm]) if t is None else ():
            v = names.get(k) if k not in ("", "N") else None
            if v and t not in U: t = CU.get(max(v.items(), key=lambda x: x[1])[0])
        if t not in U: t = next((y for y in (index_of(w) for x in raw[i] for w in x[:2] + x[2:3] * (i in own)) if y), t)
        if t not in U: why("not on the list: %s" % t); continue
        g = lambda k: r[H[k]] if len(r) > H[k] else ""; acc, pay = hold[i]; rp, pp = g("FIXED_OR_FLOATING_RECEIPT"), g("FIXED_OR_FLOATING_PAYMENT"); amt = num(g("NOTIONAL_AMOUNT")); rs, ps = num(g("FLOATING_RATE_SPREAD_RECEIPT")), num(g("FLOATING_RATE_SPREAD_PAYMENT"))
        side = "S" if pay == "Short" or (pay != "Long" and (rp == "Floating" and pp != "Floating" or (amt or 0) < 0)) else "L"
        x, ib = (ps, g("FLOATING_RATE_INDEX_PAYMENT")) if side == "L" else (None if rs is None else -rs, g("FLOATING_RATE_INDEX_RECEIPT"))
        if rp in ("Other", "") and pp in ("Other", "") and amt: x, ib = 0.0, ""                                  # neither side is spelled out: the amount counts, the rate is blank
        elif side == "L" and pp != "Floating" or side == "S" and rp != "Floating" or x is None or not amt: why("no floating rate on that side, read as %s" % side); continue
        if not -30 <= x <= 60: why("odd rate"); continue                                                       # a rate written in other units, or a price
        f = who.get(acc)
        if f: f = funds.setdefault(f[0], [len(funds), f[1][:60]])[0]
        out.append([sub.get(acc, ""), t, side, round(abs(amt) / 1e6, 2), round(x, 4), bank(cp.get(i)), ib[:14], f])
    return [r for r in out if r[0]]


def swaps(o):
    U = set(t.replace("-", "").replace(".", "") for t in tickers()); new = sorted(U - set(o.get("names") or [])) or (["a new reading of the filings"] if o.get("sv") != SVER else []); o["cusip"] = {} if o.get("sv") != SVER else o.get("cusip") or {}; o["sv"] = SVER; o["names"] = sorted(U | set(o.get("names") or []))
    if new: print(len(new), "new names, so every quarter is read again:", new[:8], flush=True); o["old"] = o.pop("swaps", {}); o.pop("missed", 0); o["funds"] = {}
    done = o.setdefault("swaps", {}); CU = o["cusip"]; FN = o.setdefault("funds", {}); y, q = 2019, 4; todo = []
    while (y, q) <= (NOW.year, (NOW.month - 1) // 3 + 1): todo.append("%dq%d" % (y, q)); y, q = (y, q + 1) if q < 4 else (y + 1, 1)
    for k in todo[::-1]:   # newest first, so the ticker list starts from today's
        if k in done: continue
        t0 = time.time()
        miss = None if o.get("missed") else []
        try: done[k] = quarter(k, U, CU, miss, fresh=not any(x > k for x in done), funds=FN); o["missed"] = o.get("missed") or sorted(miss, key=lambda m: -m[1])[:250]; print(k, len(done[k]), "single stock swaps,", len({r[1] for r in done[k]}), "tickers, %.0fs" % (time.time() - t0), flush=True)
        except Exception as e: print(k, "not read:", str(e)[:140], flush=True)
        if k not in done and k in (o.get("old") or {}): done[k] = o["old"][k]   # a quarter that can't be read today keeps its last rows
        time.sleep(1)
    o.pop("old", None); return o


# ------------------------------------------------------------------------------------------------------------------------------------- options
def early():
    """how much more a put is worth because it can be used early, as a share of the stock's price: by the log of its volatility to expiration and by the interest
    earned to expiration, for strikes at the forward. A 400 step tree"""
    import numpy as np
    lx = np.linspace(np.log(.01), np.log(1.2), 30); y = np.linspace(0, .03, 31); X, Y = np.meshgrid(np.exp(lx), y, indexing="ij"); n = 400; u = np.exp(X / n ** .5); p = (np.exp(Y / n) - 1 / u) / (u - 1 / u); dc = np.exp(-Y / n); K = np.exp(Y); j = np.arange(n + 1)
    S = u[..., None] ** (2 * j - n); A = np.maximum(K[..., None] - S, 0); E = A.copy()
    for m in range(n - 1, -1, -1):
        S = u[..., None] ** (2 * j[: m + 1] - m); f = lambda V: dc[..., None] * (p[..., None] * V[..., 1:] + (1 - p[..., None]) * V[..., :-1]); E = f(E); A = np.maximum(f(A), K[..., None] - S)
    return lx, y, np.maximum(A[..., 0] - E[..., 0], 0)


def lerp(lx, ly, Z, x, y):
    i = (x - lx[0]) / (lx[1] - lx[0]); j = (y - ly[0]) / (ly[1] - ly[0]); i = min(max(i, 0), len(lx) - 1.001); j = min(max(j, 0), len(ly) - 1.001); a, b = int(i), int(j); s, t = i - a, j - b
    return float((1 - s) * ((1 - t) * Z[a, b] + t * Z[a, b + 1]) + s * ((1 - t) * Z[a + 1, b] + t * Z[a + 1, b + 1]))


def grid():
    import numpy as np
    global GZ, GW
    GZ = np.linspace(-5, 5, 121); GW = np.exp(-GZ ** 2 / 2); GW /= GW.sum()


def early_call(s, part, v, ra):
    """how much more a call is worth because its owner can use it the day before the stock pays, as a share of the price, strike at the forward. s: volatility
    to expiration. part: share of the time to expiration that is left after that day. v: the dividend as a share of the price. ra: the interest earned after it.
    The price without the dividend is spread over 121 points on the day before, and at each one the owner takes the better of using it and keeping it"""
    import numpy as np
    sb, sa = s * math.sqrt(1 - part), max(s * math.sqrt(part), 1e-4); q = math.exp(-ra); X = np.exp(sb * GZ - sb * sb / 2) * q; d1 = np.log(X / q) / sa + sa / 2; d2 = d1 - sa
    def N(x):   # the normal curve's running total, good to 1e-7
        t = 1 / (1 + .2316419 * np.abs(x)); y = np.exp(-x * x / 2) * .3989422804 * t * (.319381530 + t * (-.356563782 + t * (1.781477937 + t * (-1.821255978 + t * 1.330274429)))); return np.where(x > 0, 1 - y, y)
    return float((GW * np.maximum(X + v - 1 - (X * N(d1) - q * N(d2)), 0)).sum())


def to_come(L, now):
    """dividends still to come, from the ones already paid [(day, share of price)]: last year's dates a year on. The amount is the last payment when the company
    pays every quarter or month, so a one time special isn't expected twice. Nothing when the payments have stopped"""
    iso = lambda d: d.isoformat(); yr = [x for x in L if x[0] > iso(now - dt.timedelta(days=372))]
    if not yr: return []
    reg = len(yr) >= 4 or len(yr) == 3 and len(L) < 8; md = sorted(v for _, v in L[-6:])[len(L[-6:]) // 2]; last = L[-1][1] if L[-1][1] <= 2 * md else md
    if reg and L[-1][0] < iso(now - dt.timedelta(days=130)): return []
    out = [(iso(dt.date.fromisoformat(k) + dt.timedelta(days=364)), last if reg else min(v, 2 * md)) for k, v in yr]
    return [x for x in out if x[0] > iso(dt.date.fromisoformat(L[-1][0]) + dt.timedelta(days=18))]   # paid a little earlier than last year: don't expect it again


def options(db):
    """db: a shallow clone of post-no-preference/options. New days, and the last 100 over again because their dividends were a guess at first"""
    import bisect
    EX, EY, ET = early(); grid()
    try: RF = {r[0]: float(r[1]) / 100 for r in csv.reader(io.StringIO(get("https://fred.stlouisfed.org/graph/fredgraph.csv?id=DTB3").text)) if re.match(r"^[\d.]+$", r[1] or "")}
    except Exception as e: RF = {}; print("no T-bill rate, 4% used for the early exercise part:", str(e)[:80])
    RK = sorted(RF); rf = lambda d: RF[RK[max(0, bisect.bisect_right(RK, d) - 1)]] if RK else .04
    div = {}; fx = os.path.join(HERE, "chart_factors.json.gz")
    if os.path.exists(fx):   # each ex dividend day and the dividend as a share of price, from the steps in the adjustment factor
        for t, v in (rd(fx).get("f") or {}).items(): div[t] = [(a[0], math.log(p[1] / a[1])) for p, a in zip(v, v[1:]) if p[1] > a[1] > 0 and p[1] / a[1] < 1.2]
    T = [t for t in tickers() if t in div] if div else tickers(); alias = {t.replace("-", "").replace(".", ""): t for t in T}; alias.update({s: alias[s.replace(".", "")] for s in ("BRK.B", "BF.B") if s.replace(".", "") in alias}); open("/tmp/syms.txt", "w").write("\n".join(sorted(alias)))   # no dividend history, no rate
    o = rd(OPT); have = (o.get("t") or {}) if o.get("v") == VER else {}; since = "2019-01-01"
    if have and not set(T) - set(o.get("names") or []): since = (dt.datetime.strptime(str(max(r[-1][0] for r in have.values())), "%Y%m%d") - dt.timedelta(days=100)).strftime("%Y-%m-%d")
    ND = NOW.date(); COME = {t: to_come(v, ND) for t, v in div.items()}
    q = "select date, act_symbol, expiration, strike, call_put, bid, ask from option_chain where date >= '%s' order by date, act_symbol, expiration, strike, call_put" % since
    if since == "2019-01-01": q = "select date, act_symbol, expiration, strike, call_put, bid, ask from option_chain"
    a = subprocess.Popen(["dolt", "sql", "-r", "csv", "-q", q], cwd=db, stdout=subprocess.PIPE); b = subprocess.Popen(["/tmp/options_carry", "/tmp/syms.txt"], stdin=a.stdout, stdout=subprocess.PIPE, text=True); a.stdout.close(); n = 0; cur, G = None, []; new = {}

    def close():
        if cur is None or len(G) < 2: return
        d, s = cur; t = alias.get(s, s); d0 = dt.date.fromisoformat(d); X, Y, W = [], [], []
        r0 = rf(d)
        for e, f, w, sp in G:
            e1 = dt.date.fromisoformat(e); n_ = (e1 - d0).days
            if n_ < 6: continue
            wk = (e1 - dt.timedelta(days=7)).isoformat(); X_ = [x for x in div.get(t, ()) if d < x[0] <= e] + ([x for x in COME.get(t, ()) if max(d, ND.isoformat()) < x[0] <= e] if e1 > ND else [])   # paid since, and still to come
            if any(k > wk for k, _ in X_): continue
            T_ = n_ / 365.25; s_ = max(sp / (.798 * f), 1e-3); y = math.log(f) + sum(v for _, v in X_)
            if X_:
                k, v = max(X_); fr = (e1 - dt.date.fromisoformat(k)).days / n_; y -= early_call(s_, fr, v, r0 * T_ * fr)
            else: fr = 1.                                                                                                    # a put is only worth using early once the last dividend is out of the way
            X.append(T_); Y.append(y + lerp(EX, EY, ET, math.log(s_), max(0., r0 * T_ * fr))); W.append(1 / max(w / f, 2e-4) ** 2)
        if len(X) < 2 or max(X) - min(X) < 18 / 365.25: return
        sw = sum(W); mx = sum(w * x for w, x in zip(W, X)) / sw; my = sum(w * y for w, y in zip(W, Y)) / sw; sx = sum(w * (x - mx) ** 2 for w, x in zip(W, X)); k = sum(w * (x - mx) * (y - my) for w, x, y in zip(W, X, Y)) / sx; se = 100 / math.sqrt(sx)
        if abs(k) < 3 and se < 60: new.setdefault(t, {})[int(d.replace("-", ""))] = [round(100 * k, 2), round(se, 2)]
    for l in b.stdout:
        d, s, e, f, sp, w, _, q_ = l.split(","); n += 1
        if (d, s) != cur: close(); cur, G = (d, s), []
        G.append((e, float(f), max(float(sp), .25 * float(w)), float(q_)))
    close(); b.wait(); a.wait()
    if a.returncode or b.returncode: raise SystemExit("options table not read (dolt %s, carry %s)" % (a.returncode, b.returncode))
    for t, v in new.items(): m = {r[0]: r for r in have.get(t, [])}; m.update({k: [k] + r for k, r in v.items()}); have[t] = [m[k] for k in sorted(m)]
    print("%d forwards, %d tickers with a rate, newest %s" % (n, len(have), max((r[-1][0] for r in have.values()), default="none")), flush=True)
    if len(have) < 300: raise SystemExit("too few tickers, keeping the last good file")
    wr(OPT, {"_doc": "The borrowing cost inside option prices: [day, percent a year, standard error]. Worked out from the public options table post-no-preference/options on DoltHub (CC BY-SA 4.0), shared under the same license.", "v": VER, "names": T, "generated_utc": NOW.strftime("%Y-%m-%dT%H:%MZ"), "t": have})


if __name__ == "__main__":
    if sys.argv[1] == "options": options(sys.argv[2])
    else:
        o = rd(OUT); o["market"] = {**(o.get("market") or {}), **market()}; o = swaps(o) if sys.argv[1] == "all" else o
        o["_doc"] = "Borrowed money behind US stocks. market: OFR Hedge Fund Monitor and New York Fed primary dealer statistics. swaps: {quarter filed: [[report day, ticker, L or S, $ millions, percent a year over the base rate, bank, base]]} from SEC Form N-PORT. Public data, display only."; o["generated_utc"] = NOW.strftime("%Y-%m-%dT%H:%MZ"); wr(OUT, o)
