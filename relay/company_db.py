# -*- coding: utf-8 -*-
"""Company database job (2026-12-27). Gavin, 2026-12-27 19:14 PT: "build tools for each of these ... get the data pulled in same as
everything else via github into the database that can update daily".

Five things the price history alone cannot tell, all from free public sources:

  members   who was in the S&P 500 on each day since 1996, companies that later died included (github.com/fja05680/sp500, MIT license).
  dead      prices of companies that no longer trade: the SEC's fails to deliver files carry the prior day's close of every listed
            security with a fail, 2004 on, and keep the ones that went bust or were bought. Also the CUSIP to ticker map.
  dolt_px   daily prices and volume of tickers that stopped trading, 2011 on, and every split (DoltHub post-no-preference/stocks).
  yahoo_px  the same S&P 500 members that still trade, daily, so the dead and the living can be ranked side by side. Monthly.
  asfiled   what each company's numbers were ON THE DAY THEY WERE FILED: the SEC's Financial Statement Data Sets, every filer, dead ones
            included, 2009 on. recent: the filings since the newest set, checked every day for the stocks in relay/tickers.txt.
  estimates analysts' earnings and sales estimates: DoltHub's public history (post-no-preference/earnings) and our own daily snapshot of
            Yahoo's estimates and how many analysts raised or cut them (our own record starts on the first run).
  funds     what big funds own: the SEC's Form 13F data sets, 2013 on: funds holding each stock, shares, how concentrated, how many
            bought in or left, and the largest holders by name for the newest quarter. Filed up to 45 days after the quarter ends.

  short     (2026-12-28) FINRA's short interest for EVERY ticker, the ones that later died included, twice a month since December 2017.
            ticker_funding_history.json.gz carries the same counts for today's tickers only, which hides the shorts that were right.

Output: argv[1]; the workflow publishes it to the ORPHAN branch company-db, folder data/, never to main. A rerun reuses argv[2] (the last
run's data) and only fetches what is new. A block that fails keeps the last run's files and says so in report.json.
Research data. Nothing on the decision path reads it."""
import array, collections, csv, datetime, gzip, hashlib, io, json, os, re, shutil, sys, threading, time, traceback, zipfile
from concurrent.futures import ThreadPoolExecutor

import requests

csv.field_size_limit(10 ** 9)
HERE = os.path.dirname(os.path.abspath(__file__))
NOW = datetime.datetime.now(datetime.timezone.utc); TODAY = NOW.date()
DEFAULT = "members,estimates,recent,short,dead,dolt_px,asfiled,funds,yahoo_px"
SMOKE = os.environ.get("SMOKE", "") == "1"
REP = {"at": NOW.strftime("%Y-%m-%dT%H:%MZ"), "smoke": SMOKE, "blocks": {}}
S = requests.Session(); _lock = threading.Lock(); _last = [0.0]; T0 = time.time()


def log(*a): print("%5ds" % (time.time() - T0), *a, flush=True)


def _ua():   # the SEC wants a contact in the User-Agent: the SEC_UA secret, else the constant already in fetch_flow.py (the rule research_filed.py follows)
    u = os.environ.get("SEC_UA", "").strip()
    if u: return u
    try:
        m = re.search(r'^UA\s*=\s*(["\'])(.*?)\1', open(os.path.join(HERE, "fetch_flow.py"), encoding="utf-8").read(), re.M)
        if m: return m.group(2)
    except Exception: pass
    return "rmdb-prices research relay"


UA = _ua(); WEB = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"


def get(url, sec=False, tries=5, timeout=300, stream=False):
    r = None
    for k in range(tries):
        if sec:
            with _lock:                                    # SEC fair access: at most about 8 requests a second
                w = 0.125 - (time.time() - _last[0])
                if w > 0: time.sleep(w)
                _last[0] = time.time()
        try:
            r = S.get(url, headers={"User-Agent": UA if sec else WEB, "Accept-Encoding": "gzip, deflate"}, timeout=timeout, stream=stream)
            if r.status_code in (429, 500, 502, 503, 504): time.sleep(4 + 8 * k); continue
            return r
        except Exception:
            if k == tries - 1: raise
            time.sleep(4 + 6 * k)
    return r


def need(url, **k):
    r = get(url, **k)
    if r is None or r.status_code != 200: raise RuntimeError("HTTP %s for %s" % (getattr(r, "status_code", "none"), url[-80:]))
    return r


def gzj(p, o):
    os.makedirs(os.path.dirname(p) or ".", exist_ok=True)
    with open(p, "wb") as f: f.write(gzip.compress(json.dumps(o, separators=(",", ":")).encode("utf-8"), 9, mtime=0))


def gzc(p, head, rows):
    os.makedirs(os.path.dirname(p) or ".", exist_ok=True)
    b = io.StringIO(newline=""); w = csv.writer(b, lineterminator="\n"); w.writerow(head); w.writerows(rows)
    with open(p, "wb") as f: f.write(gzip.compress(b.getvalue().encode("utf-8"), 9, mtime=0))


def rdc(p):
    if not os.path.exists(p): return []
    with gzip.open(p, "rt", newline="", encoding="utf-8") as f: r = csv.reader(f); next(r, None); return list(r)


def num(x):
    try: v = float(x); return v if v == v and abs(v) < 1e300 else None
    except Exception: return None


def sig(x, n=7): return "" if x is None else ("%.*g" % (n, x))


def keep(OUT, PREV, rel):   # carry the last run's file or folder over
    a, b = os.path.join(PREV, rel), os.path.join(OUT, rel)
    if not os.path.exists(a) or os.path.exists(b): return os.path.exists(b)
    os.makedirs(os.path.dirname(b) or ".", exist_ok=True); shutil.copytree(a, b) if os.path.isdir(a) else shutil.copyfile(a, b); return True


def links(page, pat):
    t = need(page, sec=True).text; L = re.findall(r'href="([^"]*%s)"' % pat, t, re.I); return list(dict.fromkeys(("https://www.sec.gov" + u) if u.startswith("/") else u for u in L))


def universe():
    out = []
    for ln in open(os.path.join(HERE, "tickers.txt"), encoding="utf-8"):
        t = ln.split("#")[0].strip().upper()
        if t and not t.startswith("^") and "=" not in t and t not in out: out.append(t)
    return out[:40] if SMOKE else out


def followed(added=True):
    """universe() plus every company on the charts (relay/chart_extra.txt): the ones the SEC lists by ticker, so funds drop out (2026-12-28)
    2027-01-01 (Gavin: "make sure everything is synced to the database"): and the 2,400 companies the hubs list (relay/more_list.txt), unless added is False"""
    u = universe(); e = []
    for p in [os.path.join(HERE, f) for f in ("chart_extra.txt", "more_list.txt")[:2 if added else 1]]:
        if not os.path.exists(p) or SMOKE: continue
        for ln in open(p, encoding="utf-8"):
            t = ln.split("#")[0].strip().upper()
            if t and not t.startswith("^") and "=" not in t and t not in u and t not in e: e.append(t)
    if e:
        try: c = cik_map(e); e = [t for t in e if t in c]
        except Exception as x: log("  chart tickers left out:", type(x).__name__, str(x)[:80]); e = []
    return u + e


def ykey(t): return t.replace(".", "-")


# ------------------------------------------------------------------------------------------------------------------------------ members
SP = "https://raw.githubusercontent.com/fja05680/sp500/master/"


def block_members(OUT, PREV, M):
    a = need(SP + "S%26P%20500%20Ticker%20Intervals.csv").text; b = need(SP + "S%26P%20500%20Current%20Components.csv").text
    R = list(csv.reader(io.StringIO(a))); C = list(csv.reader(io.StringIO(b)))
    if R[0][:4] != ["ticker", "company", "start_date", "end_date"] or len(R) < 1300 or len(C) < 480: raise RuntimeError("the member list changed shape: %s, %d rows" % (R[0], len(R)))
    gzc(os.path.join(OUT, "members.csv.gz"), R[0], R[1:]); gzc(os.path.join(OUT, "members_now.csv.gz"), C[0], C[1:])
    h = list(csv.reader(io.StringIO(need(SP + "inputs/sp500_changes.csv").text)))     # why each one left: acquired, bankrupt, too small, renamed
    if h[0][:5] == ["date", "action", "ticker", "company", "reason"]: gzc(os.path.join(OUT, "members_changes.csv.gz"), h[0][:7], [r[:7] for r in h[1:]])
    return {"rows": len(R) - 1, "in_now": sum(1 for r in R[1:] if not r[3]), "newest_change": max(max(r[2], r[3]) for r in R[1:])}


def members(OUT, since="2004-01-01"):   # [(ticker, company, start, end)] of everyone in the index at some point after `since`
    return [tuple(r[:4]) for r in rdc(os.path.join(OUT, "members.csv.gz")) if not r[3] or r[3] > since]


# --------------------------------------------------------------------------------------------------- dead: fails to deliver, with prices
FUND = re.compile(r"\b(ETF|ETN|ETNS|FUND|FD|FDS|TR UNIT|INDEX|ISHARES|SPDR|POWERSHARES|PROSHARES|DIREXION|WISDOMTREE|GLOBAL X|VANGUARD|WTS?|WARRANTS?|WRNTS?|RTS|RIGHTS|UNITS?|PFD|PREFERRED|PREF|DEP SHS?|NOTES?|NTS|DEBS?|SR NT|BD|BONDS?|%|MUNI|INCOME TR|CLOSED END)\b|\d+(\.\d+)?%", re.I)


def block_dead(OUT, PREV, M):
    page = "https://www.sec.gov/data-research/sec-markets-data/fails-deliver-data"
    L = links(page, r"cns(?:fails|p_sec_fails_)[^\"/]*\.zip")
    if len(L) < 300: raise RuntimeError("only %d fails files on the page" % len(L))

    def key(u):
        n = u.rsplit("/", 1)[-1]; m = re.search(r"(\d{4})q(\d)", n)
        if m: return "%s%02d" % (m[1], 3 * int(m[2]) - 2) + "0"
        m = re.search(r"(\d{6})([ab]?)", n); return (m[1] + (m[2] or "a")) if m else n
    L.sort(key=key); names = [u.rsplit("/", 1)[-1] for u in L]
    if not SMOKE and M.get("dead_files") == names and keep(OUT, PREV, "dead") and keep(OUT, PREV, "cusips.csv.gz"): return {"files": len(L), "newest": names[-1], "kept": "no new file"}
    if SMOKE: L = L[:1] + L[len(L) // 3:len(L) // 3 + 1] + L[-1:]
    D = {}; bad = {}; n = 0; e0 = datetime.date(2000, 1, 1).toordinal(); cache = {}

    def day(x):
        if x not in cache:
            try: cache[x] = datetime.date(int(x[:4]), int(x[4:6]), int(x[6:8])).toordinal() - e0
            except Exception: cache[x] = None
        return cache[x]

    def fetch(u):
        try: r = get(u, sec=True, timeout=600); return u, (r.content if r is not None and r.status_code == 200 else None), getattr(r, "status_code", "none")
        except Exception as e: return u, None, "%s: %s" % (type(e).__name__, str(e)[:80])
    with ThreadPoolExecutor(4) as ex:
        for k, (u, c, st) in enumerate(ex.map(fetch, L)):
            nm = u.rsplit("/", 1)[-1]
            if c is None: bad[nm] = st; continue
            try:
                z = zipfile.ZipFile(io.BytesIO(c))
                for inner in z.namelist():
                    T = z.read(inner).decode("latin-1").splitlines(); h = [x.strip().upper() for x in T[0].split("|")]
                    iq = next((i for i, x in enumerate(h) if x.startswith("QUANTITY")), 3); ip = h.index("PRICE") if "PRICE" in h else None; ids = h.index("DESCRIPTION") if "DESCRIPTION" in h else 4
                    for ln in T[1:]:
                        p = ln.split("|")
                        if len(p) < 5 or len(p[1]) < 8: continue
                        d = day(p[0].strip())
                        if d is None: continue
                        q = D.get(p[1])
                        if q is None: q = D[p[1]] = [array.array("i"), array.array("f"), {}, ""]
                        sy = p[2].strip().upper(); w = q[2].get(sy)
                        if w is None: q[2][sy] = [d, d, 1]
                        else: w[0] = min(w[0], d); w[1] = max(w[1], d); w[2] += 1
                        v = num(p[ip]) if ip is not None and len(p) > ip else None
                        if v and v > 0: q[0].append(d); q[1].append(v)
                        q[3] = p[ids][:60] if len(p) > ids else q[3]; n += 1
            except Exception as e: bad[nm] = "%s: %s" % (type(e).__name__, str(e)[:120])
            if k % 40 == 0: log("  dead", nm, "rows so far", n, "securities", len(D))
    if not D: raise RuntimeError("no fails file could be read: %s" % list(bad.items())[:3])
    iso = lambda d: datetime.date.fromordinal(d + e0).isoformat(); newest = max(max(w[1] for w in q[2].values()) for q in D.values())
    gzc(os.path.join(OUT, "cusips.csv.gz"), ["cusip", "symbol", "first", "last", "rows", "name"], [[c, s, iso(w[0]), iso(w[1]), w[2], q[3]] for c, q in sorted(D.items()) for s, w in sorted(q[2].items(), key=lambda kv: kv[1][0])])
    want = {}                                              # symbols that were ever in the index, with their dates in it
    for t, nm, a, b in members(OUT, "2004-01-01"): want.setdefault(t.replace(".", ""), []).append((a, b or "9999"))
    spx, other, lst = {}, {}, []
    for c, q in D.items():
        if len(q[0]) < 5: continue
        o = sorted(set(zip(q[0], q[1]))); d1 = {}
        for a, b in o: d1[a] = b
        ds = sorted(d1); syms = sorted(([s, iso(w[0]), iso(w[1]), w[2]] for s, w in q[2].items()), key=lambda x: x[1]); insp = any(s.replace(".", "") in want and any(f < b and l > a for a, b in want[s.replace(".", "")]) for s, f, l, _ in syms)
        gone = newest - max(w[1] for w in q[2].values()) > 75; fund = bool(FUND.search(q[3])); rec = {"n": q[3], "s": syms}
        if insp: spx[c] = dict(rec, d=[ds[0]] + [b - a for a, b in zip(ds, ds[1:])], p=[round(d1[x], 3) for x in ds])
        if gone and not fund and len(ds) >= 60:
            wk = {}
            for x in ds: wk[(x + 5) // 7] = x                # the last price of each week (day 0 is a Saturday)
            ws = sorted(wk.values())
            if not insp: other[c] = dict(rec, d=[ws[0]] + [b - a for a, b in zip(ws, ws[1:])], p=[round(d1[x], 3) for x in ws])
            tail = [d1[x] for x in ds if x > ds[-1] - 365]; lst.append([c, " ".join(x[0] for x in syms), q[3], iso(ds[0]), iso(ds[-1]), len(ds), sig(d1[ds[-1]], 5), sig(max(tail), 5), sig(max(d1.values()), 5), int(insp)])
    gzj(os.path.join(OUT, "dead", "sp500_prices.json.gz"), {"day0": "2000-01-01", "note": "d: days since day0 then gaps; p: the close of the session BEFORE that settlement day, not adjusted for splits", "x": spx})
    gzj(os.path.join(OUT, "dead", "other_prices_weekly.json.gz"), {"day0": "2000-01-01", "note": "as sp500_prices, the last print of each week", "x": other})
    gzc(os.path.join(OUT, "dead", "list.csv.gz"), ["cusip", "symbols", "name", "first", "last", "days", "last_price", "high_last_year", "high_ever", "was_sp500"], sorted(lst, key=lambda r: r[4]))
    if not SMOKE and not bad: M["dead_files"] = names
    return {"files": len(L), "bad": dict(list(bad.items())[:8]), "n_bad": len(bad), "rows": n, "securities": len(D), "sp500": len(spx), "dead_other": len(other), "dead_listed": len(lst), "newest": iso(newest), "newest_file": names[-1]}


# --------------------------------------------------------------------------------- yahoo_px: members that still trade (monthly is enough)
def block_yahoo_px(OUT, PREV, M):
    if not SMOKE and M.get("yahoo_px_at") and (TODAY - datetime.date.fromisoformat(M["yahoo_px_at"])).days < 28 and keep(OUT, PREV, "yahoo_px.json.gz"): return {"kept": "pulled " + M["yahoo_px_at"]}
    import yfinance as yf
    T = sorted({ykey(m[0]) for m in members(OUT, "2003-01-01")} | {"SPY"}); T = T[:30] + ["SPY"] if SMOKE else T; X = {}; miss = []
    for i in range(0, len(T), 40):
        b = T[i:i + 40]
        for k in range(3):
            try: df = yf.download(b, start="2002-01-01", auto_adjust=False, actions=True, group_by="ticker", progress=False, threads=4); break
            except Exception as e: df = None; log("  yahoo_px", b[0], type(e).__name__); time.sleep(20)
        for t in b:
            try:
                q = df[t].dropna(subset=["Close"])
                if len(q) < 30: raise ValueError
                ds = [(x.date() - datetime.date(2000, 1, 1)).days for x in q.index]; sp = q["Stock Splits"] if "Stock Splits" in q else []
                X[t] = {"d": [ds[0]] + [y - x for x, y in zip(ds, ds[1:])], "a": [float("%.5g" % v) for v in q["Adj Close"]], "c": [float("%.5g" % v) for v in q["Close"]], "v": [int(v / 1000) if v == v else 0 for v in q["Volume"]], "s": [[ds[j], float(v)] for j, v in enumerate(sp) if v and v == v]}
            except Exception: miss.append(t)
        log("  yahoo_px", i + len(b), "of", len(T), "have", len(X)); time.sleep(1.5)
    if len(X) < 0.4 * len(T): raise RuntimeError("Yahoo answered for %d of %d" % (len(X), len(T)))
    gzj(os.path.join(OUT, "yahoo_px.json.gz"), {"day0": "2000-01-01", "note": "a adjusted close, c close adjusted for splits only, v thousands of shares, s [day, split]", "x": X}); M["yahoo_px_at"] = TODAY.isoformat()
    return {"asked": len(T), "have": len(X), "missing": len(miss), "missing_first": miss[:60]}


# ------------------------------------------------------------------- dolt_px: daily prices and volume of tickers that stopped trading, 2011 on
DSTK = "https://www.dolthub.com/csv/post-no-preference/stocks/master/"


def stream(url, what, cap=0, tries=5, wait=900):
    """rows of a DoltHub table. The first request for a table can time out while DoltHub builds the file (504), so ask again."""
    for k in range(tries):
        r = S.get(url, stream=True, timeout=(60, wait))
        if r.status_code == 200: break
        log("  dolt", what, "HTTP", r.status_code, "try", k + 1); r.close()
        if k == tries - 1: raise RuntimeError("%s: HTTP %d" % (what, r.status_code))
        time.sleep(30 + 45 * k)
    n = 0
    with r:
        for x in csv.reader(y.decode("utf-8", "replace") for y in r.iter_lines(chunk_size=1 << 20)):
            yield x
            n += 1
            if cap and n > cap: return


def block_dolt_px(OUT, PREV, M):
    R = list(stream(DSTK + "split", "split")); gzc(os.path.join(OUT, "splits.csv.gz"), R[0], sorted(R[1:])); out = {"splits": len(R) - 1, "split_cols": R[0], "newest_split": max(max(c for c in r if re.match(r"\d{4}-", c)) for r in R[1:])}
    if not SMOKE and M.get("dolt_px_at") and (TODAY - datetime.date.fromisoformat(M["dolt_px_at"])).days < 7 and os.path.exists(os.path.join(PREV, "alive.json.gz")) and keep(OUT, PREV, "gone.json.gz") and keep(OUT, PREV, "alive.json.gz"): return dict(out, kept="prices read " + M["dolt_px_at"])
    sym = {}
    for c, t, a, b, k, nm in rdc(os.path.join(OUT, "cusips.csv.gz")): sym[t] = [nm, "1" if FUND.search(nm) else "0"]      # the SEC file's names, when DoltHub's list does not answer
    try:
        R = list(stream(DSTK + "symbol", "symbol", tries=1)); h = R[0]; a, b, c = (h.index(x) for x in ("act_symbol", "security_name", "is_etf")); out["symbols"] = len(R) - 1
        for r in R[1:]: sym[r[a].upper()] = [r[b], "1" if r[c].lower() in ("1", "true") else "0"]
    except Exception as e: out["symbol_list"] = "names from the SEC file (%s)" % str(e)[:80]
    e0 = datetime.date(2000, 1, 1).toordinal(); best = None; whole = False
    for k in range(1 if SMOKE else 4):                        # the download can stall partway: ask again, and keep the one that got furthest
        D = {}; n = 0; c1 = {}
        try:
            for r in stream(DSTK + "ohlcv", "ohlcv", 3000000 if SMOKE else 0, wait=150):
                n += 1
                if n == 1: jd, js, jc, jv = (r.index(q) for q in ("date", "act_symbol", "close", "volume")); continue
                if len(r) <= max(jd, js, jc, jv): continue
                x = c1.get(r[jd])
                if x is None: x = c1[r[jd]] = datetime.date.fromisoformat(r[jd]).toordinal() - e0
                q = D.get(r[js])
                if q is None: q = D[r[js]] = [array.array("i"), array.array("f"), array.array("d")]
                try: c, v = float(r[jc]), float(r[jv] or 0)
                except ValueError: continue
                q[0].append(x); q[1].append(c); q[2].append(v)
                if n % 5000000 == 0: log("  dolt_px", n, "rows", len(D), "tickers", r[jd])
            whole = True
        except Exception as e: log("  dolt_px stopped after", n, "rows:", type(e).__name__, str(e)[:120])
        if best is None or n > best[1]: best = (D, n, c1)
        if whole: break
        D = None; time.sleep(20)
    D, n, c1 = best
    if n < 500: raise RuntimeError("the price table did not answer")
    out["whole_table"] = whole
    newest = max(c1.values()); iso = lambda d: datetime.date.fromordinal(d + e0).isoformat(); X = {}; mem = {m[0] for m in members(OUT, "2010-01-01")}; gone = 0; A = {}; ours = {ykey(t) for t in followed(False)} | {t for t in followed(False)}   # A: companies that still trade and are not in our own price files (2026-12-29), so a study of losers has the living small caps too
    for t, q in D.items():
        T = t.upper(); o = sorted(zip(*q)); last = o[-1][0]
        if len(o) < 60 or (newest - last < 45 and T in ours): continue
        live = newest - last < 45; gone += not live; dv = [c * v for _, c, v in o]; top = max((sum(dv[i:i + 60]) / 60 for i in range(0, len(dv) - 59, 20)), default=0)
        if top < 5e6 and T not in mem: continue
        w = sym.get(T) or sym.get(T.replace("-", "").replace(".", ""))
        if w and w[1] == "1": continue
        (A if live else X)[T] = {"n": w[0][:70] if w else "", "d": [o[0][0]] + [b[0] - a[0] for a, b in zip(o, o[1:])], "c": [float("%.5g" % x[1]) for x in o], "v": [int(x[2] / 1000) for x in o]}
    gzj(os.path.join(OUT, "gone.json.gz"), {"day0": "2000-01-01", "note": "tickers with no print for 45 days or more, not funds, that once traded $5M a day or were in the S&P 500; closes as traded (not adjusted for splits); v thousands", "x": X})
    gzj(os.path.join(OUT, "alive.json.gz"), {"day0": "2000-01-01", "note": "companies that still trade and are not in tickers.txt or chart_extra.txt, that once traded $5M a day; closes as traded (not adjusted for splits); v thousands", "x": A}); out["other_living"] = len(A)
    if not SMOKE and whole: M["dolt_px_at"] = TODAY.isoformat()
    return dict(out, rows=n, tickers=len(D), first=iso(min(c1.values())), newest=iso(newest), gone=gone, kept_gone=len(X), examples={t: [iso(X[t]["d"][0]), len(X[t]["d"]), X[t]["c"][-1]] for t in ("TWTR", "SIVB", "ATVI", "FRC", "CELG", "SHLD", "BBBY", "CHK") if t in X})


# ---------------------------------------------------------------------------------------------- asfiled: numbers as they stood when filed
TAGS = {"Revenues": "rev", "RevenueFromContractWithCustomerExcludingAssessedTax": "rev2", "RevenueFromContractWithCustomerIncludingAssessedTax": "rev3", "SalesRevenueNet": "rev4", "SalesRevenueGoodsNet": "rev5",
        "RevenuesNetOfInterestExpense": "rev6", "CostOfRevenue": "cogs", "CostOfGoodsAndServicesSold": "cogs2", "CostOfGoodsSold": "cogs3", "GrossProfit": "gp", "OperatingIncomeLoss": "op", "NetIncomeLoss": "ni", "ProfitLoss": "ni2",
        "IncomeLossFromContinuingOperations": "ni3", "NetCashProvidedByUsedInOperatingActivities": "cfo", "NetCashProvidedByUsedInOperatingActivitiesContinuingOperations": "cfo2",
        "PaymentsToAcquirePropertyPlantAndEquipment": "capex", "PaymentsToAcquireProductiveAssets": "capex2", "Assets": "at", "Liabilities": "lt", "StockholdersEquity": "eq",
        "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest": "eq2", "LongTermDebt": "debt", "LongTermDebtNoncurrent": "debt2", "CashAndCashEquivalentsAtCarryingValue": "cash", "AssetsCurrent": "act", "LiabilitiesCurrent": "lct",
        "InterestExpense": "int", "ShareBasedCompensation": "sbc", "PaymentsForRepurchaseOfCommonStock": "buyback", "WeightedAverageNumberOfDilutedSharesOutstanding": "dil", "EntityCommonStockSharesOutstanding": "sho", "CommonStockSharesOutstanding": "sho2",
        "EarningsPerShareDiluted": "eps", "ResearchAndDevelopmentExpense": "rnd"}
AF_FORMS = ("10-Q", "10-K", "10-KT", "10-QT", "20-F", "40-F"); AH = ["cik", "form", "period", "filed", "tag", "qtrs", "value"]


def fsds(content):
    z = zipfile.ZipFile(io.BytesIO(content)); nm = {n.lower().rsplit("/", 1)[-1]: n for n in z.namelist()}; sub = {}; who = []

    def rows(f):
        with z.open(nm[f]) as h:
            t = io.TextIOWrapper(h, encoding="utf-8", errors="replace", newline="\n"); hd = [x.strip().lower() for x in t.readline().rstrip("\r\n").split("\t")]; yield hd
            for ln in t: yield ln.rstrip("\r\n").split("\t")
    g = rows("sub.txt"); h = next(g); i = {k: h.index(k) for k in ("adsh", "cik", "name", "sic", "form", "period", "filed")}
    for r in g:
        if len(r) <= max(i.values()) or not r[i["form"]].startswith(AF_FORMS) or r[i["form"]].endswith("/A"): continue
        sub[r[i["adsh"]]] = (int(r[i["cik"]]), r[i["form"]], r[i["period"]], r[i["filed"]]); who.append([int(r[i["cik"]]), r[i["name"]][:60], r[i["sic"]]])
    g = rows("num.txt"); h = next(g); a, tg, dd, qt, vv = (h.index(k) for k in ("adsh", "tag", "ddate", "qtrs", "value")); cr = h.index("coreg") if "coreg" in h else None; sg = h.index("segments") if "segments" in h else None; best = {}
    for r in g:
        t = TAGS.get(r[tg]) if len(r) > vv else None
        if t is None or r[a] not in sub or (cr is not None and r[cr]) or (sg is not None and r[sg]) or r[vv] == "": continue
        c, f, p, fl = sub[r[a]]; q = r[qt]
        if q not in ("0", "1", "2", "3", "4"): continue
        if t in ("sho",):                                     # the cover page count is dated a few weeks after the period
            if r[dd] < p: continue
        elif r[dd] != p: continue                             # this filing's own period only: the comparatives were filed before
        best[(c, f, p, fl, t, q)] = r[vv]
    return [[*k[:4], k[4], k[5], sig(num(v), 9)] for k, v in best.items() if num(v) is not None], who


def block_asfiled(OUT, PREV, M):
    L = links("https://www.sec.gov/data-research/sec-markets-data/financial-statement-data-sets", r"\d{4}q\d[^\"/]*\.zip"); Q = {re.search(r"(\d{4}q\d)", u.rsplit("/", 1)[-1])[1]: u for u in reversed(L)}
    if len(Q) < 50: raise RuntimeError("only %d data sets on the page" % len(Q))
    done = dict(M.get("asfiled") or {}); names = {int(r[0]): r for r in rdc(os.path.join(PREV, "asfiled", "names.csv.gz"))}; st = {}; bad = {}
    for q in (sorted(Q)[-1:] if SMOKE else sorted(Q)):
        rel = "asfiled/%s.csv.gz" % q
        if q in done and q != max(Q) and keep(OUT, PREV, rel): continue
        if q in done and done[q].get("url") == Q[q] and keep(OUT, PREV, rel): continue
        try:
            R, W = fsds(need(Q[q], sec=True, timeout=900).content); R.sort(key=lambda r: (r[3], r[0])); gzc(os.path.join(OUT, rel), AH, R)
            for c, n, s in W: names[c] = [c, n, s]
            done[q] = st[q] = {"rows": len(R), "filings": len({(r[0], r[1], r[3]) for r in R}), "url": Q[q]}; log("  asfiled", q, st[q]["rows"], st[q]["filings"])
        except Exception as e: bad[q] = "%s: %s" % (type(e).__name__, str(e)[:160]); log("  asfiled", q, bad[q]); keep(OUT, PREV, rel)
    gzc(os.path.join(OUT, "asfiled", "names.csv.gz"), ["cik", "name", "sic"], [names[c] for c in sorted(names)])
    if not SMOKE: M["asfiled"] = done
    return {"quarters": len(done), "new": len(st), "newest": max(Q), "bad": bad, "filers": len(names), "rows": sum(x["rows"] for x in done.values())}


def cik_map(T):
    m = {}
    for v in need("https://www.sec.gov/files/company_tickers.json", sec=True).json().values():
        t = str(v["ticker"]).upper(); m.setdefault(t, int(v["cik_str"])); m.setdefault(t.replace("-", ""), int(v["cik_str"])); m.setdefault(t.replace("-", "."), int(v["cik_str"]))
    return {t: m[t] for t in T if t in m}


def block_recent(OUT, PREV, M):
    """10-Qs and 10-Ks filed since the newest data set, for the stocks we follow: looked for every day, fetched only when a new one is there"""
    gzc(os.path.join(OUT, "ciks.csv.gz"), ["ticker", "cik", "name"], [[str(v["ticker"]).upper(), v["cik_str"], v["title"]] for v in need("https://www.sec.gov/files/company_tickers.json", sec=True).json().values()])   # every ticker the SEC lists, 2026-12-29
    C = cik_map(followed()); P = os.path.join(PREV, "recent.json.gz"); old = json.load(gzip.open(P, "rt")).get("x", {}) if os.path.exists(P) else {}; X = {}; errs = {}; new = []
    since = (TODAY - datetime.timedelta(days=200)).isoformat()

    def one(t):
        c = C[t]
        try:
            r = need("https://data.sec.gov/submissions/CIK%010d.json" % c, sec=True).json(); f = r["filings"]["recent"]; F = [(d, a) for d, a, k in zip(f["filingDate"], f["accessionNumber"], f["form"]) if k in AF_FORMS and d >= since]
            if not F: return t, {"cik": c, "last": None, "r": []}, 0, None
            last = max(F); o = old.get(t)
            if o and o.get("last") == last[1]: return t, o, 0, None
            fa = need("https://data.sec.gov/api/xbrl/companyfacts/CIK%010d.json" % c, sec=True).json().get("facts") or {}; acc = {a for _, a in F}; best = {}
            for tax in ("us-gaap", "dei"):
                for tag, node in (fa.get(tax) or {}).items():
                    k = TAGS.get(tag)
                    if not k: continue
                    for un, E in (node.get("units") or {}).items():
                        for e in E:
                            if e.get("accn") not in acc or e.get("val") is None: continue
                            q = 0 if not e.get("start") else round((datetime.date.fromisoformat(e["end"]) - datetime.date.fromisoformat(e["start"])).days / 91.3)
                            if q > 4: continue
                            kk = (e["accn"], e.get("form") or "", e["filed"], k, q)
                            if kk not in best or e["end"] > best[kk][0]: best[kk] = (e["end"], e["val"])
            return t, {"cik": c, "last": last[1], "r": [[k[1], v[0].replace("-", ""), k[2].replace("-", ""), k[3], k[4], v[1]] for k, v in sorted(best.items(), key=lambda kv: kv[0][2])]}, 1, None
        except Exception as e: return t, old.get(t), 0, "%s: %s" % (type(e).__name__, str(e)[:100])
    with ThreadPoolExecutor(4) as ex:
        for i, (t, o, n, e) in enumerate(ex.map(one, sorted(C))):
            if o: X[t] = o
            if n: new.append(t)
            if e: errs[t] = e
            if i % 200 == 0: log("  recent", i, "of", len(C), "new", len(new), "errors", len(errs))
    gzj(os.path.join(OUT, "recent.json.gz"), {"as_of": REP["at"], "cols": ["form", "period_end", "filed", "tag", "qtrs", "value"], "x": X})
    return {"stocks": len(X), "refetched": len(new), "new_first": new[:15], "errors": dict(list(errs.items())[:8]), "n_errors": len(errs)}


# -------------------------------------------------------------------------------------------------------------- estimates: what analysts say
DOLT = "https://www.dolthub.com/csv/post-no-preference/earnings/master/"; EH = ["date", "ticker", "period", "ends", "consensus", "recent", "count", "high", "low", "year_ago"]
YH = ["date", "ticker", "period", "now", "d7", "d30", "d60", "d90", "up7", "up30", "down7", "down30", "analysts", "year_ago", "rev_now", "rev_analysts"]


def dolt_csv(table, want, cols, OUT, name):
    for k in range(3):
        n = m = 0; Y = {}
        try:
            with S.get(DOLT + table, stream=True, timeout=(60, 900)) as r:
                if r.status_code != 200: raise RuntimeError("HTTP %d" % r.status_code)
                rd = csv.reader((x.decode("utf-8", "replace") for x in r.iter_lines(chunk_size=1 << 20))); h = next(rd); ix = [h.index(c) if c in h else None for c in cols]
                if ix[0] is None or ix[1] is None: raise RuntimeError("columns: %s" % h)
                for row in rd:
                    n += 1
                    if len(row) < len(h): continue
                    t = row[ix[1]].upper()
                    if t in want: Y.setdefault(row[ix[0]][:4], []).append([row[i] if i is not None else "" for i in ix]); m += 1
                    if SMOKE and n > 300000: break
            for y, R in Y.items(): R.sort(); gzc(os.path.join(OUT, "estimates", "%s_%s.csv.gz" % (name, y)), EH[:len(cols)], R)
            return {"table_rows": n, "kept": m, "years": sorted(Y), "newest": max((R[-1][0] for R in Y.values()), default=None), "tickers": len({r[1] for R in Y.values() for r in R}), "cols": h}
        except Exception as e: err = "%s: %s" % (type(e).__name__, str(e)[:160]); log("  dolt", table, "try", k + 1, err, n); time.sleep(20 + 40 * k)
    raise RuntimeError(err)


def yahoo_estimates(OUT, PREV):
    import yfinance as yf
    y = str(TODAY.year); p = "estimates/yahoo_%s.csv.gz" % y; have = rdc(os.path.join(PREV, p)); td = (NOW - datetime.timedelta(hours=8)).date().isoformat(); have = [r for r in have if r[0] != td]; R = []; errs = 0; streak = 0; U = followed()
    for q in sorted(os.listdir(os.path.join(PREV, "estimates"))) if os.path.isdir(os.path.join(PREV, "estimates")) else []:
        if q.startswith("yahoo_") and q != os.path.basename(p): keep(OUT, PREV, "estimates/" + q)
    f = lambda d, i, c: sig(num(d[c].get(i)), 6) if d is not None and c in getattr(d, "columns", []) and i in d.index else ""
    for k, t in enumerate(U):
        try:
            a = yf.Ticker(ykey(t)); tr = a.eps_trend; rv = a.eps_revisions; es = a.earnings_estimate; re_ = a.revenue_estimate; n0 = len(R)
            for i in ("0q", "+1q", "0y", "+1y"):
                row = [f(tr, i, "current"), f(tr, i, "7daysAgo"), f(tr, i, "30daysAgo"), f(tr, i, "60daysAgo"), f(tr, i, "90daysAgo"), f(rv, i, "upLast7days"), f(rv, i, "upLast30days"), f(rv, i, "downLast7Days") or f(rv, i, "downLast7days"), f(rv, i, "downLast30days"),
                       f(es, i, "numberOfAnalysts"), f(es, i, "yearAgoEps"), f(re_, i, "avg"), f(re_, i, "numberOfAnalysts")]
                if row[0]: R.append([td, t, i, *row])
            streak = 0 if len(R) > n0 else streak + 1
        except Exception as e: errs += 1; streak += 1; last = "%s: %s" % (type(e).__name__, str(e)[:80])
        if k % 150 == 0: log("  yahoo estimates", k, t, len(R), "errors", errs)
        if streak >= 60 and k > 100 and len(R) < 200: log("  Yahoo is refusing the runner; stopping"); break
        time.sleep(0.15)
    gzc(os.path.join(OUT, p), YH, have + R)
    return {"asked": len(U), "with_estimates": len({r[1] for r in R}), "rows_today": len(R), "days_on_file": len({r[0] for r in have + R}), "errors": errs}


def block_estimates(OUT, PREV, M):
    out = {}; want = set(followed()) | {m[0] for m in members(OUT, "2017-01-01")}
    for name, fn in (("yahoo", lambda: yahoo_estimates(OUT, PREV)), ("eps", lambda: dolt_csv("eps_estimate", want, ["date", "act_symbol", "period", "period_end_date", "consensus", "recent", "count", "high", "low", "year_ago"], OUT, "eps")),
                     ("sales", lambda: dolt_csv("sales_estimate", want, ["date", "act_symbol", "period", "period_end_date", "consensus", "count"], OUT, "sales"))):
        try: out[name] = fn(); log("  estimates", name, json.dumps(out[name])[:400])
        except Exception as e:
            out[name] = {"error": "%s: %s" % (type(e).__name__, str(e)[:200]), "kept_last_run": True}; log("  estimates", name, out[name])
            for q in sorted(os.listdir(os.path.join(PREV, "estimates"))) if os.path.isdir(os.path.join(PREV, "estimates")) else []:
                if q.startswith(name + "_"): keep(OUT, PREV, "estimates/" + q)
    if all("error" in v for v in out.values()): raise RuntimeError(json.dumps(out)[:300])
    return out


# ------------------------------------------------------------------------------------------------------------------ funds: Form 13F by quarter
FH = ["cusip", "funds", "shares", "top10_pct", "bought_in", "left", "added", "cut", "focused", "focused_shares"]


def f13(content):
    """one data set -> {period: {manager cik: {cusip: shares}}}, names. Amendments: a restatement replaces, new holdings are added."""
    z = zipfile.ZipFile(io.BytesIO(content)); nm = {n.upper().rsplit("/", 1)[-1]: n for n in z.namelist()}

    def rows(f):
        with z.open(nm[f]) as h:
            t = io.TextIOWrapper(h, encoding="utf-8", errors="replace", newline="\n"); yield [x.strip().upper() for x in t.readline().rstrip("\r\n").split("\t")]
            for ln in t: yield ln.rstrip("\r\n").split("\t")
    g = rows("SUBMISSION.TSV"); h = next(g); a, fd, ty, ck, pr = (h.index(k) for k in ("ACCESSION_NUMBER", "FILING_DATE", "SUBMISSIONTYPE", "CIK", "PERIODOFREPORT")); mon = {m.upper(): i for i, m in enumerate(("", "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")) if m}

    def iso(x):
        m = re.match(r"(\d{1,2})-([A-Za-z]{3})-(\d{4})", x)
        if m: return "%s-%02d-%02d" % (m[3], mon[m[2].upper()], int(m[1]))
        return x[:10]
    F = {r[a]: [int(r[ck]), iso(r[pr]), iso(r[fd]), r[ty].upper(), ""] for r in g if len(r) > max(a, fd, ty, ck, pr) and r[ty].upper().startswith("13F-HR")}; names = {}
    g = rows("COVERPAGE.TSV"); h = next(g); a = h.index("ACCESSION_NUMBER"); mn = h.index("FILINGMANAGER_NAME"); at = h.index("AMENDMENTTYPE") if "AMENDMENTTYPE" in h else None
    for r in g:
        if r[a] in F and len(r) > mn:
            names[F[r[a]][0]] = r[mn][:60]
            if at is not None and len(r) > at: F[r[a]][4] = r[at].upper()
    H = {}
    g = rows("INFOTABLE.TSV"); h = next(g); a, cu, sh, ty = (h.index(k) for k in ("ACCESSION_NUMBER", "CUSIP", "SSHPRNAMT", "SSHPRNAMTTYPE")); pc = h.index("PUTCALL"); mx = max(a, cu, sh, ty, pc)
    for r in g:
        if len(r) <= mx or r[pc].strip() or r[ty].strip().upper() != "SH" or r[a] not in F: continue
        try: v = float(r[sh])
        except ValueError: continue
        if v > 0: q = H.setdefault(r[a], {}); c = r[cu].strip().upper().zfill(9)[:9]; q[c] = q.get(c, 0.0) + v
    P = {}
    for acc in sorted(H, key=lambda x: (F[x][2], F[x][3])):
        c, per, fd, ty, am = F[acc]; m = P.setdefault(per, {})
        if ty.endswith("/A") and "NEW" in am and c in m:
            for k, v in H[acc].items(): m[c][k] = m[c].get(k, 0.0) + v
        else: m[c] = H[acc]
    return P, names


def block_funds(OUT, PREV, M):
    L = links("https://www.sec.gov/data-research/sec-markets-data/form-13f-data-sets", r"form13f[^\"/]*\.zip")

    def key(u):
        n = u.rsplit("/", 1)[-1].lower(); m = re.match(r"(\d{4})q(\d)", n)
        if m: return "%s-%02d" % (m[1], 3 * int(m[2]))
        m = re.match(r"\d{2}[a-z]{3}\d{4}-(\d{2})([a-z]{3})(\d{4})", n); return "%s-%02d" % (m[3], "janfebmaraprmayjunjulaugsepoctnovdec".index(m[2]) // 3 + 1) if m else "0"
    L = sorted({key(u): u for u in L if key(u) != "0"}.items())
    if len(L) < 40: raise RuntimeError("only %d data sets on the page" % len(L))
    nm = [u.rsplit("/", 1)[-1] for _, u in L]
    if not SMOKE and M.get("funds_files") == nm and keep(OUT, PREV, "funds"): return {"sets": len(L), "newest": nm[-1], "kept": "no new set"}
    old = M.get("funds_files") or []; first = 0 if SMOKE or not old or not keep(OUT, PREV, "funds") else max(0, min((i for i, x in enumerate(nm) if x not in old), default=len(nm)) - 3)   # a new set needs the last three to know who bought in and who left
    L = L[-2:] if SMOKE else L[first:]; ALL, names, bad, done = {}, {}, {}, {}
    cus = {}
    for r in rdc(os.path.join(OUT, "cusips.csv.gz")): cus.setdefault(r[0], r[1])

    def close(per, last=False):
        cur = ALL[per]; pp = max((p for p in ALL if p < per), default=None); prev = ALL.get(pp) if pp and (datetime.date.fromisoformat(per) - datetime.date.fromisoformat(pp)).days < 100 else None; A = {}
        both = set(cur) & set(prev) if prev else set()
        rt = {}                                              # a split moves every holder's count at once: the median change tells it apart from buying
        for m in both:
            for c, v in cur[m].items():
                w = prev[m].get(c)
                if w and len(rt.setdefault(c, [])) < 80: rt[c].append(v / w)
        spl = {}
        for c, q in rt.items():
            md = sorted(q)[len(q) // 2]
            if len(q) >= 8 and (md > 1.35 or md < 0.72): spl[c] = md
        for m, h in cur.items():
            foc = 5 <= len(h) <= 60; q0 = prev.get(m) if m in both else None
            for c, v in h.items():
                x = A.setdefault(c, [0, 0.0, [], 0, 0, 0, 0, 0, 0.0]); x[0] += 1; x[1] += v; x[2].append(v)
                if foc: x[7] += 1; x[8] += v
                if q0 is not None:
                    w = q0.get(c)
                    if w is None: x[3] += 1
                    else:
                        w *= spl.get(c, 1.0)
                        if v > w * 1.05: x[5] += 1
                        elif v < w * 0.95: x[6] += 1
        for m in both:
            for c in prev[m]:
                if c not in cur[m]: x = A.setdefault(c, [0, 0.0, [], 0, 0, 0, 0, 0, 0.0]); x[4] += 1
        rows = [[c, x[0], sig(x[1], 9), sig(100 * sum(sorted(x[2])[-10:]) / x[1], 4) if x[1] else "", x[3], x[4], x[5], x[6], x[7], sig(x[8], 9)] for c, x in sorted(A.items()) if x[0] >= 5 or x[4] >= 5]
        fp = os.path.join(OUT, "funds", per + ".csv.gz")
        if not (prev is None and os.path.exists(fp)): gzc(fp, FH, rows)   # the first quarter of a partial rerun has nothing to compare with: keep the full one
        done[per] = {"managers": len(cur), "compared": len(both), "stocks": len(rows), "splits": len(spl)}; log("  funds", per, done[per])
        if last:
            top = {}
            inv = collections.defaultdict(list)
            for m, h in cur.items():
                for c, v in h.items():
                    if c in cus: inv[c].append((v, m, len(h)))
            for c, L_ in inv.items():
                if len(L_) >= 5: L_.sort(reverse=True); top[c] = {"s": cus[c], "h": [[names.get(m, str(m)), int(v), int(prev[m].get(c, 0)) if prev and m in prev else None, k] for v, m, k in L_[:15]], "f": [[names.get(m, str(m)), int(v), int(prev[m].get(c, 0)) if prev and m in prev else None, k] for v, m, k in L_ if 5 <= k <= 60][:15]}
            gzj(os.path.join(OUT, "funds", "holders_newest.json.gz"), {"period": per, "before": pp, "cols": ["fund", "shares", "shares the quarter before (null: did not file)", "stocks it holds"], "note": "h: the 15 largest holders; f: the largest among funds that hold 5 to 60 stocks", "x": top})
    for i, (k, u) in enumerate(L):
        try: P, N = f13(need(u, sec=True, timeout=900).content)
        except Exception as e: bad[u.rsplit("/", 1)[-1]] = "%s: %s" % (type(e).__name__, str(e)[:160]); log("  funds", u[-40:], bad[u.rsplit("/", 1)[-1]]); continue
        names.update(N)
        for per, m in P.items():
            if not re.match(r"\d{4}-(03-31|06-30|09-30|12-31)$", per): continue
            q = ALL.setdefault(per, {}); q.update(m) if len(m) >= len(q) else [q.setdefault(c, h) for c, h in m.items()]
        big = sorted(p for p in ALL if len(ALL[p]) > (50 if SMOKE else 1500))
        for p in big[:-1]:                                   # a quarter is closed once the next one is in
            if p not in done: close(p)
        for p in sorted(ALL):
            if p not in big[-3:] and p < (big[-1] if big else "0"): ALL.pop(p)
    big = sorted(p for p in ALL if len(ALL[p]) > (50 if SMOKE else 1500))
    if not big: raise RuntimeError("no full quarter: %s" % bad)
    close(big[-1], True)
    if not SMOKE and not bad: M["funds_files"] = nm
    return {"sets": len(nm), "read": len(L), "bad": bad, "quarters": len([x for x in os.listdir(os.path.join(OUT, "funds")) if x[0] == "2"]), "newest": big[-1], "last": done[big[-1]]}


# ------------------------------------------------------------------------------------------------------------------ short: FINRA short interest, every ticker
FINRA_SI = "https://cdn.finra.org/equity/otcmarket/biweekly/shrt%s.csv"; SIH = ["date", "symbol", "short", "avg_volume", "previous", "split", "class"]


def si_file(day):
    r = get(FINRA_SI % day.strftime("%Y%m%d"), tries=3, timeout=120)
    if r is None or r.status_code != 200 or "|" not in r.text[:600]: return None
    L = r.text.lstrip("\ufeff").splitlines(); h = [x.strip('" ').lower() for x in L[0].split("|")]; g = lambda *k: next((h.index(x) for x in k if x in h), None)
    a, b, c = g("symbolcode"), g("currentshortpositionquantity"), g("averagedailyvolumequantity"); e, f, m, n = g("previousshortpositionquantity"), g("stocksplitflag"), g("marketclasscode"), g("issuename"); out = []; nm = {}
    if None in (a, b, c): raise RuntimeError("columns: %s" % h)
    for x in L[1:]:
        q = [z.strip('" ') for z in x.split("|")]
        if len(q) <= max(a, b, c) or not q[a]: continue
        s, v = num(q[b]), num(q[c]); k = q[m] if m is not None and len(q) > m else ""
        if s is None or (k.upper() in ("OTC", "OTCBB", "U", "S") and (v or 0) < 50000): continue          # an over the counter name nobody trades
        out.append([day.isoformat(), q[a].upper(), int(s), int(v or 0), int(num(q[e]) or 0) if e is not None and len(q) > e else "", q[f] if f is not None and len(q) > f else "", k])
        if n is not None and len(q) > n: nm[q[a].upper()] = q[n][:40]
    return out, nm


def block_short(OUT, PREV, M):
    """settlement dates fall on or just before the 15th and the month's end; the last three reports are read again, as FINRA corrects them"""
    d = os.path.join(PREV, "short"); have = {}; N = {}
    for f in sorted(os.listdir(d)) if os.path.isdir(d) else []:
        if f[:2] == "20":
            for r in rdc(os.path.join(d, f)): have.setdefault(r[0], []).append(r)
        elif f == "names.csv.gz": N = {r[0]: r[1:] for r in rdc(os.path.join(d, f))}
    old = sorted(have)[:-3]; new = 0; y, m = TODAY.year, TODAY.month; miss = []
    while (y, m) >= ((2017, 12) if not SMOKE else (TODAY.year - (TODAY.month < 4), (TODAY.month - 4) % 12 + 1)):
        for base in ((datetime.date(y + (m == 12), m % 12 + 1, 1) - datetime.timedelta(days=1)).day, 15):
            t = datetime.date(y, m, base)
            if t >= TODAY or any(abs((datetime.date.fromisoformat(x) - t).days) <= 5 for x in old): continue
            got = None
            for back in range(6):
                q = t - datetime.timedelta(days=back)
                if q.weekday() > 4: continue
                got = si_file(q); time.sleep(0.25)
                if got: break
            if not got: miss.append(t.isoformat()); continue
            have[q.isoformat()], nm = got; new += 1
            for k, v in nm.items():
                z = N.get(k); N[k] = [v, min(z[1], q.isoformat()), max(z[2], q.isoformat())] if z and z[0][:12] == v[:12] else ([v, q.isoformat(), q.isoformat()] if not z or z[2] < q.isoformat() else z)
        m -= 1
        if not m: y, m = y - 1, 12
    if not have: raise RuntimeError("no short interest file answered")
    Y = collections.defaultdict(list)
    for k in sorted(have): Y[k[:4]] += sorted(have[k], key=lambda r: r[1])
    for k, v in Y.items(): gzc(os.path.join(OUT, "short", k + ".csv.gz"), SIH, v)
    gzc(os.path.join(OUT, "short", "names.csv.gz"), ["symbol", "name", "first", "last"], [[k, *v] for k, v in sorted(N.items())]); L = have[max(have)]
    return {"reports": len(have), "fetched": new, "newest": max(have), "oldest": min(have), "tickers_newest": len(L), "classes": dict(collections.Counter(r[6] for r in L)), "split_flags": dict(collections.Counter(r[5] for r in L)), "no_file": miss[:6]}


BLOCKS = {k[6:]: v for k, v in list(globals().items()) if k.startswith("block_")}; FILES = {"members": ["members.csv.gz", "members_now.csv.gz", "members_changes.csv.gz"], "dead": ["dead", "cusips.csv.gz"], "yahoo_px": ["yahoo_px.json.gz"], "dolt_px": ["gone.json.gz", "alive.json.gz", "splits.csv.gz"], "asfiled": ["asfiled"], "recent": ["recent.json.gz", "ciks.csv.gz"], "estimates": ["estimates"], "funds": ["funds"], "short": ["short"]}


def index(root):
    """files.json: every file's size and hash, so the vault only downloads what changed"""
    F = {}
    for d, _, fs in os.walk(root):
        for f in fs:
            p = os.path.join(d, f); r = os.path.relpath(p, root)
            if r not in ("files.json", "DONE", "log.txt"): F[r] = [os.path.getsize(p), hashlib.sha1(open(p, "rb").read()).hexdigest()]
    json.dump({"at": REP["at"], "files": F}, open(os.path.join(root, "files.json"), "w"), indent=0); print("%d files, %.1f MB" % (len(F), sum(v[0] for v in F.values()) / 1e6))


def main():
    if sys.argv[1] == "--index": return index(sys.argv[2])
    OUT, PREV = sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else "/nonexistent"; os.makedirs(OUT, exist_ok=True)
    try: M = json.load(open(os.path.join(PREV, "manifest.json")))
    except Exception: M = {}
    ask = [b.strip() for b in (os.environ.get("BLOCKS", "").strip() or DEFAULT).split(",") if b.strip()]; REP["asked"] = ask
    if "members" not in ask: [keep(OUT, PREV, f) for f in FILES["members"]]
    if "dead" not in ask: keep(OUT, PREV, "cusips.csv.gz")
    try: last = json.load(open(os.path.join(PREV, "report.json")))["blocks"]
    except Exception: last = {}
    for b, v in last.items():                                 # a run of some blocks keeps the others' last word
        if b not in ask: REP["blocks"][b] = dict(v, of_run=v.get("of_run") or json.load(open(os.path.join(PREV, "report.json"))).get("at"))
    order = [b for b in ("members", "dead", "estimates", "recent", "short", "dolt_px", "asfiled", "funds", "yahoo_px") if b in ask]
    for b in order:
        t = time.time()
        try: REP["blocks"][b] = BLOCKS[b](OUT, PREV, M)
        except Exception as e:
            REP["blocks"][b] = {"error": "%s: %s" % (type(e).__name__, str(e)[:300]), "trace": traceback.format_exc()[-900:]}
            for f in FILES[b]: REP["blocks"][b]["kept_last_run"] = bool(keep(OUT, PREV, f))
        REP["blocks"][b]["seconds"] = round(time.time() - t); log(b, json.dumps({k: v for k, v in REP["blocks"][b].items() if k != "trace"}, default=str)[:700])
        json.dump(M, open(os.path.join(OUT, "manifest.json"), "w"), separators=(",", ":")); json.dump(REP, open(os.path.join(OUT, "report.json"), "w"), indent=1, default=str)
    for b in BLOCKS:
        if b not in ask:
            for f in FILES[b]: keep(OUT, PREV, f)
    M["at"] = REP["at"]; json.dump(M, open(os.path.join(OUT, "manifest.json"), "w"), separators=(",", ":")); REP["minutes"] = round((time.time() - T0) / 60, 1); json.dump(REP, open(os.path.join(OUT, "report.json"), "w"), indent=1, default=str)


if __name__ == "__main__": main()
