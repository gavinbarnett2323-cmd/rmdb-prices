# -*- coding: utf-8 -*-
"""Filed money data job (2026-12-16). Gavin: "yes add that as a job on rmdb".

The rotation studies of 2026-12-13 and 2026-12-15 closed on one finding: prices and volume cannot tell a crowded
group that keeps running from one that is done. This job pulls the money that has to FILE, for the stocks in
relay/filed_universe.txt (the 462 grouped stocks of those studies), so the vault can test it:

  insider   SEC Insider Transactions Data Sets (Forms 3, 4, 5; quarterly zips, 2006 on). Every non derivative
            transaction of an insider of a universe company, summed to one row per filing, trade date, code and side.
  shortvol  FINRA Reg SHO daily short sale volume, the consolidated file (CNMSshvolYYYYMMDD.txt, 2018-08-01 on):
            shares marked short, short exempt and total, off exchange only, per stock per day, plus the all market sum.
  company   SEC EDGAR per company: the filing list (8-K with item codes and the time it was accepted, 10-Q, 10-K,
            offerings, 13D and 13G, 144, tender offers) and XBRL facts (share counts, buybacks, issuance, revenue,
            earnings per share), each fact with the date it was FIRST filed, so a test can use what was known that day.
  earnings  Yahoo's earnings calendar through yfinance: date, estimate, reported, surprise. Best effort.
  shortint  FINRA twice monthly short interest (2021-06 on). OFF unless BLOCKS names it: Gavin has not asked for it.

Output: the folder given as argv[1]. The workflow publishes it to the ORPHAN branch research-filed, folder data/,
never to main. A rerun reuses what the last run left in PREV (argv[2]): finished insider quarters and short volume
days are not downloaded again. A block that fails keeps the last run's files and says so in report.json.

Honest limits: today's universe (survivors and today's group labels). Insider data sets are quarterly, so the newest
quarter is missing until the SEC posts it. Short volume is the off exchange half of the tape and is mostly market
makers. XBRL starts around 2009 to 2011. Nothing here is read by the decision path.
"""
import calendar
import csv
import datetime
import gzip
import hashlib
import io
import json
import os
import re
import shutil
import sys
import threading
import time
import traceback
import zipfile
from concurrent.futures import ThreadPoolExecutor

import requests

csv.field_size_limit(10 ** 9)  # footnote text can be long

HERE = os.path.dirname(os.path.abspath(__file__))
UNIVERSE = os.path.join(HERE, "filed_universe.txt")
CIK_CACHE = os.path.join(HERE, "cik_cache.json")
NOW = datetime.datetime.now(datetime.timezone.utc)
TODAY = NOW.date()
DEFAULT_BLOCKS = "insider,shortvol,company,earnings"
FROM_FILINGS = "2005-01-01"
SHORTVOL_START = datetime.date(2018, 8, 1)
SHORTINT_START = datetime.date(2021, 6, 15)


def _sec_ua():
    """the SEC wants a contact in the User-Agent: the SEC_UA secret, else the UA constant already in fetch_flow.py
    (read as text, never imported), the same rule research_fundamentals.py and research_curated.py follow"""
    ua = os.environ.get("SEC_UA", "").strip()
    if ua:
        return ua, "secret"
    try:
        src = open(os.path.join(HERE, "fetch_flow.py"), encoding="utf-8").read()
        m = re.search(r'^UA\s*=\s*(["\'])(.*?)\1', src, re.M)
        if m:
            return m.group(2), "fetch_flow.py"
    except Exception:
        pass
    return "rmdb-prices research relay", "fallback"


UA_SEC, UA_FROM = _sec_ua()
UA_WEB = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"
S = requests.Session()
REP = {"at": NOW.strftime("%Y-%m-%dT%H:%MZ"), "sec_ua_from": UA_FROM, "blocks": {}}
_lock = threading.Lock()
_last = [0.0]


def log(*a):
    print(*a, flush=True)


def sec(url, timeout=180):
    """SEC fair access: declared user agent, at most about 8 requests a second across all threads"""
    r = None
    for attempt in range(5):
        with _lock:
            wait = 0.125 - (time.time() - _last[0])
            if wait > 0:
                time.sleep(wait)
            _last[0] = time.time()
        try:
            r = S.get(url, headers={"User-Agent": UA_SEC, "Accept-Encoding": "gzip, deflate"}, timeout=timeout)
            if r.status_code in (429, 500, 502, 503):
                time.sleep(4 + 6 * attempt)
                continue
            return r
        except Exception:
            if attempt == 4:
                raise
            time.sleep(3 + 4 * attempt)
    return r


def web(url, timeout=90):
    r = None
    for attempt in range(4):
        try:
            r = S.get(url, headers={"User-Agent": UA_WEB, "Accept-Language": "en-US,en;q=0.9"}, timeout=timeout)
            if r.status_code in (429, 500, 502, 503):
                time.sleep(2 + 4 * attempt)
                continue
            return r
        except Exception:
            if attempt == 3:
                raise
            time.sleep(2 + 3 * attempt)
    return r


def fnum(x):
    try:
        v = float(str(x).replace(",", ""))
        return v if v == v else None
    except Exception:
        return None


def compact(v):
    if v is None:
        return ""
    if abs(v - round(v)) < 1e-9:
        return str(int(round(v)))
    return ("%.4f" % v).rstrip("0").rstrip(".")


_MON = {m.upper(): i for i, m in enumerate(calendar.month_abbr) if m}


def iso(d):
    """'30-JUN-2026' or '2026-06-30' or '20260630' -> '2026-06-30'; anything else -> ''"""
    d = (d or "").strip()
    m = re.match(r"^(\d{1,2})-([A-Za-z]{3})-(\d{4})$", d)
    if m and m.group(2).upper() in _MON:
        return "%s-%02d-%02d" % (m.group(3), _MON[m.group(2).upper()], int(m.group(1)))
    m = re.match(r"^(\d{4})-(\d{2})-(\d{2})", d)
    if m:
        return "%s-%s-%s" % m.groups()
    m = re.match(r"^(\d{4})(\d{2})(\d{2})$", d)
    if m:
        return "%s-%s-%s" % m.groups()
    return ""


def universe():
    out = []
    for ln in open(UNIVERSE, encoding="utf-8"):
        ln = ln.rstrip("\n")
        if not ln.strip() or ln.startswith("#"):
            continue
        p = ln.split("\t")
        out.append((p[0].strip().upper(), p[1].strip() if len(p) > 1 else ""))
    lim = int(os.environ.get("LIMIT", "0") or 0)
    return out[:lim] if lim > 0 else out


def universe_sha(uni):
    return hashlib.sha256("\n".join(t for t, _ in uni).encode()).hexdigest()[:16]


def cik_map(tickers):
    """ticker -> 10 digit CIK string. The SEC list writes BRK-B; the vault writes BRKB or BRK.B."""
    m = {}
    try:
        d = sec("https://www.sec.gov/files/company_tickers.json").json()
        for v in d.values():
            t = str(v.get("ticker", "")).upper()
            c = "%010d" % int(v["cik_str"])
            for k in (t, t.replace("-", ""), t.replace("-", ".")):
                m.setdefault(k, c)
    except Exception as e:
        REP["cik_list_error"] = "%s: %s" % (type(e).__name__, str(e)[:120])
    try:
        for t, c in json.load(open(CIK_CACHE)).items():
            m.setdefault(t.upper(), "%010d" % int(c))
    except Exception:
        pass
    out = {t: m[t] for t in tickers if t in m}
    REP["cik"] = {"asked": len(tickers), "found": len(out), "missing": sorted(set(tickers) - set(out))}
    return out


def gz_write_csv(path, header, rows):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with gzip.open(path, "wt", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


def gz_read_csv(path):
    with gzip.open(path, "rt", newline="", encoding="utf-8") as f:
        rd = csv.reader(f)
        head = next(rd, None)
        return head, list(rd)


def dump_json_gz(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with gzip.open(path, "wt", encoding="utf-8") as f:
        json.dump(obj, f, separators=(",", ":"))


def prev_manifest(PREV):
    try:
        return json.load(open(os.path.join(PREV, "manifest.json")))
    except Exception:
        return {}


# ------------------------------------------------------------------------------------------------ insiders (Forms 3, 4, 5)
INS_HEAD = ["ticker", "accession", "filed", "doc", "owner_cik", "n_owners", "rel", "title", "trans_date", "code", "ad",
            "direct", "shares", "value", "own_after", "plan", "late", "lots"]


def tsv_rows(zf, name):
    cand = [n for n in zf.namelist() if n.upper().endswith(name)]
    if not cand:
        return
    with zf.open(cand[0]) as f:
        rd = csv.DictReader(io.TextIOWrapper(f, encoding="utf-8", errors="replace"), delimiter="\t", quoting=csv.QUOTE_NONE)
        for row in rd:
            yield row


def rel_letters(rel):
    r = (rel or "").lower()
    return "".join(l for l, k in (("D", "director"), ("O", "officer"), ("T", "tenpercent"), ("X", "other")) if k in r)


def insider_quarter(content, by_cik):
    """one quarterly zip -> rows for the universe. One row per filing, trade date, code, side and direct or indirect."""
    zf = zipfile.ZipFile(io.BytesIO(content))
    sub = {}
    for row in tsv_rows(zf, "SUBMISSION.TSV"):
        try:
            c = int(row.get("ISSUERCIK") or 0)
        except ValueError:
            continue
        if c in by_cik:
            doc = (row.get("DOCUMENT_TYPE") or "").strip()
            if doc.startswith("3"):
                continue
            aff = (row.get("AFF10B5ONE") or "").strip().lower()
            sub[row.get("ACCESSION_NUMBER")] = [by_cik[c], iso(row.get("FILING_DATE")), doc, 1 if aff in ("1", "true", "y", "yes") else 0]
    if not sub:
        return [], {"filings": 0}
    owner, nown = {}, {}
    for row in tsv_rows(zf, "REPORTINGOWNER.TSV"):
        a = row.get("ACCESSION_NUMBER")
        if a in sub:
            nown[a] = nown.get(a, 0) + 1
            if a not in owner:
                owner[a] = ((row.get("RPTOWNERCIK") or "").strip().lstrip("0"), rel_letters(row.get("RPTOWNER_RELATIONSHIP")),
                            re.sub(r"\s+", " ", (row.get("RPTOWNER_TITLE") or "")).strip()[:40])
    plan_fn = set()
    for row in tsv_rows(zf, "FOOTNOTES.TSV"):
        a = row.get("ACCESSION_NUMBER")
        if a in sub and a not in plan_fn and re.search(r"10b5\s*-?\s*1", row.get("FOOTNOTE_TXT") or "", re.I):
            plan_fn.add(a)
    agg, order = {}, []
    for row in tsv_rows(zf, "NONDERIV_TRANS.TSV"):
        a = row.get("ACCESSION_NUMBER")
        if a not in sub:
            continue
        code = (row.get("TRANS_CODE") or "").strip().upper()[:1]
        if not code:
            continue
        key = (a, iso(row.get("TRANS_DATE")), code, (row.get("TRANS_ACQUIRED_DISP_CD") or "").strip().upper()[:1],
               (row.get("DIRECT_INDIRECT_OWNERSHIP") or "").strip().upper()[:1])
        sh, px, own = fnum(row.get("TRANS_SHARES")) or 0.0, fnum(row.get("TRANS_PRICEPERSHARE")), fnum(row.get("SHRS_OWND_FOLWNG_TRANS"))
        late = 1 if (row.get("TRANS_TIMELINESS") or "").strip().upper() == "L" else 0
        g = agg.get(key)
        if g is None:
            g = agg[key] = [0.0, 0.0, None, 0, 0]
            order.append(key)
        g[0] += sh
        if px is not None and 0 < px < 1e6:
            g[1] += sh * px
        if own is not None:
            g[2] = own
        g[3] = max(g[3], late)
        g[4] += 1
    rows = []
    for key in order:
        a, td, code, ad, di = key
        t, fd, doc, aff = sub[a]
        oc, rel, title = owner.get(a, ("", "", ""))
        sh, val, own, late, lots = agg[key]
        rows.append([t, a, fd, doc, oc, nown.get(a, 0), rel, title, td, code, ad, di, compact(sh), compact(round(val, 0)), compact(own),
                     1 if (aff or a in plan_fn) else 0, late, lots])
    rows.sort(key=lambda r: (r[2], r[0], r[1]))
    return rows, {"filings": len(sub), "rows": len(rows), "plan_filings": sum(1 for a in sub if sub[a][3] or a in plan_fn)}


def block_insider(OUT, PREV, uni, ciks):
    by_cik = {int(c): t for t, c in ciks.items()}
    links = []
    for page in ("https://www.sec.gov/data-research/sec-markets-data/insider-transactions-data-sets", "https://www.sec.gov/dera/data/form-345"):
        try:
            r = sec(page)
            found = re.findall(r'href="([^"]*_form345\.zip)"', r.text)
            log("  insider page", page.rsplit("/", 1)[-1], r.status_code, len(found))
            links += found
        except Exception as e:
            log("  insider page failed", type(e).__name__, str(e)[:100])
    links = sorted(set(("https://www.sec.gov" + u) if u.startswith("/") else u for u in links), key=lambda u: u.rsplit("/", 1)[-1])
    built = False
    if not links:
        links = ["https://www.sec.gov/files/structureddata/data/insider-transactions-data-sets/%dq%d_form345.zip" % (y, q)
                 for y in range(2006, TODAY.year + 1) for q in (1, 2, 3, 4)]
        built = True
    man = prev_manifest(PREV)
    same_uni = man.get("universe_sha") == universe_sha(uni)
    names = [u.rsplit("/", 1)[-1].replace("_form345.zip", "") for u in links]
    fresh = set(names[-2:])  # the SEC can repost the newest quarters
    done, errs, reused, total = {}, {}, 0, 0
    for u, q in zip(links, names):
        dst = os.path.join(OUT, "insider", q + ".csv.gz")
        src = os.path.join(PREV, "insider", q + ".csv.gz")
        if same_uni and q not in fresh and os.path.exists(src) and q in (man.get("insider_quarters") or {}):
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            shutil.copyfile(src, dst)
            done[q] = man["insider_quarters"][q]
            reused += 1
            total += done[q].get("rows", 0)
            continue
        try:
            r = sec(u, timeout=600)
            if not r.ok:
                if not built:
                    errs[q] = r.status_code
                log("  insider", q, r.status_code)
                continue
            rows, st = insider_quarter(r.content, by_cik)
            gz_write_csv(dst, INS_HEAD, rows)
            done[q] = st
            total += st.get("rows", 0)
            log("  insider", q, st)
        except Exception as e:
            errs[q] = "%s: %s" % (type(e).__name__, str(e)[:160])
            log("  insider", q, "ERROR", errs[q])
            if os.path.exists(src):
                os.makedirs(os.path.dirname(dst), exist_ok=True)
                shutil.copyfile(src, dst)
    REP["manifest"]["insider_quarters"] = done
    return {"quarters": len(done), "reused": reused, "rows": total, "first": names[0] if names else None, "last": names[-1] if names else None,
            "links_built": built, "errors": errs}


# ------------------------------------------------------------------------------------------- short sale volume (FINRA daily)
def shortvol_day(d, want):
    url = "https://cdn.finra.org/equity/regsho/daily/CNMSshvol%s.txt" % d.strftime("%Y%m%d")
    r = web(url, timeout=90)
    if r is None or r.status_code != 200:
        return d, None, (r.status_code if r is not None else "none")
    lines = r.text.splitlines()
    if not lines:
        return d, None, "empty"
    head = [h.strip().lower() for h in lines[0].split("|")]
    try:
        i_sym, i_s, i_t = head.index("symbol"), head.index("shortvolume"), head.index("totalvolume")
    except ValueError:
        return d, None, "header: " + lines[0][:80]
    i_e = head.index("shortexemptvolume") if "shortexemptvolume" in head else None
    rows, ms, me, mt, n = {}, 0.0, 0.0, 0.0, 0
    for ln in lines[1:]:
        p = ln.split("|")
        if len(p) <= max(i_sym, i_s, i_t):
            continue
        s, t = fnum(p[i_s]), fnum(p[i_t])
        if s is None or t is None:
            continue
        e = (fnum(p[i_e]) or 0.0) if i_e is not None and len(p) > i_e else 0.0
        ms += s
        me += e
        mt += t
        n += 1
        if p[i_sym] in want:
            rows[p[i_sym]] = (s, e, t)
    return d, (rows, ms, me, mt, n), 200


def block_shortvol(OUT, PREV, uni, ciks):
    want = set(t for t, _ in uni)
    man = prev_manifest(PREV)
    same_uni = man.get("universe_sha") == universe_sha(uni)
    old_rows, old_mkt = {}, {}
    if same_uni and os.path.isdir(os.path.join(PREV, "shortvol")):
        try:
            _, m = gz_read_csv(os.path.join(PREV, "shortvol", "market.csv.gz"))
            old_mkt = {r[0]: r for r in m}
            for fn in sorted(os.listdir(os.path.join(PREV, "shortvol"))):
                if re.match(r"^\d{4}\.csv\.gz$", fn):
                    _, rr = gz_read_csv(os.path.join(PREV, "shortvol", fn))
                    for r in rr:
                        old_rows.setdefault(r[0], []).append(r)
        except Exception as e:
            log("  shortvol: last run unreadable, starting over:", type(e).__name__, str(e)[:100])
            old_rows, old_mkt = {}, {}
    known = sorted(old_mkt)
    redo_from = (datetime.date.fromisoformat(known[-1]) - datetime.timedelta(days=7)) if known else SHORTVOL_START
    absent_old = set(man.get("shortvol_absent") or [])
    days, d = [], SHORTVOL_START
    while d <= TODAY:
        if d.weekday() < 5:
            k = d.isoformat()
            if d >= redo_from or (k not in old_mkt and not (k in absent_old and (TODAY - d).days > 14)):
                days.append(d)
        d += datetime.timedelta(days=1)
    log("  shortvol: days to fetch", len(days), "kept from last run", len(known))
    got, absent, errs = {}, set(absent_old), {}
    with ThreadPoolExecutor(max_workers=6) as ex:
        for i, (dd, res, st) in enumerate(ex.map(lambda x: shortvol_day(x, want), days)):
            k = dd.isoformat()
            if res is None:
                if st in (403, 404):
                    absent.add(k)
                else:
                    errs[k] = st
            else:
                got[k] = res
                absent.discard(k)
            if i % 250 == 0:
                log("  shortvol", k, "ok" if res else st, len(got))
    rows_by_year, mkt = {}, {}
    for k, r in old_mkt.items():
        if k not in got:
            mkt[k] = r
            for x in old_rows.get(k, []):
                rows_by_year.setdefault(k[:4], []).append(x)
    for k, (rows, ms, me, mt, n) in got.items():
        mkt[k] = [k, compact(ms), compact(me), compact(mt), n]
        for t, (s, e, tt) in rows.items():
            rows_by_year.setdefault(k[:4], []).append([k, t, compact(s), compact(e), compact(tt)])
    for y, rr in rows_by_year.items():
        rr.sort(key=lambda r: (r[0], r[1]))
        gz_write_csv(os.path.join(OUT, "shortvol", y + ".csv.gz"), ["date", "ticker", "short", "exempt", "total"], rr)
    gz_write_csv(os.path.join(OUT, "shortvol", "market.csv.gz"), ["date", "short", "exempt", "total", "symbols"], [mkt[k] for k in sorted(mkt)])
    REP["manifest"]["shortvol_absent"] = sorted(absent)
    ks = sorted(mkt)
    return {"days": len(ks), "first": ks[0] if ks else None, "last": ks[-1] if ks else None, "fetched": len(got), "no_file": len(absent),
            "rows": sum(len(v) for v in rows_by_year.values()), "errors": dict(list(errs.items())[:20]), "n_errors": len(errs)}


# ---------------------------------------------------------------------------------- short interest (FINRA twice monthly; OFF)
def block_shortint(OUT, PREV, uni, ciks):
    want = set(t for t, _ in uni)
    cands, y, m = [], SHORTINT_START.year, SHORTINT_START.month
    while (y, m) <= (TODAY.year, TODAY.month):
        for day in (15, calendar.monthrange(y, m)[1]):
            cands.append(datetime.date(y, m, day))
        m += 1
        if m == 13:
            y, m = y + 1, 1
    rows, hit, miss, header = [], 0, [], None
    for c in cands:
        if c > TODAY:
            continue
        ok = False
        for back in range(0, 5):
            d = c - datetime.timedelta(days=back)
            if d.weekday() >= 5:
                continue
            r = web("https://cdn.finra.org/equity/otcmarket/biweekly/shrt%s.csv" % d.strftime("%Y%m%d"), timeout=120)
            if r is None or r.status_code != 200:
                continue
            lines = [ln for ln in r.text.lstrip("﻿").splitlines() if ln.strip()]
            if not lines:
                continue
            delim = "|" if "|" in lines[0] else ("\t" if "\t" in lines[0] else ",")
            hl = [h.strip().strip('"').lower().replace(" ", "").replace("_", "") for h in lines[0].split(delim)]
            header = header or lines[0][:300]

            def col(*names):
                for nm in names:
                    if nm in hl:
                        return hl.index(nm)
                return None
            i_sym, i_cur = col("symbolcode", "symbol"), col("currentshortpositionquantity", "currentshort")
            i_avg, i_dtc, i_prev = col("averagedailyvolumequantity"), col("daystocoverquantity", "daystocover"), col("previousshortpositionquantity")
            if i_sym is None or i_cur is None:
                continue
            for ln in lines[1:]:
                p = [x.strip().strip('"') for x in ln.split(delim)]
                if len(p) > max(i_sym, i_cur) and p[i_sym].upper() in want:
                    g = lambda i: compact(fnum(p[i])) if i is not None and len(p) > i else ""
                    rows.append([d.isoformat(), p[i_sym].upper(), g(i_cur), g(i_prev), g(i_avg), g(i_dtc)])
            hit += 1
            ok = True
            break
        if not ok:
            miss.append(c.isoformat())
    rows.sort()
    gz_write_csv(os.path.join(OUT, "shortint.csv.gz"), ["settle", "ticker", "short", "prev_short", "avg_vol", "days_to_cover"], rows)
    return {"files": hit, "rows": len(rows), "missed": miss[-12:], "n_missed": len(miss), "header": header}


# ------------------------------------------------------------------------------------------- company filings and XBRL facts
FORMS = {"8-K", "8-K/A", "10-Q", "10-Q/A", "10-K", "10-K/A", "10-K405", "20-F", "40-F", "6-K", "NT 10-Q", "NT 10-K",
         "S-1", "S-1/A", "S-3", "S-3/A", "S-3ASR", "S-4", "424B1", "424B3", "424B4", "424B5", "424B7",
         "SC 13D", "SC 13D/A", "SC 13G", "SC 13G/A", "SCHEDULE 13D", "SCHEDULE 13D/A", "SCHEDULE 13G", "SCHEDULE 13G/A",
         "SC TO-I", "SC TO-I/A", "SC TO-T", "144", "144/A", "DEFM14A", "425", "25", "15-12B"}
FACTS = {
    "dei": ["EntityCommonStockSharesOutstanding", "EntityPublicFloat"],
    "us-gaap": [
        "CommonStockSharesOutstanding", "CommonStockSharesIssued", "WeightedAverageNumberOfSharesOutstandingBasic",
        "WeightedAverageNumberOfDilutedSharesOutstanding", "StockIssuedDuringPeriodSharesNewIssues", "StockRepurchasedDuringPeriodShares",
        "TreasuryStockSharesAcquired", "PaymentsForRepurchaseOfCommonStock", "ProceedsFromIssuanceOfCommonStock",
        "ProceedsFromIssuanceOrSaleOfEquity", "ShareBasedCompensation", "PaymentsOfDividendsCommonStock", "PaymentsOfDividends",
        "NetCashProvidedByUsedInOperatingActivities", "PaymentsToAcquirePropertyPlantAndEquipment",
        "Revenues", "RevenueFromContractWithCustomerExcludingAssessedTax", "RevenueFromContractWithCustomerIncludingAssessedTax",
        "SalesRevenueNet", "SalesRevenueGoodsNet", "RevenuesNetOfInterestExpense", "InterestAndDividendIncomeOperating",
        "NetIncomeLoss", "EarningsPerShareDiluted", "EarningsPerShareBasic", "OperatingIncomeLoss", "GrossProfit",
        "StockholdersEquity", "Assets"],
    "ifrs-full": ["Revenue", "ProfitLoss", "ProfitLossAttributableToOwnersOfParent", "DilutedEarningsLossPerShare", "BasicEarningsLossPerShare",
                  "WeightedAverageShares", "AdjustedWeightedAverageShares", "NumberOfSharesOutstanding", "NumberOfSharesIssued", "Equity"],
}
FACT_FORMS = ("10-Q", "10-K", "20-F", "40-F", "6-K")


def filings_for(cik):
    r = sec("https://data.sec.gov/submissions/CIK%s.json" % cik)
    if r is None or r.status_code != 200:
        return None, None, []
    base = r.json()
    rows = []

    def take(b):
        forms, dates, items, acc = b.get("form") or [], b.get("filingDate") or [], b.get("items") or [], b.get("acceptanceDateTime") or []
        for i, f in enumerate(forms):
            if f in FORMS and i < len(dates) and dates[i] >= FROM_FILINGS:
                a = acc[i] if i < len(acc) else ""
                rows.append([dates[i], f, (items[i] if i < len(items) else "") or "", a[11:16] if len(a) >= 16 else ""])

    fl = base.get("filings") or {}
    take(fl.get("recent") or {})
    for f in (fl.get("files") or []):
        if str(f.get("filingTo", "9999")) < FROM_FILINGS:
            continue
        m = sec("https://data.sec.gov/submissions/%s" % f["name"])
        if m is not None and m.status_code == 200:
            take(m.json())
    rows.sort()
    return base.get("name"), (base.get("sicDescription") or ""), rows


def facts_for(cik):
    r = sec("https://data.sec.gov/api/xbrl/companyfacts/CIK%s.json" % cik)
    if r is None or r.status_code != 200:
        return {}
    allf = r.json().get("facts") or {}
    out = {}
    for tax, concepts in FACTS.items():
        node_t = allf.get(tax) or {}
        for concept in concepts:
            units = (node_t.get(concept) or {}).get("units") or {}
            if not units:
                continue
            unit = max(units, key=lambda u: len(units[u]))
            by = {}
            for e in units[unit]:
                form = e.get("form") or ""
                if not form.startswith(FACT_FORMS):
                    continue
                en, filed = e.get("end"), e.get("filed")
                if not (en and filed):
                    continue
                key = (e.get("start") or "", en)
                cur, val = by.get(key), e.get("val")
                if cur is None:
                    by[key] = {"f": (filed, val, form, e.get("fp") or ""), "l": (filed, val)}
                else:
                    if filed < cur["f"][0]:
                        cur["f"] = (filed, val, form, e.get("fp") or "")
                    if filed >= cur["l"][0]:
                        cur["l"] = (filed, val)
            rows = [[s, en, v["f"][1], v["f"][0], v["l"][1], v["f"][2], v["f"][3]] for (s, en), v in by.items()]
            rows.sort(key=lambda x: (x[1], x[0]))
            if rows:
                out[("" if tax == "us-gaap" else tax + ":") + concept] = {"u": unit, "r": rows}
    return out


def block_company(OUT, PREV, uni, ciks):
    res, errs = {}, {}

    def one(t):
        c = ciks.get(t)
        if not c:
            return t, {"status": "no cik"}
        try:
            name, sic, fil = filings_for(c)
            fa = facts_for(c)
            return t, {"cik": c, "name": name, "sic": sic, "filings": fil, "facts": fa, "status": "ok" if (fil or fa) else "empty"}
        except Exception as e:
            return t, {"cik": c, "status": "error: %s: %s" % (type(e).__name__, str(e)[:140])}

    tick = [t for t, _ in uni]
    with ThreadPoolExecutor(max_workers=4) as ex:
        for i, (t, d) in enumerate(ex.map(one, tick)):
            res[t] = d
            if d.get("status", "").startswith("error"):
                errs[t] = d["status"]
            if i % 40 == 0:
                log("  company", i, t, d.get("status"), len(d.get("filings") or []), len(d.get("facts") or {}))
    filings = {t: {"cik": d.get("cik"), "name": d.get("name"), "sic": d.get("sic"), "rows": d.get("filings") or []} for t, d in res.items() if d.get("cik")}
    facts = {t: d.get("facts") or {} for t, d in res.items() if d.get("facts")}
    dump_json_gz(os.path.join(OUT, "filings.json.gz"), {"as_of": REP["at"], "cols": ["date", "form", "items", "accepted_hhmm"], "tickers": filings})
    dump_json_gz(os.path.join(OUT, "facts.json.gz"), {"as_of": REP["at"], "cols": ["start", "end", "val_first", "filed_first", "val_last", "form", "fp"], "tickers": facts})
    st = {}
    for d in res.values():
        k = d.get("status", "?").split(":")[0]
        st[k] = st.get(k, 0) + 1
    return {"status": st, "with_filings": sum(1 for v in filings.values() if v["rows"]), "with_facts": len(facts),
            "filing_rows": sum(len(v["rows"]) for v in filings.values()),
            "share_tag": sum(1 for v in facts.values() if "dei:EntityCommonStockSharesOutstanding" in v),
            "diluted_tag": sum(1 for v in facts.values() if "WeightedAverageNumberOfDilutedSharesOutstanding" in v),
            "errors": dict(list(errs.items())[:20]), "n_errors": len(errs)}


# ---------------------------------------------------------------------------------------- earnings calendar (Yahoo, best effort)
def block_earnings(OUT, PREV, uni, ciks):
    import yfinance as yf
    out, errs, streak = {}, {}, 0
    for i, (t, _) in enumerate(uni):
        try:
            df = yf.Ticker(t).get_earnings_dates(limit=100)
            rows = []
            if df is not None and len(df):
                cols = {str(c).lower().replace(" ", "").replace("(%)", ""): c for c in df.columns}
                ce, cr, cs = cols.get("epsestimate"), cols.get("reportedeps"), cols.get("surprise")
                for idx, r in df.iterrows():
                    try:
                        ts = idx.tz_convert("America/New_York")
                        stamp = ts.strftime("%Y-%m-%d %H:%M")
                    except Exception:
                        stamp = str(idx)[:16]
                    rows.append([stamp, fnum(r[ce]) if ce else None, fnum(r[cr]) if cr else None, fnum(r[cs]) if cs else None])
                rows.sort(key=lambda x: x[0])
            if rows:
                out[t] = rows
                streak = 0
            else:
                errs[t] = "no rows"
                streak += 1
        except Exception as e:
            errs[t] = "%s: %s" % (type(e).__name__, str(e)[:100])
            streak += 1
        if i % 40 == 0:
            log("  earnings", i, t, len(out.get(t, [])), errs.get(t, ""))
        if streak >= 25:
            log("  earnings: 25 misses in a row, Yahoo is refusing the runner; stopping this block")
            REP["earnings_stopped_at"] = t
            break
        time.sleep(0.35)
    if len(out) < max(5, int(0.25 * len(uni))) and os.path.exists(os.path.join(PREV, "earnings_yf.json.gz")):
        shutil.copyfile(os.path.join(PREV, "earnings_yf.json.gz"), os.path.join(OUT, "earnings_yf.json.gz"))
        return {"tickers": len(out), "kept_last_run": True, "errors": dict(list(errs.items())[:12]), "n_errors": len(errs)}
    dump_json_gz(os.path.join(OUT, "earnings_yf.json.gz"), {"as_of": REP["at"], "cols": ["when_new_york", "eps_estimate", "eps_reported", "surprise_pct"], "tickers": out})
    with_est = sum(1 for v in out.values() if any(r[1] is not None for r in v))
    return {"tickers": len(out), "rows": sum(len(v) for v in out.values()), "with_estimates": with_est,
            "earliest": min((v[0][0] for v in out.values()), default=None), "errors": dict(list(errs.items())[:12]), "n_errors": len(errs)}


BLOCKS = {"insider": block_insider, "shortvol": block_shortvol, "company": block_company, "earnings": block_earnings, "shortint": block_shortint}


def main():
    OUT = sys.argv[1] if len(sys.argv) > 1 else os.path.join(HERE, "research", "filed")
    PREV = sys.argv[2] if len(sys.argv) > 2 else os.path.join(OUT, "_none")
    os.makedirs(OUT, exist_ok=True)
    uni = universe()
    want = [b.strip() for b in (os.environ.get("BLOCKS", "").strip() or DEFAULT_BLOCKS).split(",") if b.strip()]
    REP["universe"] = len(uni)
    REP["asked"] = want
    REP["manifest"] = dict(prev_manifest(PREV))
    log("filed money job:", len(uni), "tickers, blocks", want, "sec ua from", UA_FROM)
    ciks = cik_map([t for t, _ in uni]) if any(b in want for b in ("insider", "company")) else {}
    secs = {}
    for b in want:
        fn = BLOCKS.get(b)
        if fn is None:
            REP["blocks"][b] = {"error": "no such block"}
            continue
        t0 = time.time()
        try:
            REP["blocks"][b] = fn(OUT, PREV, uni, ciks)
        except Exception as e:
            REP["blocks"][b] = {"error": "%s: %s" % (type(e).__name__, str(e)[:200]), "trace": traceback.format_exc()[-1200:], "kept_last_run": True}
        secs[b] = round(time.time() - t0)
        log(b, "done in", secs[b], "s:", json.dumps({k: v for k, v in REP["blocks"][b].items() if k != "trace"}, default=str)[:900])
    REP["seconds"] = secs
    REP["manifest"]["universe_sha"] = universe_sha(uni)
    REP["manifest"]["at"] = REP["at"]
    man = REP.pop("manifest")
    json.dump(man, open(os.path.join(OUT, "manifest.json"), "w"), separators=(",", ":"))
    json.dump(REP, open(os.path.join(OUT, "report.json"), "w"), indent=1, default=str)
    shutil.copyfile(UNIVERSE, os.path.join(OUT, "universe.txt"))
    log("report:", json.dumps({k: v for k, v in REP.items() if k != "blocks"}, default=str)[:1500])


if __name__ == "__main__":
    main()
