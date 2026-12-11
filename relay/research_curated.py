#!/usr/bin/env python3
"""research_curated.py (2026-12-10): company data for the curated ticker stress study, round two.

Gavin, 2026-12-10 22:15 PT: "using any data you can imagine, we can add data to the vault always". Round one
(Investing/Studies/Curated Ticker Stress Study (2026-12-10).md in the vault) found that a stock's own stress built only from
prices and macro series mostly measures the market again. This job pulls the data that is the company's own: freight volumes
for a railroad, NICS checks for a gun maker, cocoa for a chocolate maker, urea and the Europe-US gas spread for a fertilizer
maker, bank deposits and delinquencies for a bank, insider buying from SEC Form 4 for every name, and the peers the chart data
lacks. Public sources only, no keys; the vault and Claude's sandbox cannot reach them, so it runs on GitHub's runner.

Writes into OUT (published by the workflow to the orphan branch research-curated, folder round2/):
  fred.json.gz       {id: {"d": [...], "v": [...]}}           FRED public csv endpoint
  yf.json.gz         {sym: {"d", "c", "ac", "v"}}             Yahoo daily history, period max
  worldbank.json.gz  {"columns": [...], "units": [...], "rows": [[YYYY-MM, ...], ...]}   World Bank pink sheet, monthly
  nics_pages.json.gz {"pdf_url": ..., "pages": [text, ...]}   FBI NICS month/year by state/type, raw page text
  nics_totals.json.gz{"pdf_url": ..., "pages": [text, ...]}   FBI NICS month/year totals, raw page text
  insider.json.gz    {ticker: [[trans_date, filing_date, code, shares, price, relationship, title], ...]}  SEC Form 4 data sets, codes P and S
  fed_g17_*.txt.gz, fed_ddp_*.zip.gz, census_*.json.gz, bts_mts.csv.gz, bea_nipa_q.txt.gz, bls.json.gz
                     the industry series at their own sources (FRED does not answer GitHub's runners), saved raw
  report.json        what came back, what failed and why (a failure is named, never filled in)
Nothing on the decision path reads any of it."""
import csv
import datetime
import gzip
import io
import json
import math
import os
import re
import sys
import time
import traceback
import zipfile

import requests

def _sec_ua():
    """the SEC wants a contact in the User-Agent: the SEC_UA secret, else the UA constant in fetch_flow.py (read as text, never
    imported), the same rule research_fundamentals.py follows"""
    ua = os.environ.get("SEC_UA", "").strip()
    if ua:
        return ua
    try:
        src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "fetch_flow.py"), encoding="utf-8").read()
        m = re.search(r'^UA\s*=\s*(["\'])(.*?)\1', src, re.M)
        if m:
            return m.group(2)
    except Exception:
        pass
    return "rmdb-prices research relay"


UA_SEC = _sec_ua()
UA_WEB = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"
S = requests.Session()
REP = {"at": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%MZ")}
HERE = os.path.dirname(os.path.abspath(__file__))

FRED = [
    # freight and the industrial cycle (UNP, IEX, ITW)
    "RAILFRTCARLOADSD11", "RAILFRTINTERMODALD11", "TRUCKD11", "TSIFRGHT", "INDPRO", "IPMAN", "TCU", "NEWORDER", "DGORDER",
    "AMTMNO", "HOUST", "PERMIT", "TLNRESCONS", "TOTALSA", "DAUPSA", "IPG3361T3S",
    # aerospace and defense (RTX)
    "AIRRPMTSID11", "LOADFACTOR", "DJFUELUSGULF", "ADEFNO", "ANAPNO", "FDEFX",
    # firearms demand and the consumer (RGR)
    "UMCSENT", "RSSGHBMS", "RSXFS",
    # banks (FITB)
    "DPSACBW027SBOG", "DPSSCBW027SBOG", "DPSLCBW027SBOG", "DRALACBS", "CORALACBS", "DRTSCILM", "DRTSCIS", "DRCRELEXFACBS",
    "BAMLC0A4CBBB", "TOTCI", "REALLN",
    # software (CRM)
    "USINFO", "CES6054150001", "B985RC1Q027SBEA", "Y033RC1Q027SBEA", "NASDAQCOM",
    # chips and autos (ON)
    "IPG3344S", "A34SNO",
    # chocolate and food (HSY)
    "PCOCOUSDM", "PSUGAISAUSDM", "PCU311351311351", "CPIUFDSL",
    # nitrogen fertilizer (CF)
    "PNGASEUUSDM", "PNGASUSUSDM", "DHHNGSP", "PCU325311325311", "PCU325312325312", "PMAIZMTUSDM", "PWHEAMTUSDM",
    # the round one macro drivers, refreshed to today
    "BAMLH0A0HYM2", "STLFSI4", "DGS2", "DGS10", "DFII10", "T10Y2Y", "ICSA", "DTWEXBGS", "DCOILWTICO", "VIXCLS", "NFCI",
]
YF = [
    # futures and long index histories
    "CC=F", "SB=F", "KC=F", "NG=F", "TTF=F", "ZC=F", "ZW=F", "ZS=F", "HO=F", "CL=F", "RB=F", "HG=F",
    "^SOX", "^DJT", "^BKX", "DX-Y.NYB", "^NDX",
    # peers the chart data lacks
    "CSX", "CP", "CNI", "BA", "DAL", "UAL", "AAL", "ALK", "SWBI", "OLN", "AOUT", "TXN", "ADI", "MCHP", "NXPI", "STM", "WOLF",
    "IFNNY", "MDLZ", "CPB", "SJM", "MKC", "KDP", "YARIY", "LXU", "IPI", "UAN", "CMA", "ZION", "CFG", "SAP", "TEAM", "HUBS",
    "LLY", "NVO", "F", "TM",
]


def num(x, nd=6):
    try:
        x = float(x)
    except Exception:
        return None
    return round(x, nd) if math.isfinite(x) else None


def web(url, timeout=90, **kw):
    h = {"User-Agent": UA_WEB, "Accept-Language": "en-US,en;q=0.9"}
    h.update(kw.pop("headers", {}))
    return S.get(url, headers=h, timeout=timeout, **kw)


_last = [0.0]


def sec(url, timeout=120, stream=False):
    """SEC fair access: declared user agent, at most about 8 requests a second"""
    wait = 0.13 - (time.time() - _last[0])
    if wait > 0:
        time.sleep(wait)
    _last[0] = time.time()
    h = {"User-Agent": UA_SEC, "Accept-Encoding": "gzip, deflate"}
    r = None
    for attempt in range(4):
        try:
            r = S.get(url, headers=h, timeout=timeout, stream=stream)
            if r.status_code in (429, 503):
                time.sleep(3 + 5 * attempt)
                continue
            return r
        except Exception:
            if attempt == 3:
                raise
            time.sleep(3 + 3 * attempt)
    return r


def dump(OUT, name, obj):
    with gzip.open(os.path.join(OUT, name), "wt") as f:
        json.dump(obj, f, separators=(",", ":"))


# ------------------------------------------------------------------------------------------------------------------- FRED
def _parse_csv_text(text):
    rows = list(csv.reader(io.StringIO(text)))
    d, v = [], []
    for row in rows[1:]:
        if len(row) >= 2 and re.match(r"\d{4}-\d{2}-\d{2}", row[0]):
            x = num(row[-1])
            if x is not None:
                d.append(row[0][:10]); v.append(x)
    return d, v


def fred_one(sid, timeout=8):
    """FRED's public csv endpoint, then the legacy text endpoint, then ALFRED's csv; short timeouts so a slow or blocked
    host cannot hold the whole job (run 1 spent half an hour inside this block without finishing)"""
    hdr = {"Accept": "text/csv,text/plain,*/*;q=0.8", "Referer": "https://fred.stlouisfed.org/"}
    errs = []
    for attempt in range(1):
        try:
            r = web("https://fred.stlouisfed.org/graph/fredgraph.csv?id=%s" % sid, headers=hdr, timeout=timeout)
            if r.ok and "," in r.text[:200]:
                d, v = _parse_csv_text(r.text)
                if len(d) > 5:
                    return {"d": d, "v": v}, None
            errs.append("fredgraph %s %d" % (r.status_code, len(r.content)))
        except Exception as e:
            errs.append("fredgraph %s: %s" % (type(e).__name__, str(e)[:80]))
        time.sleep(1 + attempt)
    try:
        r = web("https://fred.stlouisfed.org/data/%s.txt" % sid, timeout=timeout)
        d, v = [], []
        for line in r.text.splitlines():
            m = re.match(r"(\d{4}-\d{2}-\d{2})\s+(-?[\d.]+)", line)
            if m:
                d.append(m.group(1)); v.append(float(m.group(2)))
        if len(d) > 5:
            return {"d": d, "v": v}, None
        errs.append("legacy %s %d" % (r.status_code, len(d)))
    except Exception as e:
        errs.append("legacy %s" % type(e).__name__)
    try:
        r = web("https://alfred.stlouisfed.org/graph/alfredgraph.csv?id=%s" % sid, headers=hdr, timeout=timeout)
        if r.ok and "," in r.text[:200]:
            d, v = _parse_csv_text(r.text)
            if len(d) > 5:
                return {"d": d, "v": v}, None
        errs.append("alfred %s %d" % (r.status_code, len(r.content)))
    except Exception as e:
        errs.append("alfred %s" % type(e).__name__)
    return None, "; ".join(errs)


def block_fred(OUT, budget=20):
    out, errs, t0 = {}, {}, time.time()
    for sid in FRED:
        if time.time() - t0 > budget:
            errs[sid] = "skipped: the FRED block's %d second budget ran out" % budget
            continue
        rec, err = fred_one(sid)
        if rec:
            out[sid] = rec
            print("  fred %s ok %s..%s %d" % (sid, rec["d"][0], rec["d"][-1], len(rec["d"])), flush=True)
        else:
            errs[sid] = err
            print("  fred %s FAILED %s" % (sid, err), flush=True)
        time.sleep(0.5)
    dump(OUT, "fred.json.gz", out)
    REP["fred"] = {"ok": {k: [v["d"][0], v["d"][-1], len(v["d"])] for k, v in out.items()}, "errors": errs}


# ------------------------------------------------------------------------------------------------------------------ Yahoo
def block_yf(OUT):
    import pandas as pd
    import yfinance as yf
    out, errs = {}, {}
    for sym in YF:
        df = None
        for attempt in range(3):
            try:
                df = yf.Ticker(sym).history(period="max", interval="1d", auto_adjust=False, actions=False)
                if df is not None and len(df):
                    break
            except Exception as e:
                errs[sym] = "%s: %s" % (type(e).__name__, str(e)[:120])
            time.sleep(1 + 2 * attempt)
        if df is None or not len(df):
            errs.setdefault(sym, "no data")
            continue
        df = df.dropna(subset=["Close"])
        idx = [d.strftime("%Y-%m-%d") for d in pd.DatetimeIndex(df.index).tz_localize(None)]
        out[sym] = {"d": idx, "c": [num(x) for x in df["Close"]], "ac": [num(x) for x in df.get("Adj Close", df["Close"])],
                    "v": [num(x, 0) for x in df["Volume"]]}
        errs.pop(sym, None)
        print("  yf %s %s..%s %d" % (sym, idx[0], idx[-1], len(idx)), flush=True)
        time.sleep(0.5)
    dump(OUT, "yf.json.gz", out)
    REP["yf"] = {"ok": {k: [v["d"][0], v["d"][-1], len(v["d"])] for k, v in out.items()}, "errors": errs}


# ---------------------------------------------------------------------------------------------------- World Bank pink sheet
def block_worldbank(OUT):
    import pandas as pd
    links = ["https://thedocs.worldbank.org/en/doc/74e8be41ceb20fa0da750cda2f6b9e4e-0050012026/related/CMO-Historical-Data-Monthly.xlsx",
             "https://thedocs.worldbank.org/en/doc/5d903e848db1d1b83e0ec8f744e55570-0350012021/related/CMO-Historical-Data-Monthly.xlsx"]
    for page in ("https://www.worldbank.org/en/research/commodity-markets",):
        try:
            r = web(page)
            links += re.findall(r'href="([^"]*CMO-Historical-Data-Monthly\.xlsx)"', r.text)
        except Exception as e:
            REP.setdefault("worldbank_page", []).append("%s: %s" % (type(e).__name__, str(e)[:100]))
    links = list(dict.fromkeys(("https:" + u if u.startswith("//") else u) for u in links))
    REP["worldbank_links"] = links[:4]
    for u in links:
        try:
            r = web(u)
            if not (r.ok and len(r.content) > 100000):
                REP.setdefault("worldbank_tries", []).append([u, r.status_code, len(r.content)])
                continue
            with open(os.path.join(OUT, "CMO-Historical-Data-Monthly.xlsx"), "wb") as f:
                f.write(r.content)
            x = pd.read_excel(io.BytesIO(r.content), sheet_name="Monthly Prices", header=None)
            head = None
            for i in range(min(15, len(x))):
                row = [str(c) for c in x.iloc[i].tolist()]
                if any("Urea" in c for c in row) or any("Cocoa" in c for c in row):
                    head = i
                    break
            if head is None:
                REP["worldbank"] = "no header row with Urea or Cocoa"
                continue
            cols = [str(c).strip() for c in x.iloc[head].tolist()]
            units = [str(c).strip() for c in x.iloc[head + 1].tolist()]
            rows = []
            for i in range(head + 2, len(x)):
                k = str(x.iat[i, 0]).strip()
                m = re.match(r"^(\d{4})M(\d{2})$", k)
                if not m:
                    continue
                rows.append(["%s-%s" % (m.group(1), m.group(2))] + [num(v) for v in x.iloc[i, 1:].tolist()])
            if rows and rows[-1][0] < "%d-06" % (datetime.datetime.now(datetime.timezone.utc).year - 1) and u != links[-1]:
                REP.setdefault("worldbank_tries", []).append([u, "stale, last %s" % rows[-1][0]])
                continue
            dump(OUT, "worldbank.json.gz", {"url": u, "columns": cols, "units": units, "rows": rows})
            REP["worldbank"] = {"url": u, "columns": len(cols), "rows": len(rows), "first": rows[0][0] if rows else None,
                                "last": rows[-1][0] if rows else None}
            print("  worldbank", REP["worldbank"], flush=True)
            return
        except Exception as e:
            REP.setdefault("worldbank_tries", []).append([u, "%s: %s" % (type(e).__name__, str(e)[:160])])
    REP.setdefault("worldbank", "failed")


# -------------------------------------------------------------------------------------------------------------- FBI NICS
def pdf_pages(content):
    import pdfplumber
    out = []
    with pdfplumber.open(io.BytesIO(content)) as pdf:
        for p in pdf.pages:
            try:
                out.append(p.extract_text() or "")
            except Exception as e:
                out.append("EXTRACT ERROR %s" % type(e).__name__)
    return out


def block_nics(OUT):
    jobs = {}
    for name, stem in (("nics_pages.json.gz", "nics_firearm_checks_-_month_year_by_state_type.pdf"), ("nics_totals.json.gz", "nics_firearm_checks_-_month_year.pdf")):
        jobs[name] = ["https://www.fbi.gov/file-repository/cjis/%s/@@download/file" % stem, "https://www.fbi.gov/file-repository/cjis/%s" % stem,
                      "https://www.fbi.gov/file-repository/cjis/%s/view" % stem, "https://www.fbi.gov/file-repository/%s/@@download/file" % stem,
                      "https://www.fbi.gov/file-repository/%s/view" % stem, "https://www.fbi.gov/file-repository/%s" % stem]
    for name, urls in jobs.items():
        for u in urls:
            try:
                r = web(u, headers={"Accept": "application/pdf,*/*"})
                ok = r.ok and r.content[:4] == b"%PDF"
                REP.setdefault("nics_tries", []).append([u, r.status_code, len(r.content), ok, r.headers.get("content-type", ""),
                                                         "" if ok else r.text[:120]])
                print("  nics", u, r.status_code, len(r.content), ok, flush=True)
                if not ok:
                    continue
                pages = pdf_pages(r.content)
                dump(OUT, name, {"pdf_url": u, "pages": pages})
                REP[name] = {"url": u, "pages": len(pages)}
                break
            except Exception as e:
                REP.setdefault("nics_tries", []).append([u, "%s: %s" % (type(e).__name__, str(e)[:120])])


# ------------------------------------------------------------------------------------------------------- SEC Form 4 data sets
def universe_ciks():
    p = os.path.join(HERE, "research", "fundamentals.json.gz")
    o = json.load(gzip.open(p, "rt"))
    out = {}
    for t, d in o.get("tickers", {}).items():
        try:
            out[int(d["cik"])] = t
        except Exception:
            pass
    return out


def tsv_rows(zf, name):
    cand = [n for n in zf.namelist() if n.upper().endswith(name)]
    if not cand:
        return
    with zf.open(cand[0]) as f:
        rd = csv.DictReader(io.TextIOWrapper(f, encoding="utf-8", errors="replace"), delimiter="\t")
        for row in rd:
            yield row


def block_insider(OUT):
    ciks = universe_ciks()
    REP["insider_universe"] = len(ciks)
    links = []
    for page in ("https://www.sec.gov/data-research/sec-markets-data/insider-transactions-data-sets",
                 "https://www.sec.gov/dera/data/form-345"):
        try:
            r = sec(page)
            found = re.findall(r'href="([^"]*_form345\.zip)"', r.text)
            REP.setdefault("insider_pages", []).append([page, r.status_code, len(found)])
            print("  insider page", page, r.status_code, len(found), flush=True)
            links += found
        except Exception as e:
            REP.setdefault("insider_pages", []).append([page, "%s: %s" % (type(e).__name__, str(e)[:100])])
    links = sorted(set(("https://www.sec.gov" + u) if u.startswith("/") else u for u in links))
    if not links:
        yr = datetime.datetime.now(datetime.timezone.utc).year
        links = ["https://www.sec.gov/files/structureddata/data/insider-transactions-data-sets/%dq%d_form345.zip" % (y, q)
                 for y in range(2006, yr + 1) for q in (1, 2, 3, 4)]
        REP["insider_links_built"] = True
    REP["insider_files"] = len(links)
    print("  insider files to try", len(links), "ua", UA_SEC[:20], flush=True)
    out, errs = {}, {}
    for u in links:
        try:
            r = sec(u, timeout=300)
            if not r.ok:
                errs[u] = r.status_code
                print("  insider", u.rsplit("/", 1)[-1], r.status_code, flush=True)
                continue
            zf = zipfile.ZipFile(io.BytesIO(r.content))
            sub = {}
            for row in tsv_rows(zf, "SUBMISSION.TSV"):
                try:
                    c = int(row.get("ISSUERCIK") or 0)
                except ValueError:
                    continue
                if c in ciks:
                    sub[row["ACCESSION_NUMBER"]] = (ciks[c], row.get("FILING_DATE", ""))
            if not sub:
                continue
            owner = {}
            for row in tsv_rows(zf, "REPORTINGOWNER.TSV"):
                a = row.get("ACCESSION_NUMBER")
                if a in sub and a not in owner:
                    owner[a] = (row.get("RPTOWNER_RELATIONSHIP", ""), (row.get("RPTOWNER_TITLE") or "")[:40])
            n = 0
            for row in tsv_rows(zf, "NONDERIV_TRANS.TSV"):
                a = row.get("ACCESSION_NUMBER")
                if a not in sub:
                    continue
                code = (row.get("TRANS_CODE") or "").strip()
                if code not in ("P", "S"):
                    continue
                t, fd = sub[a]
                rel, title = owner.get(a, ("", ""))
                out.setdefault(t, []).append([row.get("TRANS_DATE", ""), fd, code, num(row.get("TRANS_SHARES")),
                                              num(row.get("TRANS_PRICEPERSHARE")), rel, title])
                n += 1
            REP.setdefault("insider_done", []).append([u.rsplit("/", 1)[-1], len(sub), n])
            print("insider", u.rsplit("/", 1)[-1], len(sub), n, flush=True)
        except Exception as e:
            errs[u] = "%s: %s" % (type(e).__name__, str(e)[:120])
    dump(OUT, "insider.json.gz", out)
    REP["insider"] = {"tickers": len(out), "rows": sum(len(v) for v in out.values()), "errors": errs}



# ------------------------------------------------------------------------------------------- the same numbers at their sources
# FRED does not answer GitHub's runners (every fred-relay run since September timed out), so round two reads the
# industry series where FRED itself gets them: the Fed (industrial production, bank deposits, bad loans, lending
# standards), the Census Bureau (factory orders, housing starts, retail sales), the BLS (jobs, producer prices),
# the BEA (software investment) and the BTS (freight and air traffic). Raw answers are saved as they came; the
# vault's prep step parses them. A source that fails is named in report.json.
def save_raw(OUT, name, content):
    with gzip.open(os.path.join(OUT, name), "wb") as f:
        f.write(content)


def fed_sdmx(OUT, rel, keep, got):
    """a whole Fed data download release (SDMX XML in a zip) -> {series: {"text": attributes and notes, "d": dates, "v": values}};
    keep = words that must all appear in a series' text for it to be kept (none = keep every series)"""
    import xml.etree.ElementTree as ET
    r = web("https://www.federalreserve.gov/datadownload/Output.aspx?rel=%s&filetype=zip" % rel, timeout=300)
    if not (r.ok and r.content[:2] == b"PK"):
        got["fed_%s" % rel] = [r.status_code, len(r.content), r.headers.get("content-type", ""), r.text[:200]]
        return
    zf = zipfile.ZipFile(io.BytesIO(r.content))
    out = {}
    for nm in zf.namelist():
        if not nm.lower().endswith(".xml") or "struct" in nm.lower():
            continue
        with zf.open(nm) as f:
            cur, txt, d, v = None, [], [], []
            for ev, el in ET.iterparse(f, events=("start", "end")):
                tag = el.tag.rsplit("}", 1)[-1]
                if ev == "start" and tag == "Series":
                    cur, txt, d, v = dict(el.attrib), [], [], []
                elif ev == "end" and cur is not None and tag == "Obs":
                    a = el.attrib
                    if "TIME_PERIOD" in a and a.get("OBS_VALUE") not in (None, "", "NA", "ND"):
                        try:
                            d.append(a["TIME_PERIOD"]); v.append(float(a["OBS_VALUE"]))
                        except ValueError:
                            pass
                    el.clear()
                elif ev == "end" and cur is not None and tag in ("AnnotationText", "AnnotationTitle", "AnnotationType") and el.text:
                    txt.append(el.text.strip())
                elif ev == "end" and tag == "Series" and cur is not None:
                    text = " | ".join(["%s=%s" % kv for kv in cur.items()] + txt)
                    if all(k in text.lower() for k in keep) and d:
                        out[cur.get("SERIES_NAME", str(len(out)))] = {"text": text[:600], "d": d, "v": v}
                    cur = None
                    el.clear()
    dump(OUT, "fed_%s.json.gz" % rel.lower(), out)
    got["fed_%s" % rel] = [r.status_code, len(r.content), len(out)]


def block_macro(OUT):
    got = {}

    def grab(name, url, kind="web", **kw):
        t0 = time.time()
        try:
            r = web(url, timeout=kw.pop("timeout", 120), **kw)
            ok = r.ok and len(r.content) > 200
            if ok:
                save_raw(OUT, name, r.content)
            got[name] = [url, r.status_code, len(r.content), ok, round(time.time() - t0, 1), r.text[:300]]
        except Exception as e:
            got[name] = [url, "%s: %s" % (type(e).__name__, str(e)[:160])]
        print("  macro", name, got[name][1:4] if len(got[name]) > 3 else got[name][1], flush=True)

    # Federal Reserve G.17: industrial production and capacity use, every series, seasonally adjusted
    grab("fed_g17_ip_sa.txt.gz", "https://www.federalreserve.gov/releases/g17/ipdisk/ip_sa.txt")
    grab("fed_g17_utl_sa.txt.gz", "https://www.federalreserve.gov/releases/g17/ipdisk/utl_sa.txt")
    # Federal Reserve data download program, whole releases: H.8 bank balance sheets, charge-off and delinquency rates, SLOOS
    for rel, keep in (("H8", ("deposit", "small")), ("CHGDEL", ()), ("SLOOS", ())):
        try:
            fed_sdmx(OUT, rel, keep, got)
        except Exception as e:
            got["fed_%s" % rel] = "%s: %s" % (type(e).__name__, str(e)[:200])
        print("  macro fed", rel, got.get("fed_%s" % rel), flush=True)
    # Census economic indicators (no key needed for a few calls)
    base = "https://api.census.gov/data/timeseries/eits/"
    grab("census_m3_no.json.gz", base + "m3?get=cell_value,data_type_code,category_code,seasonally_adj,time_slot_id&for=us:*&time=from+1992&data_type_code=NO")
    grab("census_resconst.json.gz", base + "resconst?get=cell_value,data_type_code,category_code,seasonally_adj,time_slot_id&for=us:*&time=from+1959&category_code=STARTS")
    grab("census_marts.json.gz", base + "marts?get=cell_value,data_type_code,category_code,seasonally_adj,time_slot_id&for=us:*&time=from+1992&data_type_code=SM")
    # BTS monthly transportation statistics (rail carloads and intermodal, truck tonnage, airline passenger miles, load factor)
    grab("bts_mts.csv.gz", "https://data.bts.gov/resource/crem-w557.csv?$limit=50000")
    # BEA NIPA flat file, quarterly; kept to the software investment line and GDP
    try:
        r = web("https://apps.bea.gov/national/Release/TXT/NipaDataQ.txt", timeout=300)
        keep = [ln for ln in r.text.splitlines() if ln.split(",")[0].strip('"').lstrip("%") in ("SeriesCode", "B985RC", "A191RC", "Y033RC")]
        save_raw(OUT, "bea_nipa_q.txt.gz", "\n".join(keep).encode())
        got["bea_nipa_q.txt.gz"] = [r.url, r.status_code, len(r.content), len(keep) > 10]
    except Exception as e:
        got["bea_nipa_q.txt.gz"] = ["NipaDataQ", "%s: %s" % (type(e).__name__, str(e)[:160])]
    print("  macro bea", got["bea_nipa_q.txt.gz"][1:], flush=True)
    # BLS public API v1 (no key: 10 years a call): information jobs, computer systems design jobs, nitrogen fertilizer PPI
    bls = {}
    ids = ["CES5000000001", "CES6054150001", "PCU325311325311", "PCU311351311351"]
    for y0 in (1990, 2000, 2010, 2020):
        try:
            r = S.post("https://api.bls.gov/publicAPI/v1/timeseries/data/", json={"seriesid": ids, "startyear": str(y0), "endyear": str(y0 + 9)},
                       headers={"User-Agent": UA_WEB, "Content-type": "application/json"}, timeout=120)
            j = r.json()
            bls[str(y0)] = j
            print("  macro bls", y0, r.status_code, j.get("status"), flush=True)
        except Exception as e:
            bls[str(y0)] = {"error": "%s: %s" % (type(e).__name__, str(e)[:160])}
        time.sleep(2)
    save_raw(OUT, "bls.json.gz", json.dumps(bls).encode())
    got["bls.json.gz"] = {k: (v.get("status") if isinstance(v, dict) else None) for k, v in bls.items()}
    REP["macro"] = got


def main():
    OUT = sys.argv[1] if len(sys.argv) > 1 else os.path.join(HERE, "research", "curated")
    os.makedirs(OUT, exist_ok=True)
    for name, fn in (("yf", block_yf), ("worldbank", block_worldbank), ("nics", block_nics), ("macro", block_macro), ("insider", block_insider), ("fred", block_fred)):
        t0 = time.time()
        try:
            fn(OUT)
        except Exception as e:
            REP[name + "_crash"] = "%s: %s | %s" % (type(e).__name__, str(e)[:200], traceback.format_exc()[-600:])
        REP.setdefault("seconds", {})[name] = round(time.time() - t0)
        json.dump(REP, open(os.path.join(OUT, "report.json"), "w"), indent=1)
        print(name, "done in", REP["seconds"][name], "s", flush=True)
    print(json.dumps({k: (v if k in ("seconds", "worldbank", "insider", "macro") else "...") for k, v in REP.items()}, indent=1, default=str)[:4000], flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
