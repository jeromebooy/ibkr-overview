#!/usr/bin/env python3
"""
Daily IBKR Overview Updater
- Optionally fetches the latest Flex CSV via IBKR Flex Web Service v3 when
  IBKR_FLEX_TOKEN and IBKR_FLEX_QUERY_ID are set in environment / GitHub Secrets.
- Fetches official regular-session closing prices (never pre-market or after-hours)
  for STK holdings using:
  1) Nasdaq official historical daily close API (/historical)
  2) Nasdaq quote /info (using secondaryData during Pre-Market / After-Hours)
  3) Yahoo Finance daily history(period="5d") + fast_info.previous_close guard
- Recalculates NAV, daily change, TWR, and position valuations, and injects the
  updated dataset into index.html from template.html.
"""

import argparse
import csv
import datetime
import json
import os
import re
import time
import urllib.request
import xml.etree.ElementTree as ET
from collections import OrderedDict, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
import io
import shutil
from zoneinfo import ZoneInfo


BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CSV_PATH = os.path.join(BASE_DIR, "kay-ledger.csv")
TEMPLATE_PATH = os.path.join(BASE_DIR, "template.html")
OUTPUT_PATH = os.path.join(BASE_DIR, "index.html")
BACKUPS_DIR = os.path.join(BASE_DIR, "backups")
NY_TZ = ZoneInfo("America/New_York")


def num(v):
    try:
        return round(float(v), 4) if v not in ("", None) else 0.0
    except (ValueError, TypeError):
        return 0.0


def parse_price_str(s):
    if s is None:
        return None
    cleaned = re.sub(r"[^0-9.\-]", "", str(s))
    try:
        val = float(cleaned)
        return val if val > 0 else None
    except ValueError:
        return None


def parse_nasdaq_date(ts_str: str) -> str:
    """Extract YYYYMMDD from 'Dec 15, 2026 ...' or '12/15/2026'."""
    if not ts_str:
        return ""
    m_slash = re.search(r"(\d{2}/\d{2}/\d{4})", ts_str)
    if m_slash:
        try:
            return datetime.datetime.strptime(m_slash.group(1), "%m/%d/%Y").strftime("%Y%m%d")
        except ValueError:
            pass
    m_mon = re.search(r"([A-Za-z]{3}\s+\d{1,2},\s+\d{4})", ts_str)
    if m_mon:
        try:
            return datetime.datetime.strptime(m_mon.group(1), "%b %d, %Y").strftime("%Y%m%d")
        except ValueError:
            pass
    return ""


def last_completed_us_trading_date(now_ny: datetime.datetime | None = None) -> str:
    """Return the most recent weekday <= today (or < today if before 16:05 ET)."""
    now_ny = now_ny or datetime.datetime.now(NY_TZ)
    d = now_ny.date()
    if now_ny.weekday() < 5 and (now_ny.hour, now_ny.minute) < (16, 5):
        d -= datetime.timedelta(days=1)
    while d.weekday() >= 5:
        d -= datetime.timedelta(days=1)
    return d.strftime("%Y%m%d")


def is_us_regular_session_open(now_ny: datetime.datetime | None = None) -> bool:
    """Return True if US regular trading session (09:30-16:05 ET on weekdays) is currently active."""
    now_ny = now_ny or datetime.datetime.now(NY_TZ)
    if now_ny.weekday() >= 5:
        return False
    hm = (now_ny.hour, now_ny.minute)
    return (9, 30) <= hm < (16, 5)




def _semantic_section_key(hdr: tuple[str, ...]):
    """Map IBKR Flex CSV headers to a stable semantic section name regardless of optional columns."""
    h_set = set(hdr)
    if "AccountCapabilities" in h_set and "DateOpened" in h_set:
        return ("SEC", "AccountInformation")
    if "CashLong" in h_set and "Total" in h_set and "ReportDate" in h_set:
        return ("SEC", "EquitySummaryInBase")
    if "StartingValue" in h_set and "EndingValue" in h_set and "ToDate" in h_set:
        return ("SEC", "ChangeInNAV")
    if "ActivityCode" in h_set and "Balance" in h_set and "Amount" in h_set:
        return ("SEC", "StatementOfFunds")
    if "MarkPrice" in h_set and "PositionValue" in h_set and "FifoPnlUnrealized" in h_set:
        return ("SEC", "OpenPositions")
    if "TransactionMtmPnl" in h_set and "PriorOpenMtmPnl" in h_set:
        return ("SEC", "MTMPerformanceSummaryInBase")
    if "FifoPnlRealized" in h_set and "TradeDate" in h_set:
        if "ExecutionID" in h_set or "IBOrderID" in h_set or "TradeID" in h_set:
            return ("SEC", "Trades")
    return ("HDR", hdr)


def _parse_sections_from_reader(reader) -> OrderedDict:
    """Parse IBKR multi-section CSV into OrderedDict keyed by semantic section name.
    Each value is {'header': tuple[str, ...], 'rows': list[dict[str, str]]}.
    """
    sections = OrderedDict()
    current_key = None
    current_hdr = None
    for row in reader:
        if not row:
            continue
        if row[0] == "ClientAccountID":
            current_hdr = tuple(row)
            current_key = _semantic_section_key(current_hdr)
            if current_key not in sections:
                sections[current_key] = {"header": list(current_hdr), "rows": []}
            else:
                # Merge any newly seen column names into the section header
                existing_cols = set(sections[current_key]["header"])
                for col in current_hdr:
                    if col not in existing_cols:
                        sections[current_key]["header"].append(col)
                        existing_cols.add(col)
        elif current_key is not None and current_hdr is not None:
            sections[current_key]["rows"].append(dict(zip(current_hdr, row)))
    return sections


def _row_dedup_key_dict(sec_key, hdr: list[str], d: dict):
    sec_name = sec_key[1] if sec_key[0] == "SEC" else ""
    if sec_name == "EquitySummaryInBase" and d.get("ReportDate"):
        return ("NAV", d["ReportDate"])
    if sec_name == "ChangeInNAV" and d.get("ToDate"):
        return ("CHG", d.get("FromDate", ""), d["ToDate"])
    if sec_name == "MTMPerformanceSummaryInBase":
        return (
            "MTM",
            d.get("ReportDate", "") or d.get("ToDate", "") or d.get("FromDate", ""),
            d.get("LevelOfDetail", ""),
            d.get("AssetClass", ""),
            d.get("Symbol", ""),
            d.get("Conid", ""),
        )
    if sec_name == "Trades":
        tid = d.get("TradeID", "") or d.get("TransactionID", "")
        if tid:
            return (
                "TRD",
                tid,
                d.get("LevelOfDetail", ""),
                d.get("TradeDate", ""),
                d.get("Symbol", ""),
                d.get("Quantity", ""),
                d.get("TradePrice", ""),
            )
    if sec_name == "StatementOfFunds":
        txid = d.get("TransactionID", "") or d.get("TradeID", "")
        if txid:
            return (
                "LDG",
                txid,
                d.get("ReportDate", ""),
                d.get("ActivityCode", ""),
                d.get("Amount", ""),
                d.get("Balance", ""),
            )
    if sec_name == "OpenPositions":
        return (
            "POS",
            d.get("ReportDate", ""),
            d.get("LevelOfDetail", ""),
            d.get("AssetClass", ""),
            (d.get("Symbol") or "").strip(),
            d.get("Conid", ""),
        )
    return ("RAW", tuple(d.get(c, "") for c in hdr))


def _extract_flex_max_date(sections: OrderedDict) -> str:
    max_dt = ""
    for sec in sections.values():
        rows = sec["rows"]
        for col in ("ReportDate", "ToDate", "TradeDate"):
            for d in rows:
                val = re.sub(r"[^0-9]", "", d.get(col, ""))
                if len(val) == 8 and val > max_dt:
                    max_dt = val
    return max_dt or datetime.datetime.now(NY_TZ).strftime("%Y%m%d")


def merge_ibkr_csv(existing_csv_path: str, new_content: str, out_csv_path: str) -> dict:
    old_sections = OrderedDict()
    if os.path.exists(existing_csv_path):
        with open(existing_csv_path, "r", encoding="utf-8-sig", newline="") as f:
            old_sections = _parse_sections_from_reader(csv.reader(f))

    new_sections = _parse_sections_from_reader(csv.reader(io.StringIO(new_content)))

    all_keys = list(old_sections.keys())
    for k in new_sections:
        if k not in old_sections:
            all_keys.append(k)

    merged = OrderedDict()
    for sec_key in all_keys:
        old_sec = old_sections.get(sec_key)
        new_sec = new_sections.get(sec_key)

        # Union of columns: preserve existing order, append any new columns
        hdr = list(old_sec["header"]) if old_sec else list(new_sec["header"])
        if old_sec and new_sec:
            col_set = set(hdr)
            for col in new_sec["header"]:
                if col not in col_set:
                    hdr.append(col)
                    col_set.add(col)

        old_rows = old_sec["rows"] if old_sec else []
        new_rows = new_sec["rows"] if new_sec else []
        sec_name = sec_key[1] if sec_key[0] == "SEC" else ""

        # Snapshot sections: keep ONLY latest snapshot, deduplicated cleanly
        if sec_name in ("AccountInformation", "OpenPositions") and new_rows:
            if sec_name == "OpenPositions":
                max_dt = max((r.get("ReportDate", "") for r in new_rows), default="")
                snap_rows = [r for r in new_rows if not max_dt or r.get("ReportDate", "") == max_dt]
                deduped = OrderedDict()
                for r in snap_rows:
                    deduped[_row_dedup_key_dict(sec_key, hdr, r)] = r
                merged[sec_key] = {"header": hdr, "rows": list(deduped.values())}
            else:
                merged[sec_key] = {"header": hdr, "rows": list(new_rows[-1:])}
            continue

        # Time-series / Ledger / Trades / MTM sections: merge & deduplicate by semantic key
        keyed = OrderedDict()
        for r in old_rows:
            keyed[_row_dedup_key_dict(sec_key, hdr, r)] = r
        for r in new_rows:
            k = _row_dedup_key_dict(sec_key, hdr, r)
            if k in keyed:
                # Merge field-by-field so non-empty old fields aren't wiped by schema reductions
                combined = dict(keyed[k])
                for col, val in r.items():
                    if val != "" or col not in combined:
                        combined[col] = val
                keyed[k] = combined
            else:
                keyed[k] = r

        rows_out = list(keyed.values())
        if sec_name == "EquitySummaryInBase":
            rows_out.sort(key=lambda r: r.get("ReportDate", ""))
        elif sec_name == "ChangeInNAV":
            rows_out.sort(key=lambda r: r.get("ToDate", ""))

        merged[sec_key] = {"header": hdr, "rows": rows_out}

    with open(out_csv_path, "w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f, quoting=csv.QUOTE_ALL, lineterminator="\n")
        for sec in merged.values():
            hdr = sec["header"]
            writer.writerow(hdr)
            for r in sec["rows"]:
                writer.writerow([r.get(c, "") for c in hdr])

    return {
        "old_sections": len(old_sections),
        "new_sections": len(new_sections),
        "merged_sections": len(merged),
        "flex_date": _extract_flex_max_date(new_sections),
    }


def maybe_fetch_ibkr_flex(csv_path: str) -> bool:
    """Download fresh Flex CSV using IBKR Flex Web Service v3 if Secrets are configured."""
    token = os.environ.get("IBKR_FLEX_TOKEN", "").strip()
    query_id = os.environ.get("IBKR_FLEX_QUERY_ID", "").strip()
    if not token or not query_id:
        print("IBKR_FLEX_TOKEN / IBKR_FLEX_QUERY_ID not set; using existing kay-ledger.csv.")
        return False

    print(f"Fetching latest Flex statement from IBKR Flex Web Service (QueryID={query_id})...")
    send_url = (
        f"https://ndcdyn.interactivebrokers.com/AccountManagement/FlexWebService/"
        f"SendRequest?t={token}&q={query_id}&v=3"
    )
    req = urllib.request.Request(send_url, headers={"User-Agent": "IBKR-Overview/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            xml_data = resp.read()
        root = ET.fromstring(xml_data)
    except Exception as exc:
        print(f"Warning: IBKR Flex SendRequest error ({exc}); keeping existing kay-ledger.csv.")
        return False

    status = root.findtext("Status")
    if status != "Success":
        err_code = root.findtext("ErrorCode") or ""
        err_msg = root.findtext("ErrorMessage") or "Unknown error"
        print(f"Warning: IBKR Flex SendRequest failed [{err_code}]: {err_msg}; keeping existing kay-ledger.csv.")
        return False

    ref_code = root.findtext("ReferenceCode")
    base_url = "https://ndcdyn.interactivebrokers.com/AccountManagement/FlexWebService/GetStatement"
    get_url = f"{base_url}?q={ref_code}&t={token}&v=3"
    print(f"IBKR Flex ReferenceCode={ref_code}; polling statement...")

    for attempt in range(6):
        time.sleep(3)
        try:
            req2 = urllib.request.Request(get_url, headers={"User-Agent": "IBKR-Overview/1.0"})
            with urllib.request.urlopen(req2, timeout=60) as resp2:
                content = resp2.read().decode("utf-8-sig", errors="replace")
        except Exception as exc:
            print(f"  Attempt {attempt + 1}: GetStatement error ({exc})")
            continue

        if content.lstrip().startswith("<"):
            try:
                err_root = ET.fromstring(content)
                code = err_root.findtext("ErrorCode") or ""
                msg = err_root.findtext("ErrorMessage") or ""
                print(f"  Attempt {attempt + 1}: Flex still generating / status [{code}] {msg}")
            except ET.ParseError:
                pass
            continue

        if "ClientAccountID" in content:
            os.makedirs(BACKUPS_DIR, exist_ok=True)
            baseline_bak = os.path.join(BACKUPS_DIR, "kay-ledger-baseline.csv")
            if os.path.exists(csv_path) and not os.path.exists(baseline_bak):
                shutil.copy2(csv_path, baseline_bak)
                print(f"Saved baseline ledger backup to {baseline_bak}.")

            new_secs = _parse_sections_from_reader(csv.reader(io.StringIO(content)))
            flex_dt = _extract_flex_max_date(new_secs)
            flex_bak = os.path.join(BACKUPS_DIR, f"flex-{flex_dt}.csv")
            with open(flex_bak, "w", encoding="utf-8") as bf:
                bf.write(content)
            print(f"Archived raw IBKR Flex CSV to {flex_bak} ({len(content):,} chars).")

            stats = merge_ibkr_csv(csv_path, content, csv_path)
            print(
                f"Merged IBKR Flex ({flex_dt}) into kay-ledger.csv cleanly "
                f"({stats['merged_sections']} sections; historical records preserved)."
            )
            return True

    print("Warning: Timed out waiting for IBKR Flex statement; keeping existing kay-ledger.csv.")
    return False


def parse_ibkr_csv(csv_path: str) -> dict:
    sections = defaultdict(list)
    current_header = None
    with open(csv_path, "r", encoding="utf-8-sig") as f:
        for row in csv.reader(f):
            if not row:
                continue
            if row[0] == "ClientAccountID":
                current_header = tuple(row)
            elif current_header is not None:
                sections[current_header].append(row)

    account = {}
    nav_map = {}
    chg_map = {}
    ledger = []
    pos_rows = []
    realized_map = {}
    mtm_by_asset = {"STK": 0.0, "OPT": 0.0, "CASH": 0.0}
    stk_sells = defaultdict(lambda: {"qty": 0.0, "proceeds": 0.0, "realized": 0.0, "lastExit": ""})

    for hdr, rows in sections.items():
        h_set = set(hdr)
        if "AccountCapabilities" in h_set and "DateOpened" in h_set and rows:
            d = dict(zip(hdr, rows[-1]))
            account = {
                "id": d.get("ClientAccountID", ""),
                "alias": d.get("AccountAlias", ""),
                "currency": d.get("CurrencyPrimary", "USD"),
                "type": d.get("AccountType", ""),
                "capabilities": d.get("AccountCapabilities", ""),
                "dateOpened": d.get("DateOpened", ""),
                "dateFunded": d.get("DateFunded", ""),
                "lastTradedDate": d.get("LastTradedDate", ""),
            }
        elif "CashLong" in h_set and "Total" in h_set and "ReportDate" in h_set:
            for r in rows:
                d = dict(zip(hdr, r))
                dt = d.get("ReportDate", "")
                if not dt:
                    continue
                nav_map[dt] = {
                    "d": dt,
                    "cash": num(d.get("Cash")),
                    "stk": num(d.get("Stock")),
                    "opt": num(d.get("Options")),
                    "intAccr": num(d.get("InterestAccruals")),
                    "divAccr": num(d.get("DividendAccruals")),
                    "tot": num(d.get("Total")),
                }
        elif "StartingValue" in h_set and "EndingValue" in h_set and "ToDate" in h_set:
            for r in rows:
                d = dict(zip(hdr, r))
                dt = d.get("ToDate", "")
                if not dt:
                    continue
                chg_map[dt] = {
                    "d": dt,
                    "start": num(d.get("StartingValue")),
                    "end": num(d.get("EndingValue")),
                    "mtm": num(d.get("Mtm")),
                    "depWdr": num(d.get("DepositsWithdrawals")),
                    "div": num(d.get("Dividends")),
                    "wht": num(d.get("WithholdingTax")),
                    "intr": num(d.get("Interest")),
                    "comm": num(d.get("Commissions")),
                    "ofee": num(d.get("OtherFees")),
                    "fx": num(d.get("FxTranslation")),
                    "twr": num(d.get("TWR")),
                }
        elif "ActivityCode" in h_set and "Balance" in h_set and "Amount" in h_set:
            for r in rows:
                d = dict(zip(hdr, r))
                ledger.append({
                    "i": len(ledger) + 1,
                    "rd": d.get("ReportDate", ""),
                    "dt": d.get("Date", "") or d.get("ReportDate", ""),
                    "cur": d.get("CurrencyPrimary", "USD"),
                    "ac": d.get("AssetClass", ""),
                    "sym": d.get("Symbol", ""),
                    "desc": d.get("ActivityDescription", ""),
                    "code": d.get("ActivityCode", ""),
                    "bs": d.get("Buy/Sell", ""),
                    "qty": num(d.get("TradeQuantity")),
                    "px": num(d.get("TradePrice")),
                    "comm": num(d.get("TradeCommission")),
                    "amt": num(d.get("Amount")),
                    "bal": num(d.get("Balance")),
                    "txid": d.get("TransactionID", "") or d.get("TradeID", ""),
                })
        elif "MarkPrice" in h_set and "PositionValue" in h_set and "FifoPnlUnrealized" in h_set:
            for r in rows:
                pos_rows.append(dict(zip(hdr, r)))
        elif "TransactionMtmPnl" in h_set and "PriorOpenMtmPnl" in h_set:
            for r in rows:
                d = dict(zip(hdr, r))
                if d.get("LevelOfDetail") and d.get("LevelOfDetail") != "SUMMARY":
                    continue
                ac = d.get("AssetClass", "")
                if ac in mtm_by_asset:
                    mtm_by_asset[ac] += float(d.get("TransactionMtmPnl") or 0) + float(d.get("PriorOpenMtmPnl") or 0)
        elif "FifoPnlRealized" in h_set and "TradeDate" in h_set:
            for r in rows:
                d = dict(zip(hdr, r))
                if d.get("LevelOfDetail") and d.get("LevelOfDetail") != "EXECUTION":
                    continue
                ac = d.get("AssetClass", "")
                if ac == "CASH":
                    continue
                raw_sym = (d.get("UnderlyingSymbol") or d.get("Symbol") or "").strip()
                sym = raw_sym.split()[0] if raw_sym else ""
                if not sym:
                    continue
                if sym not in realized_map:
                    realized_map[sym] = {"sym": sym, "stkRealized": 0.0, "optRealized": 0.0, "realized": 0.0, "trades": 0}
                pnl_val = float(d.get("FifoPnlRealized") or 0)
                realized_map[sym]["realized"] += pnl_val
                if ac == "OPT":
                    realized_map[sym]["optRealized"] += pnl_val
                else:
                    realized_map[sym]["stkRealized"] += pnl_val
                realized_map[sym]["trades"] += 1

                if ac == "STK" and d.get("Buy/Sell") == "SELL":
                    q = abs(float(d.get("Quantity") or 0))
                    px = float(d.get("TradePrice") or 0)
                    if q > 0 and px > 0:
                        s_rec = stk_sells[sym]
                        s_rec["qty"] += q
                        s_rec["proceeds"] += q * px
                        s_rec["realized"] += pnl_val
                        td = d.get("TradeDate") or ""
                        if td > s_rec["lastExit"]:
                            s_rec["lastExit"] = td

    nav_series = [nav_map[k] for k in sorted(nav_map.keys())]
    chg_series = [chg_map[k] for k in sorted(chg_map.keys())]

    positions = []
    if pos_rows:
        max_pos_date = max(r.get("ReportDate", "") for r in pos_rows)
        seen_pos = set()
        for r in pos_rows:
            if r.get("ReportDate") == max_pos_date and r.get("LevelOfDetail") == "SUMMARY":
                pk = (r.get("AssetClass", ""), (r.get("Symbol") or "").strip(), r.get("Conid", ""))
                if pk in seen_pos:
                    continue
                seen_pos.add(pk)
                positions.append({
                    "ac": r.get("AssetClass", ""),
                    "sym": r.get("Symbol", ""),
                    "desc": r.get("Description", ""),
                    "qty": num(r.get("Quantity")),
                    "px": num(r.get("MarkPrice")),
                    "costPx": num(r.get("CostBasisPrice")),
                    "val": num(r.get("PositionValue")),
                    "unrPnl": num(r.get("FifoPnlUnrealized")),
                })

    realized_by_sym = [
        {
            "sym": v["sym"],
            "stkRealized": round(v["stkRealized"], 2),
            "optRealized": round(v["optRealized"], 2),
            "realized": round(v["realized"], 2),
            "trades": v["trades"],
        }
        for v in realized_map.values()
        if abs(v["realized"]) >= 0.01
    ]
    realized_by_sym.sort(key=lambda x: x["realized"], reverse=True)

    open_stk_syms = {p["sym"].strip() for p in positions if p.get("ac") == "STK" and abs(p.get("qty", 0)) > 1e-6}
    closed_exits = []
    for sym, info in stk_sells.items():
        if sym in open_stk_syms or info["qty"] <= 0:
            continue
        closed_exits.append({
            "sym": sym,
            "lastExit": info["lastExit"],
            "soldQty": round(info["qty"], 4),
            "avgExitPx": round(info["proceeds"] / info["qty"], 4),
            "realized": round(info["realized"], 2),
            "curPx": None,
            "curDate": "",
        })
    closed_exits.sort(key=lambda x: x["lastExit"], reverse=True)

    flex_date = nav_series[-1]["d"] if nav_series else ""
    return {
        "account": account,
        "flexDate": flex_date,
        "cutoffDate": flex_date,
        "quoteSource": "Flex",
        "navSeries": nav_series,
        "chgSeries": chg_series,
        "mtmByAsset": {k: round(v, 2) for k, v in mtm_by_asset.items()},
        "ledger": ledger,
        "positions": positions,
        "realizedBySym": realized_by_sym,
        "closedExits": closed_exits,
        "sp500Series": [],
    }


def nasdaq_headers():
    return {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
        "Accept": "application/json, text/plain, */*",
        "Origin": "https://www.nasdaq.com",
        "Referer": "https://www.nasdaq.com/",
    }


def extract_regular_close_from_nasdaq_info(data: dict, now_ny: datetime.datetime | None = None):
    """
    Strictly extract the official regular-session closing price from Nasdaq /info payload.
    Never returns Pre-Market or After-Hours prices.
    """
    if not isinstance(data, dict):
        return None
    market_status = (data.get("marketStatus") or "").strip().lower()
    primary = data.get("primaryData") or {}
    secondary = data.get("secondaryData") or {}

    is_extended = any(k in market_status for k in ("pre-market", "pre market", "after-hours", "after hours", "extended"))
    is_open = "open" in market_status

    # During extended hours, secondaryData holds the official regular-session close
    if is_extended:
        sec_px = parse_price_str(secondary.get("lastSalePrice"))
        if sec_px:
            q_date = parse_nasdaq_date(secondary.get("lastTradeTimestamp") or "")
            if not q_date or ("pre" in market_status and q_date == (now_ny or datetime.datetime.now(NY_TZ)).strftime("%Y%m%d")):
                q_date = last_completed_us_trading_date(now_ny)
            return {"price": round(sec_px, 4), "prevClose": None, "quoteDate": q_date, "source": "Nasdaq-Close"}
        return None

    expected_dt = last_completed_us_trading_date(now_ny)

    # During regular market open (or by clock 09:30-16:05 ET), NEVER treat primaryData as close
    if is_open or is_us_regular_session_open(now_ny):
        return None

    # Strictly require explicit closed status before trusting primaryData
    if "closed" not in market_status:
        return None

    prim_ts = (primary.get("lastTradeTimestamp") or "").lower()
    if "after" in prim_ts or "pre" in prim_ts:
        sec_px = parse_price_str(secondary.get("lastSalePrice"))
        if sec_px:
            q_date = parse_nasdaq_date(secondary.get("lastTradeTimestamp") or "") or expected_dt
            if q_date > expected_dt:
                return None
            return {"price": round(sec_px, 4), "prevClose": None, "quoteDate": q_date, "source": "Nasdaq-Close"}
        return None

    last_px = parse_price_str(primary.get("lastSalePrice"))
    if not last_px:
        return None
    q_date = parse_nasdaq_date(primary.get("lastTradeTimestamp") or "") or expected_dt
    if q_date > expected_dt:
        return None
    return {"price": round(last_px, 4), "prevClose": None, "quoteDate": q_date, "source": "Nasdaq-Close"}


def fetch_nasdaq_close(sym: str, need_prev_close: bool = True):
    """Fetch official regular-session daily close from Nasdaq (/info first for speed, /historical for prevClose or fallback)."""
    headers = nasdaq_headers()
    now_ny = datetime.datetime.now(NY_TZ)
    expected_dt = last_completed_us_trading_date(now_ny)
    from_dt = (now_ny.date() - datetime.timedelta(days=10)).strftime("%Y-%m-%d")
    stale_fallback = None

    for asset_class in ("stocks", "etf"):
        info_res = None
        # 1) /info with strict regular-close extraction (fast & already has today's close after market close)
        info_url = f"https://api.nasdaq.com/api/quote/{sym}/info?assetclass={asset_class}"
        try:
            req = urllib.request.Request(info_url, headers=headers)
            with urllib.request.urlopen(req, timeout=12) as resp:
                body = json.loads(resp.read().decode("utf-8"))
            info_res = extract_regular_close_from_nasdaq_info((body or {}).get("data"), now_ny)
            if info_res and info_res.get("quoteDate", "") > expected_dt:
                info_res = None
            if info_res:
                if info_res["quoteDate"] == expected_dt and not need_prev_close:
                    return info_res
                if not stale_fallback or info_res["quoteDate"] > stale_fallback["quoteDate"]:
                    stale_fallback = info_res
        except Exception:
            pass

        # 2) Official historical daily close table (provides prevClose and fallback close)
        hist_url = f"https://api.nasdaq.com/api/quote/{sym}/historical?assetclass={asset_class}&fromdate={from_dt}&limit=5"
        try:
            req = urllib.request.Request(hist_url, headers=headers)
            with urllib.request.urlopen(req, timeout=12) as resp:
                body = json.loads(resp.read().decode("utf-8"))
            rows = (((body or {}).get("data") or {}).get("tradesTable") or {}).get("rows") or []
            if rows:
                latest = rows[0]
                close_px = parse_price_str(latest.get("close"))
                q_date = parse_nasdaq_date(latest.get("date") or "")
                prev_px = parse_price_str(rows[1].get("close")) if len(rows) >= 2 else None
                if info_res and info_res["quoteDate"] >= expected_dt:
                    if q_date and q_date < info_res["quoteDate"] and close_px:
                        info_res["prevClose"] = round(close_px, 4)
                    elif prev_px:
                        info_res["prevClose"] = round(prev_px, 4)
                    return info_res
                if close_px and q_date:
                    cand = {
                        "price": round(close_px, 4),
                        "prevClose": round(prev_px, 4) if prev_px else None,
                        "quoteDate": q_date,
                        "source": "Nasdaq-Close",
                    }
                    if q_date <= expected_dt:
                        if q_date == expected_dt:
                            return cand
                        if not stale_fallback or q_date > stale_fallback["quoteDate"]:
                            stale_fallback = cand
        except Exception:
            if info_res and info_res["quoteDate"] >= expected_dt:
                return info_res

        if info_res and info_res["quoteDate"] >= expected_dt:
            return info_res

    return stale_fallback


def fetch_yahoo_close(sym: str):
    """Fetch official completed regular-session close via yfinance history + previous_close guard."""
    try:
        import yfinance as yf
    except ImportError:
        return None

    ticker = yf.Ticker(sym)
    now_ny = datetime.datetime.now(NY_TZ)
    expected_close_dt = last_completed_us_trading_date(now_ny)

    hist_px, hist_prev, hist_dt = None, None, ""
    try:
        hist = ticker.history(period="5d", auto_adjust=False)
        if hist is not None and not hist.empty:
            closes = hist["Close"].dropna()
            # Strictly keep only completed trading dates <= expected_close_dt (in ET)
            closes = closes[closes.index.strftime("%Y%m%d") <= expected_close_dt]
            if len(closes) > 0:
                hist_px = float(closes.iloc[-1])
                hist_prev = float(closes.iloc[-2]) if len(closes) >= 2 else None
                hist_dt = closes.index[-1].strftime("%Y%m%d")
    except Exception:
        pass

    # If history already has the latest completed trading day, use it directly
    if hist_px and hist_px > 0 and hist_dt >= expected_close_dt:
        return {
            "price": round(hist_px, 4),
            "prevClose": round(hist_prev, 4) if hist_prev and hist_prev > 0 else None,
            "quoteDate": hist_dt,
            "source": "yfinance-Close",
        }

    # Otherwise check fast_info: before 16:00 ET (or weekends), previous_close is the last completed regular close
    try:
        fi = ticker.fast_info
        if now_ny.weekday() < 5 and now_ny.hour < 16:
            px = fi.get("previous_close")
        else:
            px = fi.get("regular_market_price") or fi.get("previous_close")
        if px and float(px) > 0:
            return {
                "price": round(float(px), 4),
                "prevClose": round(hist_px, 4) if hist_px and hist_px > 0 else None,
                "quoteDate": expected_close_dt,
                "source": "yfinance-Close",
            }
    except Exception:
        pass

    if hist_px and hist_px > 0:
        return {
            "price": round(hist_px, 4),
            "prevClose": round(hist_prev, 4) if hist_prev and hist_prev > 0 else None,
            "quoteDate": hist_dt,
            "source": "yfinance-Close",
        }
    return None


def _fetch_one_quote(sym: str, expected_dt: str, need_prev_close: bool = True, retries: int = 2):
    best_q = None
    for attempt in range(retries + 1):
        q = fetch_nasdaq_close(sym, need_prev_close=need_prev_close)
        if not q or q.get("quoteDate", "") < expected_dt or (need_prev_close and not q.get("prevClose")):
            yq = fetch_yahoo_close(sym)
            if yq and yq.get("quoteDate", "") <= expected_dt:
                if not q or q.get("quoteDate", "") > expected_dt:
                    q = yq
                elif yq.get("quoteDate", "") > q.get("quoteDate", ""):
                    q = yq
                elif yq.get("quoteDate", "") == q.get("quoteDate", "") and not q.get("prevClose") and yq.get("prevClose"):
                    q["prevClose"] = yq["prevClose"]
        if q and q.get("quoteDate", "") <= expected_dt:
            if not best_q or q.get("quoteDate", "") > best_q.get("quoteDate", ""):
                best_q = q
            elif q.get("quoteDate", "") == best_q.get("quoteDate", "") and not best_q.get("prevClose") and q.get("prevClose"):
                best_q["prevClose"] = q["prevClose"]
        is_complete = best_q and best_q.get("quoteDate", "") == expected_dt and (not need_prev_close or bool(best_q.get("prevClose")))
        if is_complete:
            return best_q
        if attempt < retries:
            time.sleep(1.0)
    return best_q



def parse_occ_option_symbol(sym: str):
    """Parse OCC option symbol like 'NOW   270521P00100000' -> (underlying, 'YYYY-MM-DD', 'P'|'C', strike)."""
    m = re.match(r"^([A-Z\.]+)\s+(\d{6})([CP])(\d{8})$", (sym or "").strip())
    if not m:
        return None
    und, yymmdd, cp, strike_raw = m.groups()
    try:
        expiry = f"20{yymmdd[:2]}-{yymmdd[2:4]}-{yymmdd[4:6]}"
        strike = int(strike_raw) / 1000.0
        return und, expiry, cp, strike
    except Exception:
        return None


def fetch_option_close(sym: str):
    """Fetch latest option price via yfinance option_chain (lastPrice or bid/ask mid)."""
    parsed = parse_occ_option_symbol(sym)
    if not parsed:
        return None
    und, expiry, cp, strike = parsed
    try:
        import yfinance as yf
        chain = yf.Ticker(und).option_chain(expiry)
        df = chain.puts if cp == "P" else chain.calls
        if df is None or df.empty:
            return None
        row = df.loc[(df["strike"] - strike).abs() < 0.01]
        if row.empty:
            return None
        rec = row.iloc[0]
        bid = float(rec.get("bid") or 0)
        ask = float(rec.get("ask") or 0)
        last_px = float(rec.get("lastPrice") or 0)
        px = round((bid + ask) / 2.0, 4) if (bid > 0 and ask > 0) else (round(last_px, 4) if last_px > 0 else None)
        if not px:
            return None
        return {
            "price": px,
            "prevClose": None,
            "quoteDate": last_completed_us_trading_date(),
            "source": "yfinance-Opt",
        }
    except Exception:
        return None


def fetch_market_quotes(positions: list, flex_date: str = '') -> dict:
    """Fetch official regular-session closing prices concurrently (Nasdaq first, Yahoo fallback)."""
    stk_syms = sorted(set(p["sym"].strip() for p in positions if p.get("ac") == "STK" and p.get("sym")))
    opt_syms = sorted(set(p["sym"].strip() for p in positions if p.get("ac") == "OPT" and p.get("sym")))
    if not stk_syms and not opt_syms:
        return {}

    print(f"Fetching official regular-session closing prices concurrently for {len(stk_syms)} holdings: {', '.join(stk_syms)}")
    expected_dt = last_completed_us_trading_date()
    quotes = {}
    with ThreadPoolExecutor(max_workers=min(5, len(stk_syms))) as pool:
        fut_map = {pool.submit(_fetch_one_quote, sym, expected_dt, True): sym for sym in stk_syms}
        for fut in as_completed(fut_map):
            sym = fut_map[fut]
            try:
                q = fut.result()
            except Exception:
                q = None
            if q:
                quotes[sym] = q
    for sym in stk_syms:
        q = quotes.get(sym)
        if q:
            print(f"  {sym}: ${q['price']:.2f} (closeDate={q['quoteDate']}, src={q['source']})")
        else:
            print(f"  {sym}: no regular close available (keeping Flex valuation)")
    flex_latest_dt = max((p.get("flexDate", "") for p in positions if p.get("flexDate")), default="")
    if not flex_latest_dt and opt_syms:
        # Caller can pass flex_date via payload if needed; default conservative: skip live intraday option quotes
        pass
    if flex_date and flex_date >= expected_dt:
        print(f"  OPT: Flex valuation ({flex_date}) is already up to date; keeping official Flex option closing price.")
    elif is_us_regular_session_open():
        print("  OPT: US regular session is open; keeping official Flex closing valuation (no live intraday option quotes).")
    else:
        for sym in opt_syms:
            oq = fetch_option_close(sym)
            if oq:
                quotes[sym] = oq
                print(f"  {sym}: ${oq['price']:.2f} (closeDate={oq['quoteDate']}, src={oq['source']})")
            else:
                print(f"  {sym}: no option quote available (keeping Flex valuation)")
    return quotes


def fetch_sp500_history(start_ymd: str, end_ymd: str) -> list:
    """Fetch S&P 500 (^GSPC via Yahoo, SPY fallback via Nasdaq) regular closes over [start_ymd, end_ymd]."""
    if not start_ymd or not end_ymd:
        return []
    start_dt = f"{start_ymd[:4]}-{start_ymd[4:6]}-{start_ymd[6:8]}"
    end_dt_obj = datetime.datetime.strptime(end_ymd, "%Y%m%d").date() + datetime.timedelta(days=2)
    end_dt = end_dt_obj.strftime("%Y-%m-%d")

    try:
        import yfinance as yf
        hist = yf.Ticker("^GSPC").history(start=start_dt, end=end_dt, auto_adjust=False)
        if hist is not None and not hist.empty:
            closes = hist["Close"].dropna()
            now_ny = datetime.datetime.now(NY_TZ)
            today_ny = now_ny.strftime("%Y%m%d")
            if now_ny.weekday() < 5 and now_ny.hour < 16:
                closes = closes[closes.index.strftime("%Y%m%d") < today_ny]
            out = [{"d": idx.strftime("%Y%m%d"), "c": round(float(val), 2)} for idx, val in closes.items() if float(val) > 0]
            if out:
                print(f"Fetched S&P 500 (^GSPC) history: {len(out)} days ({out[0]['d']}..{out[-1]['d']})")
                return out
    except Exception as exc:
        print(f"Warning: S&P 500 (^GSPC) fetch failed ({exc})")

    # Fallback: SPY via Nasdaq historical
    try:
        url = f"https://api.nasdaq.com/api/quote/SPY/historical?assetclass=etf&fromdate={start_dt}&limit=400"
        req = urllib.request.Request(url, headers=nasdaq_headers())
        with urllib.request.urlopen(req, timeout=15) as resp:
            body = json.loads(resp.read().decode("utf-8"))
        rows = (((body or {}).get("data") or {}).get("tradesTable") or {}).get("rows") or []
        out = []
        for r in reversed(rows):
            d_str = parse_nasdaq_date(r.get("date") or "")
            c_px = parse_price_str(r.get("close"))
            if d_str and c_px:
                out.append({"d": d_str, "c": round(c_px, 2)})
        if out:
            print(f"Fetched SPY (Nasdaq fallback) history: {len(out)} days")
            return out
    except Exception:
        pass
    return []


def fetch_closed_exit_quotes(closed_exits: list, max_items: int | None = None) -> None:
    """Populate latest regular closing prices concurrently for all closed stock positions."""
    targets = closed_exits[:max_items] if max_items else closed_exits
    if not targets:
        return
    print(f"Fetching latest regular closes concurrently for {len(targets)} closed symbols...")
    expected_dt = last_completed_us_trading_date()
    ok, missing = 0, []
    with ThreadPoolExecutor(max_workers=min(5, len(targets))) as pool:
        fut_map = {pool.submit(_fetch_one_quote, item["sym"], expected_dt, False): item for item in targets}
        for fut in as_completed(fut_map):
            item = fut_map[fut]
            try:
                q = fut.result()
            except Exception:
                q = None
            if q:
                item["curPx"] = q["price"]
                item["curDate"] = q["quoteDate"]
                ok += 1
            else:
                missing.append(item["sym"])
    missing.sort()
    print(f"Closed symbols quotes: {ok}/{len(targets)} fetched" + (f"; unavailable: {', '.join(missing)}" if missing else ""))


def apply_quotes_to_payload(payload: dict, quotes: dict) -> dict:
    """Overlay latest regular closing prices onto positions, NAV series, and Change in NAV."""
    if not quotes:
        return payload

    nav_series = payload.get("navSeries", [])
    chg_series = payload.get("chgSeries", [])
    positions = payload.get("positions", [])
    if not nav_series or not positions:
        return payload

    flex_latest = nav_series[-1]
    flex_pos_sum = sum(p["val"] for p in positions)

    live_stk = 0.0
    live_opt = 0.0
    latest_q_date = flex_latest["d"]
    sources_used = set()

    for p in positions:
        sym = p["sym"].strip()
        mult = round(abs(p["val"] / (p["qty"] * p["px"]))) if (p["qty"] and p["px"]) else (100 if p["ac"] == "OPT" else 1)
        mult = max(mult, 1)
        q = quotes.get(sym)
        if q:
            eff_px = q["price"]
            eff_val = round(p["qty"] * eff_px * mult, 4)
            delta = eff_val - p["val"]
            p["px"] = eff_px
            p["prevPx"] = q.get("prevClose")
            p["val"] = eff_val
            p["unrPnl"] = round(p["unrPnl"] + delta, 4)
            p["qSrc"] = q["source"]
            sources_used.add(q["source"])
            if q.get("quoteDate") and q["quoteDate"] > latest_q_date:
                latest_q_date = q["quoteDate"]
        if p["ac"] == "OPT":
            live_opt += p["val"]
        else:
            live_stk += p["val"]

    live_pos_sum = sum(p["val"] for p in positions)
    nav_delta = round(live_pos_sum - flex_pos_sum, 4)

    new_nav = {
        "d": latest_q_date,
        "cash": flex_latest["cash"],
        "stk": round(live_stk, 4),
        "opt": round(live_opt, 4),
        "intAccr": flex_latest["intAccr"],
        "divAccr": flex_latest["divAccr"],
        "tot": round(flex_latest["tot"] + nav_delta, 4),
    }

    day_twr = round((nav_delta / flex_latest["tot"]) * 100, 4) if flex_latest["tot"] > 0 else 0.0
    if nav_series[-1]["d"] == latest_q_date:
        nav_series[-1] = new_nav
    else:
        nav_series.append(new_nav)

    if chg_series and chg_series[-1]["d"] == latest_q_date:
        prev = chg_series[-1]
        prev["end"] = new_nav["tot"]
        prev["mtm"] = round(prev["mtm"] + nav_delta, 4)
        prev["twr"] = round(prev["twr"] + day_twr, 4)
    else:
        chg_series.append({
            "d": latest_q_date,
            "start": flex_latest["tot"],
            "end": new_nav["tot"],
            "mtm": nav_delta,
            "depWdr": 0.0,
            "div": 0.0,
            "wht": 0.0,
            "intr": 0.0,
            "comm": 0.0,
            "ofee": 0.0,
            "fx": 0.0,
            "twr": day_twr,
        })

    if "mtmByAsset" in payload:
        payload["mtmByAsset"]["STK"] = round(payload["mtmByAsset"].get("STK", 0.0) + nav_delta, 2)
    payload["cutoffDate"] = latest_q_date
    payload["quoteSource"] = " + ".join(sorted(sources_used)) if sources_used else "Flex"
    payload["lastUpdatedUtc"] = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    return payload


def build_html(payload: dict, template_path: str, output_path: str) -> None:
    with open(template_path, "r", encoding="utf-8") as f:
        tpl = f.read()
    data_json = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    if "__INITIAL_DATA_JSON__" not in tpl:
        raise RuntimeError("Placeholder __INITIAL_DATA_JSON__ not found in template.html")
    html = tpl.replace("__INITIAL_DATA_JSON__", data_json)
    with open(output_path, "w", encoding="utf-8") as f:
        f.write(html)
    print(f"Built {output_path} ({len(html):,} chars), cutoffDate={payload.get('cutoffDate')}, quoteSource={payload.get('quoteSource')}")


def main():
    parser = argparse.ArgumentParser(description="Update IBKR overview dashboard")
    parser.add_argument("--offline", action="store_true", help="Skip Flex Web Service and market quote calls")
    args = parser.parse_args()

    if not args.offline:
        maybe_fetch_ibkr_flex(CSV_PATH)

    payload = parse_ibkr_csv(CSV_PATH)
    if not args.offline:
        quotes = fetch_market_quotes(payload.get("positions", []), flex_date=payload.get("flexDate", ""))
        payload = apply_quotes_to_payload(payload, quotes)
        fetch_closed_exit_quotes(payload.get("closedExits", []))
        nav_s = payload.get("navSeries", [])
        if nav_s:
            payload["sp500Series"] = fetch_sp500_history(nav_s[0]["d"], payload.get("cutoffDate") or nav_s[-1]["d"])

    build_html(payload, TEMPLATE_PATH, OUTPUT_PATH)


if __name__ == "__main__":
    main()
