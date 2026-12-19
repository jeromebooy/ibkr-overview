#!/usr/bin/env python3
"""
Daily IBKR Overview Updater (v10)
- Two-run architecture (unified CLI, no extra workflow flags needed):
  * Early run (e.g., 07:07 Beijing / 18:07 EST): IBKR Flex not yet settled for the
    latest trading day, so one single batched yf.download() fetches official
    regular-session closing prices for all open STK/ETF holdings + closed stocks.
  * Late run (e.g., 10:07 Beijing / 21:07 EST): IBKR Flex covers expected_dt, so
    Flex is the SOLE authoritative source for all open holdings (stocks, ETFs,
    options), NAV, and daily PnL. Batch yf.download() updates only closed stocks.
- Strictly official regular-session closing prices only (16:05 ET cutoff in
  America/New_York; never leaks intraday, pre-market, or after-hours quotes).
- Preserves semantic-section merging, header alignment, dual OpenPositions dedup,
  backups/flex-YYYYMMDD.csv archiving, and ndcdyn Flex Web Service v3 endpoints.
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
                    "qDate": r.get("ReportDate") or max_pos_date,
                    "qSrc": "Flex",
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

    # Compute all-time peak simultaneous share count (allTimeMaxPos) and
    # all-time weighted average exit price (allTimeAvgExitPx) across the entire
    # trading lifecycle of each closed stock.
    stk_trades_by_sym = defaultdict(list)
    for tr in ledger:
        if tr.get("ac") == "STK" and tr.get("code") in ("BUY", "SELL"):
            s = (tr.get("sym") or "").strip()
            if s:
                stk_trades_by_sym[s].append(tr)

    def _txid_sort_key(tr):
        raw = str(tr.get("txid") or "").strip()
        try:
            tid = int(raw)
        except ValueError:
            tid = 0
        return (str(tr.get("dt") or tr.get("rd") or ""), tid)

    def _all_time_exit_metrics(trades):
        ordered = sorted(trades, key=_txid_sort_key)
        bal = 0.0
        all_max = 0.0
        total_sell_qty = 0.0
        total_sell_proc = 0.0
        last_exit = ""
        for tr in ordered:
            qty = float(tr.get("qty") or 0.0)
            px = float(tr.get("px") or 0.0)
            bal = round(bal + qty, 6)
            if bal > all_max:
                all_max = bal
            if tr.get("code") == "SELL" and qty < 0 and px > 0:
                aq = abs(qty)
                total_sell_qty += aq
                total_sell_proc += aq * px
                td = str(tr.get("dt") or tr.get("rd") or "")
                if td > last_exit:
                    last_exit = td
        # Fallback if position started before ledger window (peak balance never exceeded 0)
        eff_max = all_max if all_max > 0 else total_sell_qty
        return {
            "allTimeMaxPos": eff_max,
            "totalSoldQty": total_sell_qty,
            "sellProc": total_sell_proc,
            "lastExit": last_exit,
        }

    open_stk_syms = {p["sym"].strip() for p in positions if p.get("ac") == "STK" and abs(p.get("qty", 0)) > 1e-6}
    closed_exits = []
    for sym, info in stk_sells.items():
        if sym in open_stk_syms or info["qty"] <= 0:
            continue
        met = _all_time_exit_metrics(stk_trades_by_sym.get(sym, []))
        if met["totalSoldQty"] > 0 and met["allTimeMaxPos"] > 0:
            avg_exit = round(met["sellProc"] / met["totalSoldQty"], 4)
            all_max_pos = round(met["allTimeMaxPos"], 4)
            tot_sold = round(met["totalSoldQty"], 4)
            last_exit = met["lastExit"] or info["lastExit"]
        else:
            avg_exit = round(info["proceeds"] / info["qty"], 4)
            all_max_pos = round(info["qty"], 4)
            tot_sold = round(info["qty"], 4)
            last_exit = info["lastExit"]
        if all_max_pos > tot_sold:
            all_max_pos = tot_sold
        closed_exits.append({
            "sym": sym,
            "lastExit": last_exit,
            # soldQty carries allTimeMaxPos so existing template.html computes (curPx - avgExitPx) * allTimeMaxPos directly
            "soldQty": all_max_pos,
            "allTimeMaxPos": all_max_pos,
            "totalSoldQty": tot_sold,
            "avgExitPx": avg_exit,
            "realized": round(info["realized"], 2),
            "curPx": None,
            "curDate": "",
            "missed": None,
            "missedPct": None,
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


def _norm_ymd(val: str) -> str:
    """Normalize date string to YYYYMMDD if possible, else empty string."""
    digits = re.sub(r"[^0-9]", "", str(val or ""))
    return digits[:8] if len(digits) >= 8 else ""


def load_existing_html_quotes(output_path: str) -> dict:
    """Load existing per-position (px, prevPx, qDate, qSrc) and navSeries from index.html for monotonic anti-regression."""
    if not output_path or not os.path.exists(output_path):
        return {"positions": {}, "navSeries": []}
    try:
        with open(output_path, "r", encoding="utf-8") as f:
            html = f.read()
        m = re.search(r"const\s+INITIAL_DATA\s*=\s*(\{.*?\});\s*</script>", html, re.S)
        if not m:
            m = re.search(r"INITIAL_DATA\s*=\s*(\{.*?\});", html, re.S)
        if not m:
            return {"positions": {}, "navSeries": []}
        data = json.loads(m.group(1))
        pos_map = {}
        for p in data.get("positions", []):
            sym = (p.get("sym") or "").strip()
            qd = _norm_ymd(p.get("qDate") or data.get("cutoffDate") or "")
            if sym and p.get("px") is not None and qd:
                pos_map[sym] = {
                    "px": float(p["px"]),
                    "prevPx": p.get("prevPx"),
                    "qDate": qd,
                    "qSrc": p.get("qSrc") or "",
                }
        return {"positions": pos_map, "navSeries": data.get("navSeries", [])}
    except Exception as exc:
        print(f"Warning: could not read existing HTML snapshot ({exc}); proceeding without anti-regression cache.")
        return {"positions": {}, "navSeries": []}


def fetch_nasdaq_close_fast(sym: str, expected_dt: str, timeout: int = 8):
    """Single fast Nasdaq historical official daily close lookup (strictly <= expected_dt, never intraday)."""
    now_ny = datetime.datetime.now(NY_TZ)
    from_dt = (now_ny.date() - datetime.timedelta(days=10)).strftime("%Y-%m-%d")
    headers = nasdaq_headers()
    for asset_class in ("stocks", "etf"):
        hist_url = f"https://api.nasdaq.com/api/quote/{sym}/historical?assetclass={asset_class}&fromdate={from_dt}&limit=5"
        try:
            req = urllib.request.Request(hist_url, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                body = json.loads(resp.read().decode("utf-8"))
            rows = (((body or {}).get("data") or {}).get("tradesTable") or {}).get("rows") or []
            if not rows:
                continue
            for i, row in enumerate(rows):
                close_px = parse_price_str(row.get("close"))
                q_date = parse_nasdaq_date(row.get("date") or "")
                if close_px and q_date and q_date <= expected_dt:
                    prev_px = parse_price_str(rows[i + 1].get("close")) if (i + 1) < len(rows) else None
                    return {
                        "price": round(close_px, 4),
                        "prevClose": round(prev_px, 4) if prev_px else None,
                        "quoteDate": q_date,
                        "source": "Nasdaq-Close",
                    }
        except Exception as exc:
            print(f"  Nasdaq fallback skipped for {sym} ({asset_class}): {exc}")
            return None
    return None


def _extract_closes_from_df(df, expected_dt: str):
    """Extract (close, prev_close, quote_date) from a yfinance OHLCV DataFrame, strictly <= expected_dt in NY_TZ."""
    if df is None or getattr(df, "empty", True):
        return None
    if "Close" not in df.columns:
        return None
    closes = df["Close"]
    # If DataFrame slice accidentally returned a DataFrame (multi-col), squeeze first col
    if getattr(closes, "ndim", 1) > 1:
        closes = closes.iloc[:, 0]
    closes = closes.dropna()
    if closes.empty:
        return None

    # Normalize index to America/New_York date string YYYYMMDD
    idx = closes.index
    try:
        if getattr(idx, "tz", None) is not None:
            idx_ny = idx.tz_convert(NY_TZ)
        else:
            idx_ny = idx
        date_strs = idx_ny.strftime("%Y%m%d")
    except Exception:
        date_strs = [str(x)[:10].replace("-", "") for x in idx]

    valid = []
    for dt_s, val in zip(date_strs, closes.tolist()):
        try:
            fval = float(val)
        except (TypeError, ValueError):
            continue
        if fval > 0 and dt_s <= expected_dt:
            valid.append((dt_s, fval))

    if not valid:
        return None

    valid.sort(key=lambda x: x[0])
    # Deduplicate same date keeping last
    dedup = []
    for dt_s, fval in valid:
        if dedup and dedup[-1][0] == dt_s:
            dedup[-1] = (dt_s, fval)
        else:
            dedup.append((dt_s, fval))

    quote_date, close_px = dedup[-1]
    prev_px = dedup[-2][1] if len(dedup) >= 2 else None
    return {
        "price": round(close_px, 4),
        "prevClose": round(prev_px, 4) if prev_px and prev_px > 0 else None,
        "quoteDate": quote_date,
        "source": "yfinance-Close",
    }


def fetch_yahoo_close(sym: str, expected_dt: str | None = None):
    """Fetch official completed regular-session close for one symbol via yfinance history (strictly <= expected_dt)."""
    try:
        import yfinance as yf
    except ImportError as exc:
        print(f"Warning: yfinance not available for {sym}: {exc}")
        return None

    now_ny = datetime.datetime.now(NY_TZ)
    expected_close_dt = expected_dt or last_completed_us_trading_date(now_ny)
    try:
        hist = yf.Ticker(sym).history(period="10d", auto_adjust=False)
        return _extract_closes_from_df(hist, expected_close_dt)
    except Exception as exc:
        print(f"Warning: yfinance retry failed for {sym}: {exc}")
        return None


def fetch_yahoo_batch_closes(symbols: list, expected_dt: str | None = None) -> dict:
    """
    Fetch official completed regular-session closes for all symbols in ONE batched yf.download() call.
    For any ticker missing expected_dt in the batch result, perform ONE targeted retry with 1s backoff.
    Never silently swallows exceptions; logs explicit STALE warnings if any ticker lags behind expected_dt.
    """
    clean_syms = sorted(set(s.strip() for s in symbols if s and s.strip()))
    if not clean_syms:
        return {}

    now_ny = datetime.datetime.now(NY_TZ)
    expected_close_dt = expected_dt or last_completed_us_trading_date(now_ny)

    try:
        import yfinance as yf
    except ImportError as exc:
        print(f"Warning: yfinance not available for batch download: {exc}")
        return {}

    print(f"Batch downloading official closes via yf.download() for {len(clean_syms)} symbols (cutoff <= {expected_close_dt})...")
    t0 = time.time()
    results = {}
    batch_df = None
    try:
        batch_df = yf.download(
            tickers=clean_syms if len(clean_syms) > 1 else clean_syms[0],
            period="10d",
            interval="1d",
            auto_adjust=False,
            threads=False,
            progress=False,
            group_by="ticker",
        )
    except Exception as exc:
        print(f"Warning: yf.download() batch request failed ({exc}); will try targeted per-symbol fetch.")

    if batch_df is not None and not getattr(batch_df, "empty", True):
        cols = getattr(batch_df, "columns", None)
        is_multi = hasattr(cols, "nlevels") and cols.nlevels >= 2
        for sym in clean_syms:
            sub_df = None
            try:
                if not is_multi:
                    if len(clean_syms) == 1:
                        sub_df = batch_df
                else:
                    lvl0 = set(cols.get_level_values(0))
                    lvl1 = set(cols.get_level_values(1))
                    if sym in lvl0:
                        sub_df = batch_df[sym]
                    elif sym in lvl1:
                        sub_df = batch_df.xs(sym, axis=1, level=1)
                q = _extract_closes_from_df(sub_df, expected_close_dt)
                if q:
                    results[sym] = q
            except Exception as exc:
                print(f"Warning: failed parsing batch bar for {sym}: {exc}")

    elapsed = time.time() - t0
    fresh_cnt = sum(1 for q in results.values() if q.get("quoteDate") == expected_close_dt)
    print(f"Batch yf.download() finished in {elapsed:.1f}s: {fresh_cnt}/{len(clean_syms)} fresh ({expected_close_dt}), {len(results)}/{len(clean_syms)} total.")

    # Targeted single retry ONLY for tickers missing from batch or lagging behind expected_close_dt
    retry_syms = [
        sym for sym in clean_syms
        if sym not in results or results[sym].get("quoteDate", "") < expected_close_dt
    ]
    if retry_syms:
        print(f"Performing single targeted retry for {len(retry_syms)} missing/stale symbols: {', '.join(retry_syms)}")
        for idx, sym in enumerate(retry_syms):
            if idx > 0:
                time.sleep(1.0)
            else:
                time.sleep(1.0)
            rq = fetch_yahoo_close(sym, expected_dt=expected_close_dt)
            if rq and rq.get("quoteDate", "") <= expected_close_dt:
                prev = results.get(sym)
                if not prev or rq["quoteDate"] > prev["quoteDate"]:
                    results[sym] = rq
                elif rq["quoteDate"] == prev["quoteDate"] and not prev.get("prevClose") and rq.get("prevClose"):
                    prev["prevClose"] = rq["prevClose"]

    # Targeted Nasdaq fallback ONLY for symbols still lagging behind expected_close_dt
    lagging_syms = [
        sym for sym in clean_syms
        if sym in results and results[sym].get("quoteDate", "") < expected_close_dt
    ]
    if lagging_syms:
        print(f"Trying single fast Nasdaq official-close fallback (8s timeout) for {len(lagging_syms)} lagging symbols: {', '.join(lagging_syms)}")
        for sym in lagging_syms:
            nq = fetch_nasdaq_close_fast(sym, expected_close_dt, timeout=8)
            if nq and nq.get("quoteDate", "") <= expected_close_dt:
                prev = results.get(sym)
                if not prev or nq["quoteDate"] > prev["quoteDate"]:
                    results[sym] = nq
                elif nq["quoteDate"] == prev["quoteDate"] and not prev.get("prevClose") and nq.get("prevClose"):
                    prev["prevClose"] = nq["prevClose"]

    # Explicit STALE warnings (never silently mask lagged prices)
    stale_list = []
    missing_list = []
    for sym in clean_syms:
        q = results.get(sym)
        if not q:
            missing_list.append(sym)
        elif q.get("quoteDate", "") < expected_close_dt:
            stale_list.append(f"{sym}({q['quoteDate']})")
    if stale_list:
        print(f"WARNING [STALE]: lagging behind {expected_close_dt}: {', '.join(stale_list)}")
    if missing_list:
        print(f"WARNING [MISSING]: no regular close available: {', '.join(missing_list)}")

    return results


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
    """Fetch latest option price via yfinance option_chain (lastPrice or bid/ask mid). Never called during regular session."""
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
    except Exception as exc:
        print(f"Warning: yfinance option fetch failed for {sym}: {exc}")
        return None


def fetch_market_quotes(positions: list, flex_date: str = "", preloaded_batch: dict | None = None) -> dict:
    """
    Fetch official regular-session closing prices for open holdings ONLY when IBKR Flex
    does not yet cover expected_dt. Once flex_date >= expected_dt, Flex is authoritative.
    """
    stk_syms = sorted(set(p["sym"].strip() for p in positions if p.get("ac") == "STK" and p.get("sym")))
    opt_syms = sorted(set(p["sym"].strip() for p in positions if p.get("ac") == "OPT" and p.get("sym")))
    if not stk_syms and not opt_syms:
        return {}

    expected_dt = last_completed_us_trading_date()
    if flex_date and flex_date >= expected_dt:
        print(f"Flex ({flex_date}) covers expected trading day ({expected_dt}); using official Flex valuation for ALL open holdings (skipping third-party overrides).")
        return {}

    quotes = {}
    batch = preloaded_batch if preloaded_batch is not None else fetch_yahoo_batch_closes(stk_syms, expected_dt=expected_dt)
    for sym in stk_syms:
        q = batch.get(sym)
        if q:
            quotes[sym] = q
            flag = " [STALE]" if q.get("quoteDate", "") < expected_dt else ""
            print(f"  {sym}: ${q['price']:.2f} (closeDate={q['quoteDate']}, prev={q.get('prevClose')}, src={q['source']}){flag}")
        else:
            print(f"  {sym}: no regular close available (keeping Flex valuation)")

    if is_us_regular_session_open():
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
    expected_dt = last_completed_us_trading_date()
    eff_end = min(end_ymd, expected_dt)
    start_dt = f"{start_ymd[:4]}-{start_ymd[4:6]}-{start_ymd[6:8]}"
    end_dt_obj = datetime.datetime.strptime(eff_end, "%Y%m%d").date() + datetime.timedelta(days=2)
    end_dt = end_dt_obj.strftime("%Y-%m-%d")

    try:
        import yfinance as yf
        hist = yf.Ticker("^GSPC").history(start=start_dt, end=end_dt, auto_adjust=False)
        if hist is not None and not hist.empty:
            closes = hist["Close"].dropna()
            idx = closes.index
            idx_ny = idx.tz_convert(NY_TZ) if getattr(idx, "tz", None) is not None else idx
            out = []
            for dt_obj, val in zip(idx_ny, closes.tolist()):
                d_s = dt_obj.strftime("%Y%m%d")
                if float(val) > 0 and d_s <= expected_dt:
                    out.append({"d": d_s, "c": round(float(val), 2)})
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
            if d_str and c_px and d_str <= expected_dt:
                out.append({"d": d_str, "c": round(c_px, 2)})
        if out:
            print(f"Fetched SPY (Nasdaq fallback) history: {len(out)} days")
            return out
    except Exception as exc:
        print(f"Warning: SPY Nasdaq fallback failed ({exc})")
    return []


def fetch_closed_exit_quotes(closed_exits: list, max_items: int | None = None, preloaded_batch: dict | None = None) -> None:
    """Populate latest official regular closing prices for all closed stock positions via batch yf.download()."""
    targets = closed_exits[:max_items] if max_items else closed_exits
    if not targets:
        return
    expected_dt = last_completed_us_trading_date()
    syms = [item["sym"].strip() for item in targets if item.get("sym")]
    batch = preloaded_batch if preloaded_batch is not None else fetch_yahoo_batch_closes(syms, expected_dt=expected_dt)
    ok, missing, stale = 0, [], []
    for item in targets:
        sym = (item.get("sym") or "").strip()
        q = batch.get(sym)
        if q:
            item["curPx"] = q["price"]
            item["curDate"] = q["quoteDate"]
            eff_qty = item.get("allTimeMaxPos") or item.get("soldQty") or 0
            eff_avg = item.get("avgExitPx") or 0
            if eff_qty > 0 and eff_avg > 0 and q.get("price"):
                item["missed"] = round((q["price"] - eff_avg) * eff_qty, 2)
                item["missedPct"] = round((q["price"] / eff_avg - 1.0) * 100.0, 2)
            ok += 1
            if q.get("quoteDate", "") < expected_dt:
                stale.append(f"{sym}({q['quoteDate']})")
        else:
            missing.append(sym)
    missing.sort()
    stale.sort()
    print(
        f"Closed symbols quotes: {ok}/{len(targets)} fetched"
        + (f"; stale: {', '.join(stale)}" if stale else "")
        + (f"; unavailable: {', '.join(missing)}" if missing else "")
    )


def _load_prev_flex_marks(backups_dir: str, flex_dt: str) -> tuple[str, dict]:
    """
    Find the most recent backups/flex-YYYYMMDD.csv strictly older than flex_dt
    and extract OpenPositions SUMMARY MarkPrice values keyed by stripped symbol.
    """
    target_dt = _norm_ymd(flex_dt)
    if not backups_dir or not os.path.isdir(backups_dir) or not target_dt:
        return "", {}
    candidates = []
    for fname in os.listdir(backups_dir):
        m = re.match(r"^flex-(\d{8})\.csv$", fname)
        if m and m.group(1) < target_dt:
            candidates.append((m.group(1), os.path.join(backups_dir, fname)))
    if not candidates:
        return "", {}
    candidates.sort(key=lambda x: x[0], reverse=True)
    prev_dt, prev_path = candidates[0]
    marks = {}
    try:
        with open(prev_path, "r", encoding="utf-8-sig") as f:
            hdr = None
            for row in csv.reader(f):
                if not row:
                    continue
                if "MarkPrice" in row and "FifoPnlUnrealized" in row and "ReportDate" in row:
                    hdr = row
                    continue
                if hdr and len(row) == len(hdr):
                    d = dict(zip(hdr, row))
                    if d.get("LevelOfDetail") == "SUMMARY" and _norm_ymd(d.get("ReportDate")) == prev_dt:
                        sym = (d.get("Symbol") or "").strip()
                        try:
                            mp = float(d.get("MarkPrice") or 0)
                        except (TypeError, ValueError):
                            mp = 0.0
                        if sym and mp > 0:
                            marks[sym] = round(mp, 4)
    except Exception as exc:
        print(f"Warning: failed reading previous Flex marks from {prev_path}: {exc}")
        return "", {}
    return prev_dt, marks


def backfill_prev_px(
    positions: list,
    flex_dt: str,
    backups_dir: str = BACKUPS_DIR,
    batch_quotes: dict | None = None,
    existing_snapshot: dict | None = None,
) -> list[str]:
    """
    Backfill prevPx for every open position (STK, ETF, OPT) WITHOUT overwriting
    authoritative Flex px / val / unrPnl / qDate / qSrc.
    Priority:
      1) Previous trading day's official Flex MarkPrice from backups/flex-<prev>.csv
      2) batch_quotes prevClose (same day) or price (older day)
      3) Existing index.html snapshot prevPx (same day) or px (older day)
    Returns list of open STK symbols still missing prevPx (if caller wants to fetch).
    """
    prev_dt, prev_marks = _load_prev_flex_marks(backups_dir, flex_dt)
    ex_pos_map = (existing_snapshot or {}).get("positions", {})
    filled_flex, filled_other, still_missing_stk = 0, 0, []
    cur_dt = _norm_ymd(flex_dt)

    for p in positions:
        if p.get("prevPx") and float(p["prevPx"]) > 0:
            continue
        sym = (p.get("sym") or "").strip()
        # Priority 1: official prior Flex MarkPrice
        if sym in prev_marks and prev_marks[sym] > 0:
            p["prevPx"] = prev_marks[sym]
            filled_flex += 1
            continue
        # Priority 2: batch_quotes
        q = (batch_quotes or {}).get(sym)
        if q:
            q_dt = _norm_ymd(q.get("quoteDate"))
            if q_dt == cur_dt and q.get("prevClose") and float(q["prevClose"]) > 0:
                p["prevPx"] = round(float(q["prevClose"]), 4)
                filled_other += 1
                continue
            if q_dt and cur_dt and q_dt < cur_dt and q.get("price") and float(q["price"]) > 0:
                p["prevPx"] = round(float(q["price"]), 4)
                filled_other += 1
                continue
        # Priority 3: existing HTML snapshot
        ex = ex_pos_map.get(sym)
        if ex:
            ex_dt = _norm_ymd(ex.get("qDate"))
            if ex_dt == cur_dt and ex.get("prevPx") and float(ex["prevPx"]) > 0:
                p["prevPx"] = round(float(ex["prevPx"]), 4)
                filled_other += 1
                continue
            if ex_dt and cur_dt and ex_dt < cur_dt and ex.get("px") and float(ex["px"]) > 0:
                p["prevPx"] = round(float(ex["px"]), 4)
                filled_other += 1
                continue
        if p.get("ac") == "STK":
            still_missing_stk.append(sym)

    if prev_dt:
        print(f"Backfilled prevPx from Flex ({prev_dt}): {filled_flex}/{len(positions)} positions (fallback: {filled_other}, missing STK: {len(still_missing_stk)}).")
    return still_missing_stk


def apply_quotes_to_payload(payload: dict, quotes: dict, existing_snapshot: dict | None = None) -> dict:
    """
    Overlay latest regular closing prices onto positions, NAV series, and Change in NAV.
    - Enforces monotonic anti-regression ([KEEP_NEWER]): never overwrites a holding's
      existing fresher qDate with an older quoteDate (same-day upgrade IS allowed).
    - Computes global cutoffDate strictly from Flex or open STK/ETF holdings so an
      option quote defaulting to expected_dt never inflates cutoffDate ahead of stocks.
    """
    nav_series = payload.get("navSeries", [])
    chg_series = payload.get("chgSeries", [])
    positions = payload.get("positions", [])
    if not nav_series or not positions:
        return payload

    ex_pos_map = (existing_snapshot or {}).get("positions", {})
    ex_nav_list = (existing_snapshot or {}).get("navSeries", [])

    flex_latest = nav_series[-1]
    flex_dt = _norm_ymd(flex_latest["d"])
    flex_pos_sum = sum(p["val"] for p in positions)

    live_stk = 0.0
    live_opt = 0.0
    latest_stk_q_date = flex_dt
    sources_used = set()
    any_applied = False

    for p in positions:
        sym = p["sym"].strip()
        mult = round(abs(p["val"] / (p["qty"] * p["px"]))) if (p["qty"] and p["px"]) else (100 if p["ac"] == "OPT" else 1)
        mult = max(mult, 1)

        cand_px = p["px"]
        cand_prev = p.get("prevPx")
        cand_qd = _norm_ymd(p.get("qDate") or flex_dt)
        cand_src = p.get("qSrc") or "Flex"

        q = (quotes or {}).get(sym)
        if q:
            cand_px = q["price"]
            cand_prev = q.get("prevClose")
            cand_qd = _norm_ymd(q.get("quoteDate") or flex_dt)
            cand_src = q["source"]

        # Monotonic anti-regression lock: keep existing fresher quote if cand_qd < ex_qd
        ex = ex_pos_map.get(sym)
        ex_qd = _norm_ymd(ex.get("qDate")) if ex else ""
        if ex and ex_qd and cand_qd and cand_qd < ex_qd:
            eff_px = float(ex["px"])
            eff_prev = ex.get("prevPx")
            eff_qd = ex_qd
            eff_src = ex.get("qSrc") or cand_src
            print(f"  [KEEP_NEWER] {sym}: keeping {ex_qd} (${eff_px:.2f}) over stale {cand_qd} (${cand_px:.2f})")
            eff_val = round(p["qty"] * eff_px * mult, 4)
            delta = eff_val - p["val"]
            p["px"] = eff_px
            p["prevPx"] = eff_prev
            p["val"] = eff_val
            p["unrPnl"] = round(p["unrPnl"] + delta, 4)
            p["qSrc"] = eff_src
            p["qDate"] = eff_qd
            sources_used.add(eff_src)
            any_applied = True
        elif q:
            eff_val = round(p["qty"] * cand_px * mult, 4)
            delta = eff_val - p["val"]
            p["px"] = cand_px
            p["prevPx"] = cand_prev
            p["val"] = eff_val
            p["unrPnl"] = round(p["unrPnl"] + delta, 4)
            p["qSrc"] = cand_src
            p["qDate"] = cand_qd
            sources_used.add(cand_src)
            any_applied = True
        else:
            p["qDate"] = cand_qd
            if cand_src:
                sources_used.add(cand_src)

        if p["ac"] == "OPT":
            live_opt += p["val"]
        else:
            live_stk += p["val"]
            # Global cutoffDate advances strictly from open STK/ETF holdings (never OPT alone)
            if p.get("qDate") and _norm_ymd(p["qDate"]) > latest_stk_q_date:
                latest_stk_q_date = _norm_ymd(p["qDate"])

    if not any_applied and not quotes:
        return payload

    latest_q_date = latest_stk_q_date
    live_pos_sum = sum(p["val"] for p in positions)
    nav_delta = round(live_pos_sum - flex_pos_sum, 4)

    # Preserve any intermediate NAV days recorded in previous index.html between flex_dt and latest_q_date
    if ex_nav_list:
        existing_nav_dates = {_norm_ymd(x.get("d")) for x in nav_series}
        for row in ex_nav_list:
            rd = _norm_ymd(row.get("d"))
            if rd and rd > flex_dt and rd < latest_q_date and rd not in existing_nav_dates:
                nav_series.append(row)
                existing_nav_dates.add(rd)
        nav_series.sort(key=lambda x: _norm_ymd(x.get("d")))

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
        expected_dt = last_completed_us_trading_date()
        flex_dt = payload.get("flexDate", "")
        positions = payload.get("positions", [])
        closed_exits = payload.get("closedExits", [])

        closed_syms = [item["sym"].strip() for item in closed_exits if item.get("sym")]
        if flex_dt and flex_dt >= expected_dt:
            # Late run: IBKR Flex is authoritative for all open holdings, options, NAV, and PnL
            print(f"IBKR Flex ({flex_dt}) is up to date (>= {expected_dt}); keeping official Flex data for holdings/options/NAV/PnL.")
            existing_snapshot = load_existing_html_quotes(OUTPUT_PATH)
            missing_prev_stk = backfill_prev_px(positions, flex_dt, backups_dir=BACKUPS_DIR, existing_snapshot=existing_snapshot)
            fetch_syms = sorted(set(closed_syms + missing_prev_stk))
            batch_quotes = fetch_yahoo_batch_closes(fetch_syms, expected_dt=expected_dt) if fetch_syms else {}
            if missing_prev_stk:
                backfill_prev_px(positions, flex_dt, backups_dir=BACKUPS_DIR, batch_quotes=batch_quotes, existing_snapshot=existing_snapshot)
            payload["quoteSource"] = "Flex"
            payload["lastUpdatedUtc"] = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
            fetch_closed_exit_quotes(closed_exits, preloaded_batch=batch_quotes)
        else:
            # Early run (before Flex settles): ONE batched yf.download() for open STK/ETF + closed symbols
            open_stk_syms = [p["sym"].strip() for p in positions if p.get("ac") == "STK" and p.get("sym")]
            batch_quotes = fetch_yahoo_batch_closes(open_stk_syms + closed_syms, expected_dt=expected_dt)
            quotes = fetch_market_quotes(positions, flex_date=flex_dt, preloaded_batch=batch_quotes)
            existing_snapshot = load_existing_html_quotes(OUTPUT_PATH)
            payload = apply_quotes_to_payload(payload, quotes, existing_snapshot=existing_snapshot)
            fetch_closed_exit_quotes(closed_exits, preloaded_batch=batch_quotes)

        nav_s = payload.get("navSeries", [])
        if nav_s:
            payload["sp500Series"] = fetch_sp500_history(nav_s[0]["d"], payload.get("cutoffDate") or nav_s[-1]["d"])

    build_html(payload, TEMPLATE_PATH, OUTPUT_PATH)


if __name__ == "__main__":
    main()
