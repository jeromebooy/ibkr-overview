#!/usr/bin/env python3
"""
Daily IBKR Overview Updater
- Parses kay-ledger.csv (or optionally fetches latest Flex CSV via IBKR Flex Web Service
  when IBKR_FLEX_TOKEN and IBKR_FLEX_QUERY_ID are provided).
- Fetches latest daily US market closing prices via yfinance (no API key required).
- Recalculates NAV, daily change, TWR, and position valuations, and injects the updated
  dataset into index.html from template.html.
"""

import argparse
import csv
import datetime
import json
import os
import sys
import time
import urllib.request
import xml.etree.ElementTree as ET
from collections import defaultdict


BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CSV_PATH = os.path.join(BASE_DIR, "kay-ledger.csv")
TEMPLATE_PATH = os.path.join(BASE_DIR, "template.html")
OUTPUT_PATH = os.path.join(BASE_DIR, "index.html")


def num(v):
    try:
        return round(float(v), 4) if v not in ("", None) else 0.0
    except (ValueError, TypeError):
        return 0.0


def maybe_fetch_ibkr_flex(csv_path: str) -> bool:
    """Optionally download fresh Flex CSV using IBKR Flex Web Service v3."""
    token = os.environ.get("IBKR_FLEX_TOKEN", "").strip()
    query_id = os.environ.get("IBKR_FLEX_QUERY_ID", "").strip()
    if not token or not query_id:
        return False

    print("Fetching latest Flex statement from IBKR Flex Web Service...")
    send_url = (
        f"https://gdcdyn.interactivebrokers.com/Universal/servlet/"
        f"FlexStatementService.SendRequest?t={token}&q={query_id}&v=3"
    )
    req = urllib.request.Request(send_url, headers={"User-Agent": "IBKR-Overview/1.0"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        xml_data = resp.read()
    root = ET.fromstring(xml_data)
    status = root.findtext("Status")
    if status != "Success":
        err_msg = root.findtext("ErrorMessage") or "Unknown error"
        print(f"Warning: IBKR Flex SendRequest failed ({err_msg}); keeping existing kay-ledger.csv.")
        return False

    ref_code = root.findtext("ReferenceCode")
    base_url = root.findtext("Url") or "https://gdcdyn.interactivebrokers.com/Universal/servlet/FlexStatementService.GetStatement"
    get_url = f"{base_url}?q={ref_code}&t={token}&v=3"

    for attempt in range(5):
        time.sleep(3)
        req2 = urllib.request.Request(get_url, headers={"User-Agent": "IBKR-Overview/1.0"})
        with urllib.request.urlopen(req2, timeout=60) as resp2:
            content = resp2.read().decode("utf-8-sig", errors="replace")
        if content.lstrip().startswith("<"):
            # Might still be generating
            continue
        if "ClientAccountID" in content:
            with open(csv_path, "w", encoding="utf-8") as f:
                f.write(content)
            print("Successfully updated kay-ledger.csv from IBKR Flex Web Service.")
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
        elif "FifoPnlRealized" in h_set and "TradeDate" in h_set:
            for r in rows:
                d = dict(zip(hdr, r))
                if d.get("LevelOfDetail") and d.get("LevelOfDetail") != "EXECUTION":
                    continue
                ac = d.get("AssetClass", "")
                if ac == "CASH":
                    continue
                sym = d.get("UnderlyingSymbol") or d.get("Symbol") or ""
                if not sym:
                    continue
                key = (sym, ac)
                if key not in realized_map:
                    realized_map[key] = {"sym": sym, "ac": ac, "realized": 0.0, "trades": 0}
                realized_map[key]["realized"] += float(d.get("FifoPnlRealized") or 0)
                realized_map[key]["trades"] += 1

    nav_series = [nav_map[k] for k in sorted(nav_map.keys())]
    chg_series = [chg_map[k] for k in sorted(chg_map.keys())]

    positions = []
    if pos_rows:
        max_pos_date = max(r.get("ReportDate", "") for r in pos_rows)
        for r in pos_rows:
            if r.get("ReportDate") == max_pos_date and r.get("LevelOfDetail") == "SUMMARY":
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
        {"sym": v["sym"], "ac": v["ac"], "realized": round(v["realized"], 2), "trades": v["trades"]}
        for v in realized_map.values()
        if abs(v["realized"]) >= 0.01
    ]
    realized_by_sym.sort(key=lambda x: x["realized"], reverse=True)

    return {
        "account": account,
        "cutoffDate": nav_series[-1]["d"] if nav_series else "",
        "navSeries": nav_series,
        "chgSeries": chg_series,
        "ledger": ledger,
        "positions": positions,
        "realizedBySym": realized_by_sym,
    }


def fetch_yfinance_quotes(positions: list) -> dict:
    """Fetch latest daily closing prices for STK positions via yfinance (no API key)."""
    try:
        import yfinance as yf
    except ImportError:
        print("yfinance not installed; skipping live quote fetch.")
        return {}

    stk_syms = sorted(set(p["sym"].strip() for p in positions if p.get("ac") == "STK" and p.get("sym")))
    if not stk_syms:
        return {}

    print(f"Fetching daily closing prices via yfinance for: {', '.join(stk_syms)}")
    quotes = {}
    for sym in stk_syms:
        try:
            hist = yf.Ticker(sym).history(period="5d", auto_adjust=False)
            if hist is None or hist.empty:
                continue
            closes = hist["Close"].dropna()
            if len(closes) == 0:
                continue
            last_px = float(closes.iloc[-1])
            prev_px = float(closes.iloc[-2]) if len(closes) >= 2 else None
            last_dt = closes.index[-1].strftime("%Y%m%d")
            if last_px > 0:
                quotes[sym] = {
                    "price": round(last_px, 4),
                    "prevClose": round(prev_px, 4) if prev_px and prev_px > 0 else None,
                    "quoteDate": last_dt,
                    "source": "live",
                }
                print(f"  {sym}: ${last_px:.2f} (date={last_dt})")
        except Exception as exc:
            print(f"  {sym}: skipped ({exc})")

    return quotes


def apply_quotes_to_payload(payload: dict, quotes: dict) -> dict:
    """Overlay latest market closing prices onto positions, NAV series, and Change in NAV."""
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
            p["val"] = eff_val
            p["unrPnl"] = round(p["unrPnl"] + delta, 4)
            if q.get("quoteDate") and q["quoteDate"] > latest_q_date:
                latest_q_date = q["quoteDate"]
        if p["ac"] == "OPT":
            live_opt += p["val"]
        else:
            live_stk += p["val"]

    live_pos_sum = sum(p["val"] for p in positions)
    nav_delta = round(live_pos_sum - flex_pos_sum, 4)
    if abs(nav_delta) < 1e-6 and latest_q_date == flex_latest["d"]:
        return payload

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

    payload["cutoffDate"] = latest_q_date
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
    print(f"Built {output_path} ({len(html):,} chars), cutoffDate={payload.get('cutoffDate')}")


def main():
    parser = argparse.ArgumentParser(description="Update IBKR overview dashboard")
    parser.add_argument("--offline", action="store_true", help="Skip Flex Web Service and yfinance calls")
    args = parser.parse_args()

    if not args.offline:
        maybe_fetch_ibkr_flex(CSV_PATH)

    payload = parse_ibkr_csv(CSV_PATH)
    if not args.offline:
        quotes = fetch_yfinance_quotes(payload.get("positions", []))
        payload = apply_quotes_to_payload(payload, quotes)

    build_html(payload, TEMPLATE_PATH, OUTPUT_PATH)


if __name__ == "__main__":
    main()
