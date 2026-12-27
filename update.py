#!/usr/bin/env python3
"""
Daily IBKR Overview Updater (v11)
- Two-run architecture (Early run via yfinance official regular-session closes;
  Late run via authoritative IBKR Flex Web Service v3 settlement).
- Built-in NYSE holiday calendar (2025-2030) + strict 16:05 ET regular-session
  cutoff in America/New_York.
- Privacy-first ingestion: strips PII columns and redacts holder name/email/raw
  account ID before writing kay-ledger.csv, prunes unused IBKR Flex sections
  (~75% smaller), and replaces git-committed raw CSV backups with lightweight
  prev-flex-marks.json (~1 KB) + optional ephemeral artifact archive.
- Outputs dist/ (index.html + lazy-loaded ledger.json + styles.css + favicon.svg)
  and tracks latest-snapshot.json to skip redundant no-op commits/deploys.
"""

import argparse
import csv
import datetime
import hashlib
import io
import json
import os
import re
import shutil
import time
import urllib.request
import xml.etree.ElementTree as ET
from collections import OrderedDict, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from zoneinfo import ZoneInfo


BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CSV_PATH = os.path.join(BASE_DIR, "kay-ledger.csv")
TEMPLATE_PATH = os.path.join(BASE_DIR, "template.html")
STYLES_PATH = os.path.join(BASE_DIR, "styles.css")
DIST_DIR = os.path.join(BASE_DIR, "dist")
PREV_MARKS_PATH = os.path.join(BASE_DIR, "prev-flex-marks.json")
SNAPSHOT_PATH = os.path.join(BASE_DIR, "latest-snapshot.json")
LEGACY_BACKUPS_DIR = os.path.join(BASE_DIR, "backups")
NY_TZ = ZoneInfo("America/New_York")

# Official NYSE full-day market closures (2025-2030)
NYSE_HOLIDAYS = {
    # 2025
    "20250101", "20250109", "20250120", "20250217", "20250418",
    "20250526", "20250619", "20250704", "20250901", "20251127", "20251225",
    # 2026
    "20260101", "20260119", "20260216", "20260403", "20260525",
    "20260619", "20260703", "20260907", "20261126", "20261225",
    # 2027
    "20270101", "20270118", "20270215", "20270326", "20270531",
    "20270618", "20270705", "20270906", "20271125", "20271224",
    # 2028
    "20280117", "20280221", "20280414", "20280529", "20280619",
    "20280704", "20280904", "20281123", "20281225",
    # 2029
    "20290101", "20290115", "20290219", "20290330", "20290528",
    "20290619", "20290704", "20290903", "20291122", "20291225",
    # 2030
    "20300101", "20300121", "20300218", "20300419", "20300527",
    "20300619", "20300704", "20300902", "20301128", "20301225",
}

# Official NYSE 13:00 ET early-close trading days (2025-2030, 3 hours early)
NYSE_EARLY_CLOSES = {
    "20250703", "20251128", "20251224",
    "20261127", "20261224",
    "20271126",
    "20280703", "20281124",
    "20290703", "20291123", "20291224",
    "20300703", "20301129", "20301224",
}

USED_SECTION_NAMES = {
    "AccountInformation",
    "EquitySummaryInBase",
    "ChangeInNAV",
    "StatementOfFunds",
    "OpenPositions",
    "MTMPerformanceSummaryInBase",
    "Trades",
}

ACCOUNT_SAFE_COLS = [
    "ClientAccountID",
    "CurrencyPrimary",
    "AccountType",
    "AccountCapabilities",
    "DateOpened",
    "DateFunded",
    "LastTradedDate",
]

PII_DROP_COLS = {
    "AccountAlias",
    "Name",
    "AccountRepName",
    "AccountRepPhone",
    "MasterName",
    "PrimaryEmail",
    "DateOfBirth",
    "BeneficiaryDesignations",
    "Street",
    "Street2",
    "City",
    "State",
    "Country",
    "PostalCode",
    "StreetResidentialAddress",
    "Street2ResidentialAddress",
    "CityResidentialAddress",
    "StateResidentialAddress",
    "CountryResidentialAddress",
    "PostalCodeResidentialAddress",
    "BrokerAccount",
    "TaxID",
}

# Retryable IBKR Flex Web Service v3 error codes
FLEX_RETRYABLE_CODES = {"1001", "1003", "1004", "1005", "1006", "1007", "1008", "1009", "1018", "1019"}

FAVICON_SVG = """<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64">
  <rect width="64" height="64" rx="16" fill="#0c0e13"/>
  <path d="M12 44 L24 31 L34 37 L52 18" fill="none" stroke="#34d399" stroke-width="5" stroke-linecap="round" stroke-linejoin="round"/>
  <circle cx="52" cy="18" r="4.5" fill="#34d399"/>
</svg>
"""


def num(v):
    try:
        return round(float(v), 4) if v not in ("", None) else 0.0
    except (ValueError, TypeError):
        return 0.0


def fx_rate_val(d: dict) -> float:
    raw = d.get("FXRateToBase")
    if raw in ("", None):
        return 1.0
    try:
        val = float(raw)
        return val if val > 0 else 1.0
    except (ValueError, TypeError):
        return 1.0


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


def is_us_trading_day(d: datetime.date) -> bool:
    return d.weekday() < 5 and d.strftime("%Y%m%d") not in NYSE_HOLIDAYS


def us_regular_close_cutoff(d: datetime.date) -> tuple[int, int]:
    """Return regular session close cutoff (hour, minute) in ET: 13:05 on early-close days, else 16:05."""
    return (13, 5) if d.strftime("%Y%m%d") in NYSE_EARLY_CLOSES else (16, 5)


def last_completed_us_trading_date(now_ny: datetime.datetime | None = None) -> str:
    """Return the most recent completed NYSE trading day (strictly after close+5m ET for today)."""
    now_ny = now_ny or datetime.datetime.now(NY_TZ)
    d = now_ny.date()
    if is_us_trading_day(d) and (now_ny.hour, now_ny.minute) < us_regular_close_cutoff(d):
        d -= datetime.timedelta(days=1)
    while not is_us_trading_day(d):
        d -= datetime.timedelta(days=1)
    return d.strftime("%Y%m%d")


def previous_us_trading_date(ymd: str) -> str:
    """Return the NYSE trading day immediately preceding ymd (YYYYMMDD)."""
    norm = _norm_ymd(ymd)
    if not norm:
        return ""
    d = datetime.datetime.strptime(norm, "%Y%m%d").date() - datetime.timedelta(days=1)
    while not is_us_trading_day(d):
        d -= datetime.timedelta(days=1)
    return d.strftime("%Y%m%d")


def is_us_regular_session_open(now_ny: datetime.datetime | None = None) -> bool:
    """Return True if NYSE regular trading session (09:30-close+5m ET on a trading day) is active."""
    now_ny = now_ny or datetime.datetime.now(NY_TZ)
    d = now_ny.date()
    if not is_us_trading_day(d):
        return False
    hm = (now_ny.hour, now_ny.minute)
    return (9, 30) <= hm < us_regular_close_cutoff(d)


def mask_account_id(raw_id: str) -> str:
    s = (raw_id or "").strip()
    if not s:
        return ""
    if "*" in s:
        return s
    if len(s) >= 6:
        return f"{s[0]}****{s[-4:]}"
    if len(s) >= 3:
        return f"{s[0]}****{s[-1]}"
    return "****"


def _norm_ymd(val: str) -> str:
    digits = re.sub(r"[^0-9]", "", str(val or ""))
    return digits[:8] if len(digits) >= 8 else ""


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
    """Parse an IBKR multi-section Flex CSV into OrderedDict[sec_key -> {'header': list, 'rows': list[dict]}]."""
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
                existing_hdr = sections[current_key]["header"]
                col_set = set(existing_hdr)
                for col in current_hdr:
                    if col not in col_set:
                        existing_hdr.append(col)
                        col_set.add(col)
        elif current_key is not None and current_hdr is not None:
            sections[current_key]["rows"].append(dict(zip(current_hdr, row)))
    return sections


def _extract_pii_patterns(sections_list: list[OrderedDict]) -> list[re.Pattern]:
    """Collect holder full-name permutations, email, and raw account IDs from AccountInformation."""
    raw_phrases = set()
    for sections in sections_list:
        acct_sec = sections.get(("SEC", "AccountInformation"))
        if not acct_sec:
            continue
        for r in acct_sec.get("rows", []):
            raw_id = (r.get("ClientAccountID") or "").strip()
            if raw_id and "*" not in raw_id and len(raw_id) >= 5:
                raw_phrases.add(raw_id)
            email = (r.get("PrimaryEmail") or "").strip()
            if email and "@" in email:
                raw_phrases.add(email)
            for col in ("Name", "MasterName", "AccountRepName"):
                val = (r.get(col) or "").strip()
                if not val or val == "***":
                    continue
                raw_phrases.add(val)
                parts = [p for p in re.split(r"[\s,]+", val) if len(p) >= 2]
                if len(parts) >= 2:
                    raw_phrases.add(" ".join(parts))
                    raw_phrases.add(" ".join(reversed(parts)))
                    raw_phrases.add(f"{parts[-1]}, {' '.join(parts[:-1])}")
                    raw_phrases.add(f"{parts[0]}, {' '.join(parts[1:])}")
                    raw_phrases.add("".join(parts))
                    raw_phrases.add("".join(reversed(parts)))
                    # Also match individual non-ASCII name tokens (e.g. Chinese names)
                    for p in parts:
                        if any(ord(ch) > 127 for ch in p) and len(p) >= 2:
                            raw_phrases.add(p)
                elif any(ord(ch) > 127 for ch in val) and len(val) >= 2:
                    raw_phrases.add(val)

    # Sort longest-first so full names are redacted before substrings
    ordered = sorted((p for p in raw_phrases if len(p) >= 2), key=len, reverse=True)
    patterns = []
    for phrase in ordered:
        # For pure ASCII phrases, allow flexible whitespace/comma between words
        words = [w for w in re.split(r"[\s,]+", phrase) if w]
        if len(words) >= 2 and all(w.isascii() for w in words):
            pat = r"\b" + r"[\s,]+".join(re.escape(w) for w in words) + r"\b"
            patterns.append(re.compile(pat, re.IGNORECASE))
        elif phrase.isascii() and "@" not in phrase:
            patterns.append(re.compile(r"\b" + re.escape(phrase) + r"\b", re.IGNORECASE))
        else:
            patterns.append(re.compile(re.escape(phrase), re.IGNORECASE))
    return patterns


def _redact_text(val: str, patterns: list[re.Pattern]) -> str:
    if not val or not patterns:
        return val
    out = val
    for pat in patterns:
        out = pat.sub("***", out)
    # Clean up repeated "***" or messy punctuation left behind
    out = re.sub(r"(\*\*\*\s*){2,}", "*** ", out).strip()
    return out


def _sanitize_sections(sections: OrderedDict, pii_patterns: list[re.Pattern], prune_unused: bool = True) -> OrderedDict:
    """
    Prune unused IBKR Flex sections, drop PII columns, mask ClientAccountID,
    and redact holder name/email/raw account ID from free-text description fields.
    """
    cleaned = OrderedDict()
    for sec_key, sec in sections.items():
        sec_name = sec_key[1] if sec_key[0] == "SEC" else ""
        if prune_unused and sec_name not in USED_SECTION_NAMES:
            continue

        orig_hdr = list(sec["header"])
        if sec_name == "AccountInformation":
            hdr = [c for c in ACCOUNT_SAFE_COLS if c in orig_hdr]
            if not hdr:
                hdr = [c for c in orig_hdr if c not in PII_DROP_COLS]
        else:
            hdr = [c for c in orig_hdr if c not in PII_DROP_COLS]

        # Ensure ClientAccountID remains column 0 for parser section detection
        if "ClientAccountID" in hdr and hdr[0] != "ClientAccountID":
            hdr.remove("ClientAccountID")
            hdr.insert(0, "ClientAccountID")

        clean_rows = []
        for r in sec["rows"]:
            nr = {}
            for c in hdr:
                v = r.get(c, "")
                if c == "ClientAccountID":
                    v = mask_account_id(v)
                elif c in ("ActivityDescription", "Description") and v:
                    v = _redact_text(v, pii_patterns)
                nr[c] = v
            clean_rows.append(nr)

        cleaned[sec_key] = {"header": hdr, "rows": clean_rows}
    return cleaned


def _row_dedup_key_dict(sec_key, hdr: list[str], d: dict):
    sec_name = sec_key[1] if sec_key[0] == "SEC" else ""
    if sec_name == "EquitySummaryInBase":
        return ("EQ", d.get("ReportDate", ""))
    if sec_name == "ChangeInNAV":
        return ("NAV", d.get("FromDate", ""), d.get("ToDate", ""))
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
        # Fallback for ADJ / FX rows without TransactionID (independent of column layout)
        return (
            "LDG_NOID",
            d.get("ReportDate", ""),
            d.get("Date", ""),
            d.get("CurrencyPrimary", ""),
            d.get("ActivityCode", ""),
            d.get("ActivityDescription", ""),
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


def _write_sections_csv(sections: OrderedDict, out_csv_path: str) -> None:
    with open(out_csv_path, "w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f, quoting=csv.QUOTE_ALL, lineterminator="\n")
        for sec in sections.values():
            hdr = sec["header"]
            writer.writerow(hdr)
            for r in sec["rows"]:
                writer.writerow([r.get(c, "") for c in hdr])


def _extract_open_position_marks(sections: OrderedDict) -> tuple[str, dict]:
    """Extract {symbol: MarkPrice} from OpenPositions SUMMARY rows for the latest ReportDate."""
    pos_sec = sections.get(("SEC", "OpenPositions"))
    if not pos_sec or not pos_sec.get("rows"):
        return "", {}
    rows = pos_sec["rows"]
    max_dt = max((_norm_ymd(r.get("ReportDate")) for r in rows), default="")
    if not max_dt:
        return "", {}
    marks = {}
    for r in rows:
        if r.get("LevelOfDetail") == "SUMMARY" and _norm_ymd(r.get("ReportDate")) == max_dt:
            sym = (r.get("Symbol") or "").strip()
            mp = num(r.get("MarkPrice"))
            if sym and mp > 0:
                marks[sym] = mp
    return max_dt, marks


def update_prev_flex_marks_store(marks_path: str, flex_dt: str, marks: dict, max_dates: int = 7) -> None:
    """Persist lightweight per-date Flex MarkPrice cache (replaces storing 500KB CSV backups in git)."""
    dt = _norm_ymd(flex_dt)
    if not dt or not marks:
        return
    store = {}
    if os.path.exists(marks_path):
        try:
            with open(marks_path, "r", encoding="utf-8") as f:
                loaded = json.load(f)
                if isinstance(loaded, dict):
                    store = loaded
        except Exception:
            store = {}
    store[dt] = {k: round(float(v), 4) for k, v in sorted(marks.items()) if v and float(v) > 0}
    # Retain only the most recent max_dates entries
    keep_keys = sorted(store.keys())[-max_dates:]
    pruned = {k: store[k] for k in keep_keys}
    with open(marks_path, "w", encoding="utf-8") as f:
        json.dump(pruned, f, indent=2, sort_keys=True)
        f.write("\n")


def scrub_existing_ledger(csv_path: str) -> dict:
    """Scrub PII and prune unused Flex sections in-place on an existing kay-ledger.csv."""
    if not os.path.exists(csv_path):
        raise FileNotFoundError(csv_path)
    with open(csv_path, "r", encoding="utf-8-sig", newline="") as f:
        raw_sections = _parse_sections_from_reader(csv.reader(f))
    pii_patterns = _extract_pii_patterns([raw_sections])
    cleaned = _sanitize_sections(raw_sections, pii_patterns, prune_unused=True)

    # Deduplicate rows cleanly per section
    deduped_all = OrderedDict()
    for sec_key, sec in cleaned.items():
        hdr = sec["header"]
        sec_name = sec_key[1] if sec_key[0] == "SEC" else ""
        keyed = OrderedDict()
        for r in sec["rows"]:
            keyed[_row_dedup_key_dict(sec_key, hdr, r)] = r
        rows_out = list(keyed.values())
        if sec_name == "EquitySummaryInBase":
            rows_out.sort(key=lambda r: r.get("ReportDate", ""))
        elif sec_name == "ChangeInNAV":
            rows_out.sort(key=lambda r: r.get("ToDate", ""))
        deduped_all[sec_key] = {"header": hdr, "rows": rows_out}

    pos_dt, pos_marks = _extract_open_position_marks(deduped_all)
    if pos_dt and pos_marks:
        update_prev_flex_marks_store(PREV_MARKS_PATH, pos_dt, pos_marks)

    _write_sections_csv(deduped_all, csv_path)
    return {
        "old_sections": len(raw_sections),
        "kept_sections": len(deduped_all),
        "pii_patterns": len(pii_patterns),
        "flex_date": _extract_flex_max_date(deduped_all),
    }


def merge_ibkr_csv(existing_csv_path: str, new_content: str, out_csv_path: str) -> dict:
    old_sections = OrderedDict()
    if os.path.exists(existing_csv_path):
        with open(existing_csv_path, "r", encoding="utf-8-sig", newline="") as f:
            old_sections = _parse_sections_from_reader(csv.reader(f))

    raw_new_sections = _parse_sections_from_reader(csv.reader(io.StringIO(new_content)))
    pii_patterns = _extract_pii_patterns([old_sections, raw_new_sections])

    old_clean = _sanitize_sections(old_sections, pii_patterns, prune_unused=True)
    new_clean = _sanitize_sections(raw_new_sections, pii_patterns, prune_unused=True)

    # Capture previous & new Flex OpenPositions marks into prev-flex-marks.json
    old_pos_dt, old_pos_marks = _extract_open_position_marks(old_clean)
    if old_pos_dt and old_pos_marks:
        update_prev_flex_marks_store(PREV_MARKS_PATH, old_pos_dt, old_pos_marks)
    new_pos_dt, new_pos_marks = _extract_open_position_marks(new_clean)
    if new_pos_dt and new_pos_marks:
        update_prev_flex_marks_store(PREV_MARKS_PATH, new_pos_dt, new_pos_marks)

    all_keys = list(old_clean.keys())
    for k in new_clean:
        if k not in old_clean:
            all_keys.append(k)

    merged = OrderedDict()
    for sec_key in all_keys:
        old_sec = old_clean.get(sec_key)
        new_sec = new_clean.get(sec_key)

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

        keyed = OrderedDict()
        for r in old_rows:
            keyed[_row_dedup_key_dict(sec_key, hdr, r)] = r
        for r in new_rows:
            k = _row_dedup_key_dict(sec_key, hdr, r)
            if k in keyed:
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

    _write_sections_csv(merged, out_csv_path)

    return {
        "old_sections": len(old_sections),
        "new_sections": len(raw_new_sections),
        "merged_sections": len(merged),
        "flex_date": _extract_flex_max_date(new_clean),
        "sanitized_new_sections": new_clean,
    }


def maybe_fetch_ibkr_flex(csv_path: str, artifact_dir: str = "") -> bool:
    """Download fresh Flex CSV using IBKR Flex Web Service v3 with fast backoff and error-code awareness."""
    token = os.environ.get("IBKR_FLEX_TOKEN", "").strip()
    query_id = os.environ.get("IBKR_FLEX_QUERY_ID", "").strip()
    if not token or not query_id:
        print("IBKR_FLEX_TOKEN / IBKR_FLEX_QUERY_ID not set; using existing kay-ledger.csv.")
        return False

    print("Fetching latest Flex statement from IBKR Flex Web Service...")
    send_url = (
        f"https://ndcdyn.interactivebrokers.com/AccountManagement/FlexWebService/"
        f"SendRequest?t={token}&q={query_id}&v=3"
    )
    req = urllib.request.Request(send_url, headers={"User-Agent": "IBKR-Overview/2.0"})
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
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

    ref_code = (root.findtext("ReferenceCode") or "").strip()
    resp_url = (root.findtext("Url") or "").strip()
    base_url = resp_url if resp_url.startswith("https://") else "https://ndcdyn.interactivebrokers.com/AccountManagement/FlexWebService/GetStatement"
    get_url = f"{base_url}?q={ref_code}&t={token}&v=3"
    print(f"IBKR Flex ReferenceCode={ref_code}; polling statement...")

    backoff_delays = [2, 3, 5, 7, 10, 12, 15]
    for attempt, delay in enumerate(backoff_delays, start=1):
        time.sleep(delay)
        try:
            req2 = urllib.request.Request(get_url, headers={"User-Agent": "IBKR-Overview/2.0"})
            with urllib.request.urlopen(req2, timeout=20) as resp2:
                content = resp2.read().decode("utf-8-sig", errors="replace")
        except Exception as exc:
            print(f"  Attempt {attempt}/{len(backoff_delays)}: GetStatement error ({exc})")
            continue

        if content.lstrip().startswith("<"):
            try:
                err_root = ET.fromstring(content)
                code = (err_root.findtext("ErrorCode") or "").strip()
                msg = (err_root.findtext("ErrorMessage") or "").strip()
                print(f"  Attempt {attempt}/{len(backoff_delays)}: Flex status [{code}] {msg}")
                if code and code not in FLEX_RETRYABLE_CODES:
                    print(f"Warning: Non-retryable IBKR Flex error [{code}]; aborting poll.")
                    return False
            except ET.ParseError:
                pass
            continue

        if "ClientAccountID" in content:
            stats = merge_ibkr_csv(csv_path, content, csv_path)
            flex_dt = stats["flex_date"]
            # Optional ephemeral sanitized archive for GitHub Actions Artifact (never committed to git)
            if artifact_dir:
                os.makedirs(artifact_dir, exist_ok=True)
                art_path = os.path.join(artifact_dir, f"flex-{flex_dt}-sanitized.csv")
                _write_sections_csv(stats["sanitized_new_sections"], art_path)
                print(f"Saved sanitized Flex artifact to {art_path}.")
            print(
                f"Merged sanitized IBKR Flex ({flex_dt}) into kay-ledger.csv "
                f"({stats['merged_sections']} used sections; PII scrubbed)."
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
                "id": mask_account_id(d.get("ClientAccountID", "")),
                "currency": d.get("CurrencyPrimary", "USD") or "USD",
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
                    "divAccr": num(d.get("ChangeInDividendAccruals")),
                    "wht": num(d.get("WithholdingTax")),
                    "intr": num(d.get("Interest")),
                    "intAccr": num(d.get("ChangeInInterestAccruals")),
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
                fx = fx_rate_val(d)
                if sym not in realized_map:
                    realized_map[sym] = {"sym": sym, "stkRealized": 0.0, "optRealized": 0.0, "realized": 0.0, "trades": 0}
                pnl_val = float(d.get("FifoPnlRealized") or 0) * fx
                realized_map[sym]["realized"] += pnl_val
                if ac == "OPT":
                    realized_map[sym]["optRealized"] += pnl_val
                else:
                    realized_map[sym]["stkRealized"] += pnl_val
                realized_map[sym]["trades"] += 1

                if ac == "STK" and d.get("Buy/Sell") == "SELL":
                    q = abs(float(d.get("Quantity") or 0))
                    px = float(d.get("TradePrice") or 0) * fx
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
                ac = r.get("AssetClass", "")
                fx = fx_rate_val(r)
                raw_mult = num(r.get("Multiplier"))
                mult = int(round(raw_mult)) if raw_mult > 0 else (100 if ac == "OPT" else 1)
                positions.append({
                    "ac": ac,
                    "sym": r.get("Symbol", ""),
                    "desc": r.get("Description", ""),
                    "qty": num(r.get("Quantity")),
                    "mult": max(mult, 1),
                    "px": round(num(r.get("MarkPrice")) * fx, 4),
                    "costPx": round(num(r.get("CostBasisPrice")) * fx, 4),
                    "val": round(num(r.get("PositionValue")) * fx, 4),
                    "unrPnl": round(num(r.get("FifoPnlUnrealized")) * fx, 4),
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


def load_existing_snapshot(snapshot_path: str = SNAPSHOT_PATH) -> dict:
    """Load lightweight latest-snapshot.json for monotonic anti-regression and no-op diffing."""
    if not snapshot_path or not os.path.exists(snapshot_path):
        return {"positions": {}, "navSeries": [], "contentHash": "", "lastUpdatedUtc": ""}
    try:
        with open(snapshot_path, "r", encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, dict):
            return {"positions": {}, "navSeries": [], "contentHash": "", "lastUpdatedUtc": ""}
        return data
    except Exception as exc:
        print(f"Warning: could not read {snapshot_path} ({exc}); proceeding without snapshot cache.")
        return {"positions": {}, "navSeries": [], "contentHash": "", "lastUpdatedUtc": ""}


def compute_payload_hash(payload: dict) -> str:
    """Stable SHA-256 over financial payload excluding volatile timestamp fields."""
    clone = {k: v for k, v in payload.items() if k != "lastUpdatedUtc"}
    raw = json.dumps(clone, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def save_snapshot(payload: dict, content_hash: str, snapshot_path: str = SNAPSHOT_PATH) -> None:
    pos_map = {}
    for p in payload.get("positions", []):
        sym = (p.get("sym") or "").strip()
        qd = _norm_ymd(p.get("qDate") or payload.get("cutoffDate") or "")
        if sym and p.get("px") is not None and qd:
            pos_map[sym] = {
                "px": float(p["px"]),
                "prevPx": p.get("prevPx"),
                "qDate": qd,
                "qSrc": p.get("qSrc") or "",
            }
    nav_tail = payload.get("navSeries", [])[-15:]
    snap = {
        "flexDate": payload.get("flexDate", ""),
        "cutoffDate": payload.get("cutoffDate", ""),
        "quoteSource": payload.get("quoteSource", ""),
        "lastUpdatedUtc": payload.get("lastUpdatedUtc", ""),
        "contentHash": content_hash,
        "positions": pos_map,
        "navSeries": nav_tail,
    }
    with open(snapshot_path, "w", encoding="utf-8") as f:
        json.dump(snap, f, indent=2, sort_keys=True)
        f.write("\n")


def fetch_nasdaq_close_fast(sym: str, expected_dt: str, timeout: int = 5):
    """Fast Nasdaq historical official daily close lookup (strictly <= expected_dt)."""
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
    if getattr(closes, "ndim", 1) > 1:
        closes = closes.iloc[:, 0]
    closes = closes.dropna()
    if closes.empty:
        return None

    idx = closes.index
    try:
        if getattr(idx, "tz", None) is not None:
            # Daily bars stamped at 00:00:00 UTC must NOT be shifted back 1 day to 19:00 ET
            if all((t.hour == 0 and t.minute == 0 and t.second == 0) for t in idx):
                date_strs = idx.strftime("%Y%m%d")
            else:
                date_strs = idx.tz_convert(NY_TZ).strftime("%Y%m%d")
        else:
            date_strs = idx.strftime("%Y%m%d")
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
    dedup = []
    for dt_s, fval in valid:
        if dedup and dedup[-1][0] == dt_s:
            dedup[-1] = (dt_s, fval)
        else:
            dedup.append((dt_s, fval))

    quote_date, close_px = dedup[-1]
    exp_prev_dt = previous_us_trading_date(quote_date)
    prev_px = dedup[-2][1] if (len(dedup) >= 2 and (not exp_prev_dt or dedup[-2][0] == exp_prev_dt)) else None
    return {
        "price": round(close_px, 4),
        "prevClose": round(prev_px, 4) if prev_px and prev_px > 0 else None,
        "quoteDate": quote_date,
        "source": "yfinance-Close",
    }


def _yf_date_window(expected_close_dt: str, lookback_days: int = 14) -> tuple[str, str]:
    """Return explicit (start, end) ISO dates covering expected_close_dt (+2d buffer for exclusive end)."""
    d_end = datetime.datetime.strptime(expected_close_dt, "%Y%m%d").date()
    start_iso = (d_end - datetime.timedelta(days=lookback_days)).strftime("%Y-%m-%d")
    end_iso = (d_end + datetime.timedelta(days=2)).strftime("%Y-%m-%d")
    return start_iso, end_iso


def fetch_yahoo_chart_close(sym: str, expected_dt: str | None = None, timeout: int = 8):
    """
    Fetch official completed regular-session close directly from Yahoo Finance v8 chart API.
    Handles Yahoo's overnight settlement window (~00:00-04:00 UTC) where the latest trading
    day's bar temporarily has close=None while meta.regularMarketPrice + regularMarketTime
    already hold the exact 16:00 ET official close. Strictly rejects intraday quotes.
    """
    now_ny = datetime.datetime.now(NY_TZ)
    expected_close_dt = expected_dt or last_completed_us_trading_date(now_ny)
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
        "Accept": "application/json",
    }
    for host in ("query1.finance.yahoo.com", "query2.finance.yahoo.com"):
        url = f"https://{host}/v8/finance/chart/{urllib.request.quote(sym)}?range=10d&interval=1d"
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                body = json.loads(resp.read().decode("utf-8"))
            results_arr = ((body or {}).get("chart") or {}).get("result") or []
            if not results_arr:
                return None
            res = results_arr[0]
            meta = res.get("meta") or {}
            ts_list = res.get("timestamp") or []
            closes = ((((res.get("indicators") or {}).get("quote") or [{}])[0]).get("close")) or []

            valid = []
            for t, c in zip(ts_list, closes):
                if c is None:
                    continue
                try:
                    fval = float(c)
                except (TypeError, ValueError):
                    continue
                if fval <= 0:
                    continue
                dt_s = datetime.datetime.fromtimestamp(t, NY_TZ).strftime("%Y%m%d")
                if dt_s <= expected_close_dt:
                    valid.append((dt_s, round(fval, 4)))

            # Check meta.regularMarketPrice (strictly completed regular session only)
            rmp = meta.get("regularMarketPrice")
            rmt = meta.get("regularMarketTime")
            if rmp is not None and rmt:
                try:
                    rmp_val = float(rmp)
                    rmt_ny = datetime.datetime.fromtimestamp(int(rmt), NY_TZ)
                    rmt_d = rmt_ny.strftime("%Y%m%d")
                    session_done = (
                        rmt_ny.date() < now_ny.date()
                        or (rmt_ny.hour, rmt_ny.minute) >= (16, 0)
                        or (not is_us_regular_session_open(now_ny) and (now_ny - rmt_ny).total_seconds() >= 1800)
                    )
                    if rmp_val > 0 and rmt_d <= expected_close_dt and session_done:
                        valid.append((rmt_d, round(rmp_val, 4)))
                except (TypeError, ValueError):
                    pass

            if not valid:
                return None

            valid.sort(key=lambda x: x[0])
            dedup = []
            for dt_s, fval in valid:
                if dedup and dedup[-1][0] == dt_s:
                    dedup[-1] = (dt_s, fval)
                else:
                    dedup.append((dt_s, fval))

            quote_date, close_px = dedup[-1]
            exp_prev_dt = previous_us_trading_date(quote_date)
            prev_px = dedup[-2][1] if (len(dedup) >= 2 and (not exp_prev_dt or dedup[-2][0] == exp_prev_dt)) else None
            if not prev_px:
                raw_prev = meta.get("previousClose") or meta.get("chartPreviousClose")
                try:
                    if raw_prev and float(raw_prev) > 0:
                        prev_px = round(float(raw_prev), 4)
                except (TypeError, ValueError):
                    pass
            return {
                "price": close_px,
                "prevClose": prev_px,
                "quoteDate": quote_date,
                "source": "yfinance-Close",
            }
        except Exception:
            continue
    return None


def fetch_yahoo_close(sym: str, expected_dt: str | None = None):
    q = fetch_yahoo_chart_close(sym, expected_dt=expected_dt)
    if q:
        return q
    try:
        import yfinance as yf
    except ImportError as exc:
        print(f"Warning: yfinance not available for {sym}: {exc}")
        return None

    expected_close_dt = expected_dt or last_completed_us_trading_date()
    start_iso, end_iso = _yf_date_window(expected_close_dt)
    try:
        hist = yf.Ticker(sym).history(start=start_iso, end=end_iso, auto_adjust=False)
        return _extract_closes_from_df(hist, expected_close_dt)
    except Exception as exc:
        print(f"Warning: yfinance retry failed for {sym}: {exc}")
        return None


def fetch_yahoo_batch_closes(
    symbols: list,
    expected_dt: str | None = None,
    priority_syms: set[str] | None = None,
) -> dict:
    """
    Fetch official completed regular-session closes for all symbols in ONE multithreaded yf.download(),
    followed by a fast parallel Yahoo v8 chart meta fallback for any symbols lagging due to Yahoo's
    overnight close=None rollup window.
    """
    clean_syms = sorted(set(s.strip() for s in symbols if s and s.strip()))
    if not clean_syms:
        return {}

    expected_close_dt = expected_dt or last_completed_us_trading_date()
    start_iso, end_iso = _yf_date_window(expected_close_dt)
    prio = set(s.strip() for s in (priority_syms or []) if s and s.strip())

    try:
        import yfinance as yf
    except ImportError as exc:
        print(f"Warning: yfinance not available for batch download: {exc}")
        return {}

    print(f"Batch downloading official closes via yf.download() for {len(clean_syms)} symbols ({start_iso}..{end_iso}, cutoff <= {expected_close_dt})...")
    t0 = time.time()
    results = {}
    batch_df = None
    try:
        batch_df = yf.download(
            tickers=clean_syms if len(clean_syms) > 1 else clean_syms[0],
            start=start_iso,
            end=end_iso,
            interval="1d",
            auto_adjust=False,
            threads=True,
            progress=False,
            group_by="ticker",
        )
    except Exception as exc:
        print(f"Warning: yf.download() batch request failed ({exc}); will retry via Yahoo chart API.")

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

    # Fast parallel Yahoo v8 chart meta recovery for symbols lagging behind expected_close_dt
    # (includes all priority symbols + any non-delisted symbol present in batch results)
    chart_targets = [
        sym for sym in clean_syms
        if (sym in prio and (sym not in results or results[sym].get("quoteDate", "") < expected_close_dt))
        or (sym in results and results[sym].get("quoteDate", "") < expected_close_dt)
    ]
    if chart_targets:
        t1 = time.time()
        print(f"Recovering official closes via parallel Yahoo v8 chart meta for {len(chart_targets)} lagging symbols...")
        with ThreadPoolExecutor(max_workers=min(8, len(chart_targets))) as pool:
            futs = {pool.submit(fetch_yahoo_chart_close, sym, expected_close_dt, 8): sym for sym in chart_targets}
            for fut in as_completed(futs):
                sym = futs[fut]
                try:
                    rq = fut.result()
                except Exception:
                    rq = None
                if rq and rq.get("quoteDate", "") <= expected_close_dt:
                    prev = results.get(sym)
                    if not prev or rq["quoteDate"] > prev["quoteDate"]:
                        results[sym] = rq
                    elif rq["quoteDate"] == prev["quoteDate"] and not prev.get("prevClose") and rq.get("prevClose"):
                        prev["prevClose"] = rq["prevClose"]
        fresh_after = sum(1 for q in results.values() if q.get("quoteDate") == expected_close_dt)
        print(f"Yahoo v8 chart meta recovery finished in {time.time() - t1:.1f}s: {fresh_after}/{len(clean_syms)} fresh ({expected_close_dt}).")

    # Parallel fast Nasdaq fallback ONLY for priority (open) symbols still lagging
    lagging_prio = [
        sym for sym in sorted(prio)
        if sym in results and results[sym].get("quoteDate", "") < expected_close_dt
    ]
    if lagging_prio:
        print(f"Trying parallel Nasdaq close fallback (5s timeout) for {len(lagging_prio)} priority symbols: {', '.join(lagging_prio)}")
        with ThreadPoolExecutor(max_workers=min(6, len(lagging_prio))) as pool:
            futs = {pool.submit(fetch_nasdaq_close_fast, sym, expected_close_dt, 5): sym for sym in lagging_prio}
            for fut in as_completed(futs):
                sym = futs[fut]
                try:
                    nq = fut.result()
                except Exception:
                    nq = None
                if nq and nq.get("quoteDate", "") <= expected_close_dt:
                    prev = results.get(sym)
                    if not prev or nq["quoteDate"] > prev["quoteDate"]:
                        results[sym] = nq
                    elif nq["quoteDate"] == prev["quoteDate"] and not prev.get("prevClose") and nq.get("prevClose"):
                        prev["prevClose"] = nq["prevClose"]

    stale_list = [f"{s}({results[s]['quoteDate']})" for s in clean_syms if s in results and results[s].get("quoteDate", "") < expected_close_dt]
    missing_list = [s for s in clean_syms if s not in results]
    if stale_list:
        print(f"WARNING [STALE]: lagging behind {expected_close_dt}: {', '.join(stale_list)}")
    if missing_list:
        print(f"INFO [UNAVAILABLE]: no regular close available (e.g. delisted): {', '.join(missing_list)}")

    return results


def parse_occ_option_symbol(sym: str):
    """Parse OCC option symbol like 'NOW   270521P00100000' -> (underlying, 'YYYY-MM-DD', 'P'|'C', strike)."""
    m = re.match(r"^([A-Z0-9\.]+)\s+(\d{6})([CP])(\d{8})$", (sym or "").strip())
    if not m:
        return None
    und, yymmdd, cp, strike_raw = m.groups()
    try:
        expiry = f"20{yymmdd[:2]}-{yymmdd[2:4]}-{yymmdd[4:6]}"
        strike = int(strike_raw) / 1000.0
        return und, expiry, cp, strike
    except Exception:
        return None


def fetch_option_close(sym: str, expected_dt: str | None = None):
    """Fetch latest option close via yfinance option_chain (preferring bid/ask mid). Never called intraday."""
    parsed = parse_occ_option_symbol(sym)
    if not parsed:
        return None
    und, expiry, cp, strike = parsed
    exp_ymd = expiry.replace("-", "")
    target_dt = expected_dt or last_completed_us_trading_date()
    if exp_ymd < target_dt:
        print(f"  Skipping expired option quote lookup for {sym} (expired {expiry}).")
        return None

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
        # Use lastTradeDate if available and reasonable, else target_dt when bid/ask mid is active
        q_dt = target_dt
        if not (bid > 0 and ask > 0):
            ltd = rec.get("lastTradeDate")
            if ltd is not None:
                try:
                    ltd_ny = ltd.tz_convert(NY_TZ) if getattr(ltd, "tzinfo", None) is not None else ltd
                    cand_d = ltd_ny.strftime("%Y%m%d")
                    if cand_d <= target_dt:
                        q_dt = cand_d
                except Exception:
                    pass
        return {
            "price": px,
            "prevClose": None,
            "quoteDate": q_dt,
            "source": "yfinance-Opt",
        }
    except Exception as exc:
        print(f"Warning: yfinance option fetch failed for {sym}: {exc}")
        return None


def fetch_market_quotes(positions: list, flex_date: str = "", preloaded_batch: dict | None = None) -> dict:
    stk_syms = sorted(set(p["sym"].strip() for p in positions if p.get("ac") == "STK" and p.get("sym")))
    opt_syms = sorted(set(p["sym"].strip() for p in positions if p.get("ac") == "OPT" and p.get("sym")))
    if not stk_syms and not opt_syms:
        return {}

    expected_dt = last_completed_us_trading_date()
    if flex_date and flex_date >= expected_dt:
        print(f"Flex ({flex_date}) covers expected trading day ({expected_dt}); keeping authoritative Flex valuation.")
        return {}

    quotes = {}
    batch = preloaded_batch if preloaded_batch is not None else fetch_yahoo_batch_closes(stk_syms, expected_dt=expected_dt, priority_syms=set(stk_syms))
    for sym in stk_syms:
        q = batch.get(sym)
        if q:
            quotes[sym] = q
            flag = " [STALE]" if q.get("quoteDate", "") < expected_dt else ""
            print(f"  {sym}: ${q['price']:.2f} (closeDate={q['quoteDate']}, prev={q.get('prevClose')}, src={q['source']}){flag}")
        else:
            print(f"  {sym}: no regular close available (keeping Flex valuation)")

    if is_us_regular_session_open():
        print("  OPT: US regular session is open; keeping official Flex closing valuation.")
    else:
        for sym in opt_syms:
            oq = fetch_option_close(sym, expected_dt=expected_dt)
            if oq:
                quotes[sym] = oq
                print(f"  {sym}: ${oq['price']:.2f} (closeDate={oq['quoteDate']}, src={oq['source']})")
            else:
                print(f"  {sym}: no option quote available (keeping Flex valuation)")
    return quotes


def fetch_sp500_history(start_ymd: str, end_ymd: str) -> list:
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


def _load_prev_flex_marks(flex_dt: str, marks_path: str = PREV_MARKS_PATH, backups_dir: str = LEGACY_BACKUPS_DIR) -> tuple[str, dict]:
    """
    Find the most recent Flex OpenPositions MarkPrice strictly older than flex_dt.
    Reads lightweight prev-flex-marks.json first; falls back to legacy backups/ if present.
    """
    target_dt = _norm_ymd(flex_dt)
    if not target_dt:
        return "", {}

    if marks_path and os.path.exists(marks_path):
        try:
            with open(marks_path, "r", encoding="utf-8") as f:
                store = json.load(f)
            if isinstance(store, dict):
                older = sorted(d for d in store.keys() if _norm_ymd(d) and _norm_ymd(d) < target_dt)
                if older:
                    prev_dt = older[-1]
                    marks = {k: round(float(v), 4) for k, v in (store.get(prev_dt) or {}).items() if v and float(v) > 0}
                    if marks:
                        return prev_dt, marks
        except Exception as exc:
            print(f"Warning: failed reading {marks_path}: {exc}")

    # Legacy fallback if local backups/ directory exists
    if backups_dir and os.path.isdir(backups_dir):
        candidates = []
        for fname in os.listdir(backups_dir):
            m = re.match(r"^flex-(\d{8})\.csv$", fname)
            if m and m.group(1) < target_dt:
                candidates.append((m.group(1), os.path.join(backups_dir, fname)))
        if candidates:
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
                                mp = num(d.get("MarkPrice"))
                                if sym and mp > 0:
                                    marks[sym] = mp
                if marks:
                    return prev_dt, marks
            except Exception:
                pass
    return "", {}


def backfill_prev_px(
    positions: list,
    flex_dt: str,
    batch_quotes: dict | None = None,
    existing_snapshot: dict | None = None,
) -> list[str]:
    prev_dt, prev_marks = _load_prev_flex_marks(flex_dt)
    ex_pos_map = (existing_snapshot or {}).get("positions", {})
    filled_flex, filled_other, still_missing_stk = 0, 0, []
    cur_dt = _norm_ymd(flex_dt)

    for p in positions:
        if p.get("prevPx") and float(p["prevPx"]) > 0:
            continue
        sym = (p.get("sym") or "").strip()
        if sym in prev_marks and prev_marks[sym] > 0:
            p["prevPx"] = prev_marks[sym]
            filled_flex += 1
            continue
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
    - Guards strictly against mutating an already-settled Flex day (skips quotes with qDate <= flexDate).
    - Preserves prior Flex px as prevPx for options (and stocks) when quote lacks prevClose.
    - Splits STK vs OPT MTM deltas accurately and compounds TWR.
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
    flex_stk_sum = sum(p["val"] for p in positions if p.get("ac") != "OPT")
    flex_opt_sum = sum(p["val"] for p in positions if p.get("ac") == "OPT")

    live_stk = 0.0
    live_opt = 0.0
    latest_stk_q_date = flex_dt
    sources_used = set()
    any_newer = False
    updated_positions = [dict(p) for p in positions]

    for p in updated_positions:
        sym = p["sym"].strip()
        mult = int(p.get("mult") or 0)
        if mult <= 0:
            mult = round(abs(p["val"] / (p["qty"] * p["px"]))) if (p["qty"] and p["px"]) else (100 if p["ac"] == "OPT" else 1)
            mult = max(mult, 1)
            p["mult"] = mult

        flex_px = float(p["px"])
        cand_px = flex_px
        cand_prev = p.get("prevPx")
        cand_qd = _norm_ymd(p.get("qDate") or flex_dt)
        cand_src = p.get("qSrc") or "Flex"

        q = (quotes or {}).get(sym)
        if q:
            q_qd = _norm_ymd(q.get("quoteDate") or "")
            # Guard: NEVER override settled Flex valuations with same-day or older third-party quotes
            if q_qd and q_qd > flex_dt:
                cand_px = q["price"]
                expected_prev_dt = previous_us_trading_date(q_qd)
                if flex_dt == expected_prev_dt and flex_px > 0:
                    # Authoritative prior-trading-day IBKR Flex mark price (immune to Yahoo missing-bar skips!)
                    cand_prev = flex_px
                else:
                    cand_prev = q.get("prevClose")
                    if not cand_prev and flex_px > 0:
                        cand_prev = flex_px
                cand_qd = q_qd
                cand_src = q["source"]

        # Monotonic anti-regression lock: keep existing fresher quote if cand_qd < ex_qd
        ex = ex_pos_map.get(sym)
        ex_qd = _norm_ymd(ex.get("qDate")) if ex else ""
        if ex and ex_qd and ex_qd > flex_dt and cand_qd < ex_qd:
            eff_px = float(ex["px"])
            expected_prev_dt = previous_us_trading_date(ex_qd)
            if flex_dt == expected_prev_dt and flex_px > 0:
                eff_prev = flex_px
            else:
                eff_prev = ex.get("prevPx") or (flex_px if flex_px > 0 else None)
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
            any_newer = True
        elif cand_qd > flex_dt:
            eff_val = round(p["qty"] * cand_px * mult, 4)
            delta = eff_val - p["val"]
            p["px"] = cand_px
            p["prevPx"] = cand_prev
            p["val"] = eff_val
            p["unrPnl"] = round(p["unrPnl"] + delta, 4)
            p["qSrc"] = cand_src
            p["qDate"] = cand_qd
            sources_used.add(cand_src)
            any_newer = True
        else:
            p["qDate"] = flex_dt
            sources_used.add("Flex")

        if p["ac"] == "OPT":
            live_opt += p["val"]
        else:
            live_stk += p["val"]
            if p.get("qDate") and _norm_ymd(p["qDate"]) > latest_stk_q_date:
                latest_stk_q_date = _norm_ymd(p["qDate"])

    if not any_newer or latest_stk_q_date <= flex_dt:
        # No open STK/ETF quote is strictly newer than Flex: keep Flex authoritative without partial OPT mutation
        return payload

    payload["positions"] = updated_positions

    latest_q_date = latest_stk_q_date
    stk_delta = round(live_stk - flex_stk_sum, 4)
    opt_delta = round(live_opt - flex_opt_sum, 4)
    nav_delta = round(stk_delta + opt_delta, 4)

    # Preserve any intermediate NAV days recorded in previous snapshot between flex_dt and latest_q_date
    if ex_nav_list:
        existing_nav_dates = {_norm_ymd(x.get("d")) for x in nav_series}
        for row in ex_nav_list:
            rd = _norm_ymd(row.get("d"))
            if rd and rd > flex_dt and rd < latest_q_date and rd not in existing_nav_dates:
                nav_series.append(row)
                existing_nav_dates.add(rd)
        nav_series.sort(key=lambda x: _norm_ymd(x.get("d")))

    prev_nav_tot = nav_series[-1]["tot"]
    new_tot = round(flex_latest["tot"] + nav_delta, 4)
    step_delta = round(new_tot - prev_nav_tot, 4)
    day_twr = round((step_delta / prev_nav_tot) * 100.0, 4) if prev_nav_tot > 0 else 0.0

    new_nav = {
        "d": latest_q_date,
        "cash": flex_latest["cash"],
        "stk": round(live_stk, 4),
        "opt": round(live_opt, 4),
        "intAccr": flex_latest["intAccr"],
        "divAccr": flex_latest["divAccr"],
        "tot": new_tot,
    }

    if nav_series[-1]["d"] == latest_q_date:
        nav_series[-1] = new_nav
    else:
        nav_series.append(new_nav)

    if chg_series and chg_series[-1]["d"] == latest_q_date:
        prev = chg_series[-1]
        prev_start = prev.get("start") or prev_nav_tot
        prev["end"] = new_nav["tot"]
        prev["mtm"] = round(new_nav["tot"] - prev_start - prev.get("depWdr", 0.0), 4)
        prev["twr"] = round(((new_nav["tot"] / prev_start) - 1.0) * 100.0, 4) if prev_start > 0 else day_twr
    else:
        chg_series.append({
            "d": latest_q_date,
            "start": prev_nav_tot,
            "end": new_nav["tot"],
            "mtm": step_delta,
            "depWdr": 0.0,
            "div": 0.0,
            "divAccr": 0.0,
            "wht": 0.0,
            "intr": 0.0,
            "intAccr": 0.0,
            "comm": 0.0,
            "ofee": 0.0,
            "fx": 0.0,
            "twr": day_twr,
        })

    if "mtmByAsset" in payload:
        payload["mtmByAsset"]["STK"] = round(payload["mtmByAsset"].get("STK", 0.0) + stk_delta, 2)
        payload["mtmByAsset"]["OPT"] = round(payload["mtmByAsset"].get("OPT", 0.0) + opt_delta, 2)
    payload["cutoffDate"] = latest_q_date
    payload["quoteSource"] = " + ".join(sorted(sources_used)) if sources_used else "Flex"
    return payload


def build_dist(payload: dict, template_path: str, dist_dir: str, styles_path: str = STYLES_PATH) -> None:
    """
    Build dist/ directory:
      - dist/index.html (core payload with recentTrades + cashflows; full ledger lazy-loaded)
      - dist/ledger.json (full sanitized ledger for Tab 3)
      - dist/styles.css (precompiled static Tailwind CSS, if available)
      - dist/favicon.svg
    """
    os.makedirs(dist_dir, exist_ok=True)
    full_ledger = payload.get("ledger", [])

    # Extract lightweight initial slices so Tab 1 ("今日") and cashflows render instantly without 200KB ledger
    recent_trades = [r for r in full_ledger if r.get("code") in ("BUY", "SELL")]
    recent_trades.sort(key=lambda r: (str(r.get("dt") or r.get("rd") or ""), int(r.get("i") or 0)), reverse=True)
    cashflows = [r for r in full_ledger if r.get("code") in ("DEP", "WITH")]
    cashflows.sort(key=lambda r: (str(r.get("dt") or r.get("rd") or ""), int(r.get("i") or 0)), reverse=True)

    slim_payload = dict(payload)
    slim_payload["ledger"] = []
    slim_payload["ledgerCount"] = len(full_ledger)
    slim_payload["ledgerUrl"] = "./ledger.json"
    slim_payload["recentTrades"] = recent_trades[:15]
    slim_payload["cashflows"] = cashflows

    ledger_out = os.path.join(dist_dir, "ledger.json")
    with open(ledger_out, "w", encoding="utf-8") as lf:
        json.dump(full_ledger, lf, ensure_ascii=False, separators=(",", ":"))

    with open(template_path, "r", encoding="utf-8") as f:
        tpl = f.read()
    data_json = json.dumps(slim_payload, ensure_ascii=False, separators=(",", ":"))
    if "__INITIAL_DATA_JSON__" not in tpl:
        raise RuntimeError("Placeholder __INITIAL_DATA_JSON__ not found in template.html")
    html = tpl.replace("__INITIAL_DATA_JSON__", data_json)

    index_out = os.path.join(dist_dir, "index.html")
    with open(index_out, "w", encoding="utf-8") as f:
        f.write(html)

    if styles_path and os.path.exists(styles_path):
        shutil.copy2(styles_path, os.path.join(dist_dir, "styles.css"))

    with open(os.path.join(dist_dir, "favicon.svg"), "w", encoding="utf-8") as ff:
        ff.write(FAVICON_SVG)

    print(
        f"Built {index_out} ({len(html):,} chars) + {ledger_out} ({os.path.getsize(ledger_out):,} bytes), "
        f"cutoffDate={payload.get('cutoffDate')}, quoteSource={payload.get('quoteSource')}"
    )


def main():
    parser = argparse.ArgumentParser(description="Update IBKR overview dashboard")
    parser.add_argument("--offline", action="store_true", help="Skip Flex Web Service and market quote calls")
    parser.add_argument("--scrub-only", action="store_true", help="Scrub PII and prune unused sections in kay-ledger.csv then exit")
    parser.add_argument("--out-dir", default=DIST_DIR, help="Output directory for built static site (default: dist)")
    parser.add_argument("--flex-artifact-dir", default=os.environ.get("FLEX_ARTIFACT_DIR", ""), help="Optional dir to save sanitized raw Flex artifact")
    args = parser.parse_args()

    if args.scrub_only:
        stats = scrub_existing_ledger(CSV_PATH)
        print(
            f"Scrubbed {CSV_PATH}: kept {stats['kept_sections']}/{stats['old_sections']} sections, "
            f"applied {stats['pii_patterns']} PII patterns, flexDate={stats['flex_date']}."
        )
        return

    if not args.offline:
        maybe_fetch_ibkr_flex(CSV_PATH, artifact_dir=args.flex_artifact_dir)

    payload = parse_ibkr_csv(CSV_PATH)
    existing_snapshot = load_existing_snapshot(SNAPSHOT_PATH)

    if not args.offline:
        expected_dt = last_completed_us_trading_date()
        flex_dt = payload.get("flexDate", "")
        positions = payload.get("positions", [])
        closed_exits = payload.get("closedExits", [])

        open_stk_syms = [p["sym"].strip() for p in positions if p.get("ac") == "STK" and p.get("sym")]
        closed_syms = [item["sym"].strip() for item in closed_exits if item.get("sym")]

        if flex_dt and flex_dt >= expected_dt:
            print(f"IBKR Flex ({flex_dt}) is up to date (>= {expected_dt}); keeping official Flex data.")
            missing_prev_stk = backfill_prev_px(positions, flex_dt, existing_snapshot=existing_snapshot)
            fetch_syms = sorted(set(closed_syms + missing_prev_stk))
            batch_quotes = (
                fetch_yahoo_batch_closes(fetch_syms, expected_dt=expected_dt, priority_syms=set(missing_prev_stk))
                if fetch_syms
                else {}
            )
            if missing_prev_stk:
                backfill_prev_px(positions, flex_dt, batch_quotes=batch_quotes, existing_snapshot=existing_snapshot)
            payload["quoteSource"] = "Flex"
            fetch_closed_exit_quotes(closed_exits, preloaded_batch=batch_quotes)
        else:
            batch_quotes = fetch_yahoo_batch_closes(
                open_stk_syms + closed_syms,
                expected_dt=expected_dt,
                priority_syms=set(open_stk_syms),
            )
            quotes = fetch_market_quotes(positions, flex_date=flex_dt, preloaded_batch=batch_quotes)
            payload = apply_quotes_to_payload(payload, quotes, existing_snapshot=existing_snapshot)
            # Backfill prevPx if any position still fell back to Flex
            backfill_prev_px(positions, flex_dt, batch_quotes=batch_quotes, existing_snapshot=existing_snapshot)
            fetch_closed_exit_quotes(closed_exits, preloaded_batch=batch_quotes)

        nav_s = payload.get("navSeries", [])
        if nav_s:
            payload["sp500Series"] = fetch_sp500_history(nav_s[0]["d"], payload.get("cutoffDate") or nav_s[-1]["d"])
    else:
        backfill_prev_px(payload.get("positions", []), payload.get("flexDate", ""), existing_snapshot=existing_snapshot)

    # Detect whether financial data changed vs previous snapshot (ignoring volatile lastUpdatedUtc)
    content_hash = compute_payload_hash(payload)
    prev_hash = existing_snapshot.get("contentHash", "")
    if content_hash == prev_hash and existing_snapshot.get("lastUpdatedUtc"):
        payload["lastUpdatedUtc"] = existing_snapshot["lastUpdatedUtc"]
        print("Financial payload unchanged since last run (preserving lastUpdatedUtc).")
    else:
        payload["lastUpdatedUtc"] = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        save_snapshot(payload, content_hash, SNAPSHOT_PATH)

    build_dist(payload, TEMPLATE_PATH, args.out_dir, STYLES_PATH)


if __name__ == "__main__":
    main()
