"""Automated NEPSE daily data downloader for archive + nepse-extension compatibility.

Downloads and validates:
  1. meta/symbols.csv & meta/symbols.json        (MeroLagani + NepaliPaisa + Chukul)
  2. meta/brokers.csv & meta/brokers.json        (NEPSE active member brokers)
  3. ohlc_unadjusted_stock/unadj_YYYY-MM-DD.csv  (socrateai-compatible daily OHLCV)
  4. market_snapshot/snapshot_YYYY-MM-DD.csv     (NepaliPaisa full EOD snapshot)
  5. ohlc_index/index_YYYY-MM-DD.csv             (NEPSE + sector sub-indices)
  6. history/indices/<ID>.csv                    (900D OHLCV for 200D SMA Market Regime)
  7. history/stocks/<SYMBOL>.csv                 (incremental daily stock OHLCV)
  8. floorsheet/floorsheet_YYYY-MM-DD.csv        (full daily floorsheet, Chukul + MeroLagani fallback)
  9. fundamentals/fundamentals_latest.json/.csv  (EPS, P/E, BV, PBV, Dividends from MeroLagani)
 10. news/latest_news.json                       (ShareSansar announcements & news + sentiment)
 11. extension_data/nepse_extension_backup_latest_5d.json  (Restore Backup JSON for nepse-extension)
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import logging
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
ROOT_DIR = SCRIPT_DIR.parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from build_extension_backup import build_backup
from nepse_common import (
    CHUKUL_SECTOR_TO_INDEX,
    MARKET_REGIME_INDICES,
    NEPSE_BROKERS,
    decode_html,
    http_get_json,
    http_get_text,
    normalize_broker_id,
    npt_now,
    parse_nullable_number,
    parse_number,
    resolve_sector_meta,
    sanitize_symbol,
    strip_tags,
)
import urllib.parse

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("nepse-auto-sync")

POSITIVE_NEWS_RE = re.compile(
    r"\b(bonus|dividend|right share|profit|surge|growth|upgrade|approved|agm|book close|agreement|commissioning)\b",
    re.I,
)
NEGATIVE_NEWS_RE = re.compile(
    r"\b(loss|decline|downgrade|negative watch|penalty|fine|default|suspend|suspension|fraud|delay)\b",
    re.I,
)


def write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, Any]]) -> bool:
    """Write rows to CSV atomically with LF line endings, only when content changed."""
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=fieldnames, extrasaction="ignore", lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    new_text = buf.getvalue()
    if path.exists():
        try:
            if path.read_text(encoding="utf-8") == new_text:
                return False
        except Exception:
            pass
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="\n", encoding="utf-8") as f:
        f.write(new_text)
    return True


def write_json(path: Path, payload: Any, pretty: bool = True) -> bool:
    """Write JSON payload to file cleanly with LF newlines when content changed."""
    new_text = (
        json.dumps(payload, indent=2, ensure_ascii=False)
        if pretty
        else json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
    )
    if path.exists():
        try:
            if path.read_text(encoding="utf-8") == new_text:
                return False
        except Exception:
            pass
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as f:
        f.write(new_text)
    return True


def write_json_if_changed(path: Path, payload: dict[str, Any], data_key: str, pretty: bool = True) -> bool:
    """Write JSON only when the semantic data under `data_key` changed (avoids timestamp churn)."""
    if path.exists():
        try:
            existing = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(existing, dict) and existing.get(data_key) == payload.get(data_key):
                return False
        except Exception:
            pass
    write_json(path, payload, pretty=pretty)
    return True


# ── 1. Live Snapshot & Symbols ────────────────────────────────────────────────


def fetch_nepalipaisa_stock_live() -> tuple[str, list[dict[str, Any]]]:
    """Return (trade_date_ymd, normalized_stocks) from NepaliPaisa GetStockLive."""
    data = http_get_json("https://www.nepalipaisa.com/api/GetStockLive", timeout=25)
    stocks = data.get("result", {}).get("stocks", [])
    if not isinstance(stocks, list) or not stocks:
        return ("", [])

    trade_date = ""
    for row in stocks:
        d = str(row.get("tradeDate") or row.get("asOfDate") or "").strip()[:10]
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}", d):
            trade_date = d
            break
    return (trade_date, stocks)


def parse_merolagani_company_list(html: str) -> list[dict[str, Any]]:
    """Mirror parseMeroLaganiCompanyList from nepse-analyzer-data.js."""
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    blocks = re.split(r'<h3[^>]*class="[^"]*panel-title[^"]*"[^>]*>', html, flags=re.I)[1:]
    row_re = re.compile(
        r'CompanyDetail\.aspx\?symbol=([A-Za-z0-9._/-]+)[^>]*>([^<]+)</a>[\s\S]*?<td[^>]*>([\s\S]*?)</td>',
        re.I,
    )
    for block in blocks:
        m_head = re.search(r"<a[^>]*>([\s\S]*?)</a>", block, flags=re.I)
        heading_raw = re.sub(r"<[^>]+>", "", m_head.group(1)).strip() if m_head else ""
        sec_name, sec_idx = resolve_sector_meta(heading_raw)
        for m in row_re.finditer(block):
            sym = sanitize_symbol(decode_html(m.group(1) or m.group(2)))
            name = decode_html(re.sub(r"<[^>]+>", "", m.group(3) or ""))
            if not sym or sym in seen:
                continue
            seen.add(sym)
            out.append(
                {
                    "symbol": sym,
                    "name": name or sym,
                    "sectorId": 0,
                    "sectorName": sec_name,
                    "sectorIndexSymbol": sec_idx,
                }
            )
    return out


def update_symbols_and_brokers(np_stocks: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Merge symbol master from MeroLagani, NepaliPaisa, and Chukul; write meta files."""
    by_sym: dict[str, dict[str, Any]] = {}

    try:
        ml_html = http_get_text("https://merolagani.com/CompanyList.aspx", timeout=25)
        for item in parse_merolagani_company_list(ml_html):
            by_sym[item["symbol"]] = item
    except Exception as exc:
        log.warning("MeroLagani CompanyList failed: %s", exc)

    try:
        ch_syms = http_get_json("https://chukul.com/api/data/symbol/", timeout=20)
        if isinstance(ch_syms, list):
            for s in ch_syms:
                if not isinstance(s, dict) or not s.get("symbol"):
                    continue
                sym = sanitize_symbol(s["symbol"])
                if not sym:
                    continue
                sec_id = int(parse_number(s.get("sector_id"), 0))
                sec_pair = CHUKUL_SECTOR_TO_INDEX.get(sec_id)
                sec_name = sec_pair[0] if sec_pair else "N/A"
                sec_idx = sec_pair[1] if sec_pair else ""
                cname = str(s.get("name") or "").strip() or sym
                if sym not in by_sym:
                    by_sym[sym] = {
                        "symbol": sym,
                        "name": cname,
                        "sectorId": sec_id,
                        "sectorName": sec_name,
                        "sectorIndexSymbol": sec_idx,
                    }
                else:
                    if by_sym[sym]["sectorId"] == 0 and sec_id:
                        by_sym[sym]["sectorId"] = sec_id
                    if by_sym[sym]["sectorName"] == "N/A" and sec_name != "N/A":
                        by_sym[sym]["sectorName"] = sec_name
                        by_sym[sym]["sectorIndexSymbol"] = sec_idx
    except Exception as exc:
        log.warning("Chukul symbol API failed: %s", exc)

    for q in np_stocks:
        sym = sanitize_symbol(q.get("stockSymbol", ""))
        if not sym:
            continue
        cname = str(q.get("companyName") or "").strip()
        if sym not in by_sym:
            by_sym[sym] = {
                "symbol": sym,
                "name": cname or sym,
                "sectorId": 0,
                "sectorName": "N/A",
                "sectorIndexSymbol": "",
            }
        elif cname and by_sym[sym]["name"] == sym:
            by_sym[sym]["name"] = cname

    symbols_sorted = [by_sym[k] for k in sorted(by_sym)]
    write_csv(
        ROOT_DIR / "meta" / "symbols.csv",
        ["symbol", "name", "sectorId", "sectorName", "sectorIndexSymbol"],
        symbols_sorted,
    )
    write_json_if_changed(
        ROOT_DIR / "meta" / "symbols.json",
        {"updatedAt": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"), "items": symbols_sorted},
        data_key="items",
    )

    broker_rows = [
        {"brokerId": str(bid), "name": name}
        for bid, name in sorted(NEPSE_BROKERS.items())
    ]
    write_csv(ROOT_DIR / "meta" / "brokers.csv", ["brokerId", "name"], broker_rows)
    write_json(ROOT_DIR / "meta" / "brokers.json", broker_rows)
    log.info("Saved meta/symbols (%d) and meta/brokers (%d)", len(symbols_sorted), len(broker_rows))
    return symbols_sorted


# ── 2. Daily Stock OHLCV & Per-Stock History ──────────────────────────────────


def append_bar_to_history_csv(csv_path: Path, row: dict[str, Any]) -> None:
    """Upsert a single OHLCV date row into a history CSV sorted by date."""
    existing: dict[str, dict[str, Any]] = {}
    fields = ["date", "open", "high", "low", "close", "volume"]
    if csv_path.exists():
        with csv_path.open("r", encoding="utf-8", errors="ignore", newline="") as f:
            for r in csv.DictReader(f):
                d = str(r.get("date") or "").strip()[:10]
                if d:
                    existing[d] = {k: r.get(k, "") for k in fields}
    existing[row["date"]] = {k: row[k] for k in fields}
    ordered = [existing[d] for d in sorted(existing)]
    write_csv(csv_path, fields, ordered)


def save_daily_stock_ohlc_and_snapshot(trade_date: str, np_stocks: list[dict[str, Any]]) -> None:
    """Write socrateai-compatible unadj_YYYY-MM-DD.csv, snapshot, and per-stock history."""
    unadj_rows: list[dict[str, Any]] = []
    snap_rows: list[dict[str, Any]] = []

    for r in sorted(np_stocks, key=lambda x: str(x.get("stockSymbol") or "")):
        sym = sanitize_symbol(r.get("stockSymbol", ""))
        if not sym:
            continue
        close = parse_number(r.get("closingPrice"))
        if close <= 0:
            continue
        op = parse_number(r.get("openingPrice")) or close
        hi = parse_number(r.get("maxPrice")) or max(op, close)
        lo = parse_number(r.get("minPrice")) or min(op, close)
        vol = int(parse_number(r.get("volume")))

        unadj_rows.append(
            {
                "date": trade_date,
                "close": close,
                "open": op,
                "high": hi,
                "low": lo,
                "volume": vol,
                "symbol": sym,
            }
        )
        snap_rows.append(
            {
                "tradeDate": trade_date,
                "stockSymbol": sym,
                "companyName": str(r.get("companyName") or "").strip(),
                "openingPrice": op,
                "maxPrice": hi,
                "minPrice": lo,
                "closingPrice": close,
                "previousClosing": parse_number(r.get("previousClosing")),
                "differenceRs": parse_number(r.get("differenceRs")),
                "percentChange": parse_number(r.get("percentChange")),
                "volume": vol,
                "amount": parse_number(r.get("amount")),
                "noOfTransactions": int(parse_number(r.get("noOfTransactions"))),
                "asOfDate": str(r.get("asOfDate") or ""),
            }
        )

        safe_sym = sym.replace("/", "-")
        append_bar_to_history_csv(
            ROOT_DIR / "history" / "stocks" / f"{safe_sym}.csv",
            {"date": trade_date, "open": op, "high": hi, "low": lo, "close": close, "volume": vol},
        )

    write_csv(
        ROOT_DIR / "ohlc_unadjusted_stock" / f"unadj_{trade_date}.csv",
        ["date", "close", "open", "high", "low", "volume", "symbol"],
        unadj_rows,
    )
    snap_fields = [
        "tradeDate",
        "stockSymbol",
        "companyName",
        "openingPrice",
        "maxPrice",
        "minPrice",
        "closingPrice",
        "previousClosing",
        "differenceRs",
        "percentChange",
        "volume",
        "amount",
        "noOfTransactions",
        "asOfDate",
    ]
    write_csv(ROOT_DIR / "market_snapshot" / f"snapshot_{trade_date}.csv", snap_fields, snap_rows)
    write_json(ROOT_DIR / "market_snapshot" / "latest.json", {"tradeDate": trade_date, "stocks": snap_rows}, pretty=False)
    log.info("Saved stock OHLCV + snapshot for %s (%d stocks)", trade_date, len(unadj_rows))


def fetch_sharesansar_udf_bars(base_url: str, query_symbol: str, days: int = 900) -> list[dict[str, Any]]:
    """Fetch 1D OHLCV bars from ShareSansar TradingView UDF endpoint (handles ~320-bar chunks)."""
    to_sec = int(time.time()) + 86400
    from_sec = int(time.time()) - max(90, days) * 86400
    by_date: dict[str, dict[str, Any]] = {}

    def fetch_chunk(f_sec: int, t_sec: int) -> tuple[list[dict[str, Any]], int | None]:
        url = (
            f"{base_url}?symbol={urllib.parse.quote(query_symbol)}"
            f"&resolution=1D&from={f_sec}&to={t_sec}&countback=1200"
        )
        j = http_get_json(url, timeout=20)
        if not isinstance(j, dict) or j.get("s") != "ok" or not isinstance(j.get("t"), list):
            return ([], None)
        ts_list = j["t"]
        bars: list[dict[str, Any]] = []
        min_ts: int | None = None
        for i, raw_ts in enumerate(ts_list):
            ts = int(parse_number(raw_ts))
            close = parse_number((j.get("c") or [0])[i] if i < len(j.get("c") or []) else 0)
            if ts <= 0 or close <= 0:
                continue
            if min_ts is None or ts < min_ts:
                min_ts = ts
            op = parse_number((j.get("o") or [0])[i] if i < len(j.get("o") or []) else 0) or close
            hi = parse_number((j.get("h") or [0])[i] if i < len(j.get("h") or []) else 0) or max(op, close)
            lo = parse_number((j.get("l") or [0])[i] if i < len(j.get("l") or []) else 0) or min(op, close)
            vol = parse_number((j.get("v") or [0])[i] if i < len(j.get("v") or []) else 0)
            d_str = datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d")
            bars.append({"date": d_str, "open": op, "high": hi, "low": lo, "close": close, "volume": vol})
        return (bars, min_ts)

    cursor_to = to_sec
    for _ in range(5):
        bars, min_ts = fetch_chunk(from_sec, cursor_to)
        if not bars:
            break
        added_new = False
        for b in bars:
            if b["date"] not in by_date:
                by_date[b["date"]] = b
                added_new = True
        if not added_new or not min_ts or min_ts <= from_sec + 10 * 86400 or len(bars) < 200:
            break
        cursor_to = min_ts - 86400

    return [by_date[d] for d in sorted(by_date)]


def backfill_stock_histories(symbols: list[str], min_rows: int = 200, max_workers: int = 8) -> None:
    """Backfill ShareSansar UDF history for stocks that lack >=200D history locally."""
    need = []
    for sym in symbols:
        p = ROOT_DIR / "history" / "stocks" / f"{sym.replace('/', '-')}.csv"
        if p.exists():
            with p.open("r", encoding="utf-8", errors="ignore") as f:
                if sum(1 for _ in f) - 1 >= min_rows:
                    continue
        need.append(sym)
    if not need:
        log.info("All %d stocks already have >=%d history bars.", len(symbols), min_rows)
        return

    log.info("Backfilling historical OHLCV for %d stocks via ShareSansar UDF...", len(need))
    base_url = "https://www.sharesansar.com/company-chart/history"

    def worker(sym: str) -> tuple[str, int]:
        try:
            bars = fetch_sharesansar_udf_bars(base_url, sym, days=1460)
            if not bars:
                return (sym, 0)
            p = ROOT_DIR / "history" / "stocks" / f"{sym.replace('/', '-')}.csv"
            existing: dict[str, dict[str, Any]] = {}
            fields = ["date", "open", "high", "low", "close", "volume"]
            if p.exists():
                with p.open("r", encoding="utf-8", errors="ignore", newline="") as f:
                    for r in csv.DictReader(f):
                        d = str(r.get("date") or "").strip()[:10]
                        if d:
                            existing[d] = {k: r.get(k, "") for k in fields}
            for b in bars:
                existing.setdefault(b["date"], b)
            write_csv(p, fields, [existing[d] for d in sorted(existing)])
            return (sym, len(existing))
        except Exception:
            return (sym, 0)

    ok_cnt = 0
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        for _, cnt in pool.map(worker, need):
            if cnt > 0:
                ok_cnt += 1
    log.info("Backfilled OHLCV history for %d/%d stocks.", ok_cnt, len(need))


# ── 3. NEPSE & Sector Sub-Indices ─────────────────────────────────────────────


def update_indices(trade_date: str) -> None:
    """Fetch live index snapshot + 900D ShareSansar UDF history for Market Regime."""
    live_by_name: dict[str, dict[str, Any]] = {}
    for ep in ("GetIndexLive", "GetSubIndexLive"):
        try:
            res = http_get_json(f"https://www.nepalipaisa.com/api/{ep}", timeout=20)
            for r in res.get("result") or []:
                name = str(r.get("indexName") or "").strip()
                val = parse_number(r.get("indexValue"))
                if name and val > 0:
                    live_by_name[name.upper()] = r
        except Exception as exc:
            log.warning("NepaliPaisa %s failed: %s", ep, exc)

    daily_rows: list[dict[str, Any]] = []
    for meta in MARKET_REGIME_INDICES:
        live = live_by_name.get(meta["npName"].upper()) or live_by_name.get(meta["label"].upper())
        hist_path = ROOT_DIR / "history" / "indices" / f"{meta['id']}.csv"
        existing: dict[str, dict[str, Any]] = {}
        fields = ["date", "open", "high", "low", "close", "volume"]
        if hist_path.exists():
            with hist_path.open("r", encoding="utf-8", errors="ignore", newline="") as f:
                for r in csv.DictReader(f):
                    d = str(r.get("date") or "").strip()[:10]
                    if d:
                        existing[d] = {k: r.get(k, "") for k in fields}

        # Backfill full 900D history if < 220 bars; otherwise fetch recent window
        lookback = 900 if len(existing) < 220 else 45
        try:
            udf_bars = fetch_sharesansar_udf_bars(
                "https://www.sharesansar.com/nepse-candlestick-chart/history",
                meta["ssSymbol"],
                days=lookback,
            )
            for b in udf_bars:
                existing[b["date"]] = b
        except Exception as exc:
            log.warning("Index UDF %s failed: %s", meta["ssSymbol"], exc)

        if live:
            l_date = str(live.get("asOfDate") or trade_date)[:10] or trade_date
            close_val = parse_number(live.get("indexValue"))
            op_val = parse_number(live.get("openingValue")) or close_val
            hi_val = parse_number(live.get("dayHigh")) or max(op_val, close_val)
            lo_val = parse_number(live.get("dayLow")) or min(op_val, close_val)
            vol_val = parse_number(live.get("volume"))
            turn_val = parse_number(live.get("turnover"))

            if re.fullmatch(r"\d{4}-\d{2}-\d{2}", l_date) and close_val > 0:
                existing[l_date] = {
                    "date": l_date,
                    "open": op_val,
                    "high": max(hi_val, close_val),
                    "low": min(lo_val, close_val),
                    "close": close_val,
                    "volume": vol_val,
                }
            daily_rows.append(
                {
                    "date": l_date,
                    "indexId": meta["id"],
                    "indexName": meta["label"],
                    "ssSymbol": meta["ssSymbol"],
                    "open": op_val,
                    "high": hi_val,
                    "low": lo_val,
                    "close": close_val,
                    "previousValue": parse_number(live.get("previousValue")),
                    "difference": parse_number(live.get("difference")),
                    "percentChange": parse_number(live.get("percentChange")),
                    "volume": vol_val,
                    "turnover": turn_val,
                }
            )

        if existing:
            write_csv(hist_path, fields, [existing[d] for d in sorted(existing)])

    if daily_rows:
        eff_date = daily_rows[0]["date"] or trade_date
        write_csv(
            ROOT_DIR / "ohlc_index" / f"index_{eff_date}.csv",
            [
                "date",
                "indexId",
                "indexName",
                "ssSymbol",
                "open",
                "high",
                "low",
                "close",
                "previousValue",
                "difference",
                "percentChange",
                "volume",
                "turnover",
            ],
            daily_rows,
        )
    log.info("Updated %d index histories & daily index snapshot.", len(MARKET_REGIME_INDICES))


# ── 4. Full-Market Floorsheet (Chukul Primary + MeroLagani Fallback) ──────────


def fetch_chukul_floorsheet_day(symbols: list[str], target_date: str, max_workers: int = 16) -> list[dict[str, Any]]:
    """Fetch full-market floorsheet for target_date from Chukul per-symbol endpoint."""
    by_tx: dict[str, dict[str, Any]] = {}

    def worker(sym: str) -> list[dict[str, Any]]:
        url = f"https://chukul.com/api/data/floorsheet/?symbol={urllib.parse.quote(sym, safe='')}&date={urllib.parse.quote(target_date)}"
        try:
            rows = http_get_json(url, timeout=15, retries=2)
            return rows if isinstance(rows, list) else []
        except Exception:
            return []

    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        for rows in pool.map(worker, symbols):
            for r in rows:
                tx = str(r.get("transaction") or "").strip()
                sym = sanitize_symbol(r.get("symbol", ""))
                buyer = normalize_broker_id(r.get("buyer"))
                seller = normalize_broker_id(r.get("seller"))
                qty = parse_number(r.get("quantity") or r.get("qty"))
                rate = parse_number(r.get("rate"))
                amt = parse_number(r.get("amount")) or round(qty * rate, 2)
                if not tx or not sym or not buyer or not seller or qty <= 0:
                    continue
                by_tx[tx] = {
                    "transaction": tx,
                    "symbol": sym,
                    "buyer": buyer,
                    "seller": seller,
                    "quantity": qty,
                    "rate": rate,
                    "amount": amt,
                    "date": target_date,
                }

    return [by_tx[tx] for tx in sorted(by_tx)]


def fetch_merolagani_floorsheet_day(target_date: str) -> list[dict[str, Any]]:
    """Fallback full-market floorsheet scraper via MeroLagani Floorsheet.aspx."""
    import http.cookiejar

    cj = http.cookiejar.CookieJar()
    opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cj))
    opener.addheaders = [
        (
            "User-Agent",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/126.0.0.0 Safari/537.36",
        ),
        ("Origin", "https://merolagani.com"),
        ("Referer", "https://merolagani.com/Floorsheet.aspx"),
    ]
    url = "https://merolagani.com/Floorsheet.aspx"

    def extract_hidden(page_html: str) -> dict[str, str]:
        fields: dict[str, str] = {}
        for m in re.finditer(r'<input[^>]+type=["\']hidden["\'][^>]*>', page_html, re.I):
            tag = m.group(0)
            nm = re.search(r'name=["\']([^"\']+)["\']', tag, re.I)
            vl = re.search(r'value=["\']([^"\']*)["\']', tag, re.I)
            if nm:
                fields[nm.group(1)] = decode_html(vl.group(1)) if vl else ""
        return fields

    dt_obj = datetime.strptime(target_date, "%Y-%m-%d")
    ml_date = dt_obj.strftime("%m/%d/%Y")

    page_html = opener.open(url, timeout=30).read().decode("utf-8", errors="ignore")
    payload = extract_hidden(page_html)
    payload["ctl00$ContentPlaceHolder1$txtFloorsheetDateFilter"] = ml_date
    payload["__EVENTTARGET"] = "ctl00$ContentPlaceHolder1$lbtnSearchFloorsheet"
    payload["__EVENTARGUMENT"] = ""

    req = urllib.request.Request(url, data=urllib.parse.urlencode(payload).encode("utf-8"))
    page_html = opener.open(req, timeout=30).read().decode("utf-8", errors="ignore")
    if "divNoData" in page_html:
        return []

    by_tx: dict[str, dict[str, Any]] = {}
    row_re = re.compile(r"<tr[^>]*>([\s\S]*?)</tr>", re.I)
    cell_re = re.compile(r"<td[^>]*>([\s\S]*?)</td>", re.I)

    for page_num in range(1, 500):
        tbl_m = re.search(r'<table[^>]+class="[^"]*table-bordered[^"]*"[^>]*>([\s\S]*?)</table>', page_html, re.I)
        if not tbl_m:
            break
        tbody_m = re.search(r"<tbody[^>]*>([\s\S]*?)</tbody>", tbl_m.group(1), re.I)
        body_str = tbody_m.group(1) if tbody_m else tbl_m.group(1)
        for rm in row_re.finditer(body_str):
            cols = [decode_html(re.sub(r"<[^>]+>", "", c.group(1))) for c in cell_re.finditer(rm.group(1))]
            if len(cols) < 8:
                continue
            tx = cols[1].strip()
            sym = sanitize_symbol(cols[2])
            buyer = normalize_broker_id(cols[3])
            seller = normalize_broker_id(cols[4])
            qty = parse_number(cols[5])
            rate = parse_number(cols[6])
            amt = parse_number(cols[7]) or round(qty * rate, 2)
            if not tx or not sym or not buyer or not seller or qty <= 0:
                continue
            by_tx[tx] = {
                "transaction": tx,
                "symbol": sym,
                "buyer": buyer,
                "seller": seller,
                "quantity": qty,
                "rate": rate,
                "amount": amt,
                "date": target_date,
            }

        next_m = None
        next_tag_m = re.search(r"<a\b[^>]*title=[\"']Next Page[\"'][^>]*>", page_html, re.I)
        if next_tag_m:
            next_m = re.search(
                r"changePageIndex\([\"']([^\"']+)[\"'],\s*[\"']([^\"']+)[\"'],\s*[\"']([^\"']+)[\"']\)",
                next_tag_m.group(0),
                re.I,
            )
        if not next_m:
            break
        next_page, hidden_id, submit_id = next_m.group(1), next_m.group(2), next_m.group(3)
        h_in = re.search(rf'id="{re.escape(hidden_id)}"[^>]*name="([^"]+)"', page_html, re.I)
        s_in = re.search(rf'id="{re.escape(submit_id)}"[^>]*name="([^"]+)"', page_html, re.I)
        if not h_in or not s_in:
            break
        payload = extract_hidden(page_html)
        payload[h_in.group(1)] = next_page
        payload[s_in.group(1)] = ""
        payload["ctl00$ContentPlaceHolder1$txtFloorsheetDateFilter"] = ml_date
        req = urllib.request.Request(url, data=urllib.parse.urlencode(payload).encode("utf-8"))
        page_html = opener.open(req, timeout=30).read().decode("utf-8", errors="ignore")
        time.sleep(0.5)

    return [by_tx[tx] for tx in sorted(by_tx)]


def detect_missing_recent_trading_dates(
    live_date: str,
    lookback_days: int = 10,
) -> list[str]:
    """Find recent confirmed trading dates (from NEPSE index history + live_date) missing floorsheet CSVs."""
    today_str = npt_now().strftime("%Y-%m-%d")
    cutoff_str = (npt_now() - timedelta(days=max(1, lookback_days))).strftime("%Y-%m-%d")
    trading_dates: set[str] = set()

    nepse_idx_csv = ROOT_DIR / "history" / "indices" / "NEPSE.csv"
    if nepse_idx_csv.exists():
        try:
            with nepse_idx_csv.open("r", encoding="utf-8", errors="ignore", newline="") as f:
                for r in csv.DictReader(f):
                    d = str(r.get("date") or "").strip()[:10]
                    if cutoff_str <= d <= today_str:
                        trading_dates.add(d)
        except Exception:
            pass

    if cutoff_str <= live_date <= today_str:
        trading_dates.add(live_date)

    missing: list[str] = []
    for d in sorted(trading_dates):
        out_path = ROOT_DIR / "floorsheet" / f"floorsheet_{d}.csv"
        if not out_path.exists() or out_path.stat().st_size <= 200:
            missing.append(d)
    return missing


def update_floorsheet(
    target_date: str,
    symbols: list[str],
    force: bool = False,
    priority_symbols: list[str] | None = None,
    expected_tx_count: int = 0,
) -> Path | None:
    """Download floorsheet_YYYY-MM-DD.csv if not already present (or if force=True)."""
    out_path = ROOT_DIR / "floorsheet" / f"floorsheet_{target_date}.csv"
    if out_path.exists() and not force and out_path.stat().st_size > 200:
        log.info("Floorsheet %s already exists (%s), skipping download.", target_date, out_path.name)
        return out_path

    primary_syms = priority_symbols if priority_symbols and len(priority_symbols) >= 50 else symbols
    log.info("Downloading floorsheet for %s across %d symbols via Chukul...", target_date, len(primary_syms))
    rows = fetch_chukul_floorsheet_day(primary_syms, target_date)

    if primary_syms is not symbols and (len(rows) < 50 or (expected_tx_count > 100 and len(rows) < int(expected_tx_count * 0.9))):
        remaining_syms = [s for s in symbols if s not in set(primary_syms)]
        if remaining_syms:
            log.info("Checking %d extra symbols for %s (got %d rows vs expected ~%d)...", len(remaining_syms), target_date, len(rows), expected_tx_count)
            extra = fetch_chukul_floorsheet_day(remaining_syms, target_date)
            if extra:
                merged = {r["transaction"]: r for r in rows}
                for r in extra:
                    merged[r["transaction"]] = r
                rows = [merged[tx] for tx in sorted(merged)]

    if len(rows) < 50:
        log.warning("Chukul returned %d rows for %s; trying MeroLagani fallback...", len(rows), target_date)
        ml_rows = fetch_merolagani_floorsheet_day(target_date)
        if len(ml_rows) > len(rows):
            rows = ml_rows

    if not rows:
        log.warning("No valid non-hidden floorsheet rows found for %s (market may be closed or settlement pending).", target_date)
        return None

    write_csv(
        out_path,
        ["transaction", "symbol", "buyer", "seller", "quantity", "rate", "amount", "date"],
        rows,
    )
    log.info("Saved %s (%d contracts)", out_path, len(rows))
    return out_path


# ── 5. Company Fundamentals & Market News ─────────────────────────────────────


def parse_merolagani_fundamentals(symbol: str, html: str) -> dict[str, Any] | None:
    """Mirror parseMeroLaganiFundamentals from nepse-analyzer-data.js."""
    txt = strip_tags(html)
    m_name = re.search(
        r'id="ctl00_ContentPlaceHolder1_CompanyDetail1_companyName"[^>]*>([\s\S]*?)</span>',
        html,
        re.I,
    )
    company_name = decode_html(re.sub(r"<[^>]+>", "", m_name.group(1))) if m_name else None

    m_ltp = re.search(r'id="ctl00_ContentPlaceHolder1_CompanyDetail1_lblMarketPrice"[^>]*>([^<]+)<', html, re.I)
    ltp_raw = m_ltp.group(1) if m_ltp else (re.search(r"Market Price\s*\|\s*(?:\|\s*)*([0-9,]+(?:\.\d+)?)", txt, re.I) or [None, None])[1]

    m_pct = re.search(r'id="ctl00_ContentPlaceHolder1_CompanyDetail1_lblChange"[^>]*>([^<]+)<', html, re.I)
    pct_raw = m_pct.group(1) if m_pct else (re.search(r"% Change\s*\|\s*(?:\|\s*)*([-+]?[0-9,.]+\s*%?)", txt, re.I) or [None, None])[1]

    eps_m = re.search(r"\|\s*EPS\s*\|\s*(?:\|\s*)*([-+]?[0-9,.]+)(?:\s*\|\s*\(([^)]+)\))?", txt, re.I)
    pe_m = re.search(r"P/E Ratio\s*\|\s*(?:\|\s*)*([-+]?[0-9,.]+)", txt, re.I)
    bv_m = re.search(r"Book Value\s*\|\s*(?:\|\s*)*([-+]?[0-9,.]+)", txt, re.I)
    pbv_m = re.search(r"\|\s*PBV\s*\|\s*(?:\|\s*)*([-+]?[0-9,.]+)", txt, re.I)
    shares_m = re.search(r"Shares Outstanding\s*\|\s*(?:\|\s*)*([0-9,.]+)", txt, re.I)
    w52_m = re.search(r"52 Weeks High - Low\s*\|\s*(?:\|\s*)*([0-9,.]+)\s*-\s*([0-9,.]+)", txt, re.I)
    avg120_m = re.search(r"120 Day Average\s*\|\s*(?:\|\s*)*([0-9,.]+)", txt, re.I)
    yield_m = re.search(r"1 Year Yield\s*\|\s*(?:\|\s*)*([-+]?[0-9,.]+\s*%?)", txt, re.I)
    last_tr_m = re.search(r"Last Traded On\s*\|\s*(?:\|\s*)*(\d{4}/\d{2}/\d{2}\s+\d{2}:\d{2}:\d{2})", txt, re.I)
    div_m = re.search(r"%\s*Dividend\s*\|\s*(?:\|\s*)*([0-9,.]+)(?:\s*\|\s*\(([^)]+)\))?", txt, re.I)
    bonus_m = re.search(r"\|\s*Bonus\s*\|\s*(?:\|\s*)*([0-9,.]+)(?:\s*\|\s*\(([^)]+)\))?", txt, re.I)

    eps = parse_nullable_number(eps_m.group(1) if eps_m else None)
    pe = parse_nullable_number(pe_m.group(1) if pe_m else None)
    bv = parse_nullable_number(bv_m.group(1) if bv_m else None)
    pbv = parse_nullable_number(pbv_m.group(1) if pbv_m else None)
    mkt_price = parse_nullable_number(ltp_raw)

    if eps is None and pe is None and bv is None and mkt_price is None:
        return None

    return {
        "symbol": symbol,
        "source": "merolagani.com",
        "companyName": company_name,
        "marketPrice": mkt_price,
        "pctChange": parse_nullable_number(pct_raw),
        "lastTradedOn": last_tr_m.group(1) if last_tr_m else None,
        "sharesOutstanding": parse_nullable_number(shares_m.group(1) if shares_m else None),
        "week52High": parse_nullable_number(w52_m.group(1) if w52_m else None),
        "week52Low": parse_nullable_number(w52_m.group(2) if w52_m else None),
        "avg120": parse_nullable_number(avg120_m.group(1) if avg120_m else None),
        "yield1yPct": parse_nullable_number(yield_m.group(1) if yield_m else None),
        "eps": eps,
        "epsPeriod": eps_m.group(2) if eps_m and eps_m.group(2) else None,
        "pe": pe,
        "bookValue": bv,
        "pbv": pbv,
        "latestDividendPct": parse_nullable_number(div_m.group(1) if div_m else None),
        "latestDividendFy": div_m.group(2) if div_m and div_m.group(2) else None,
        "latestBonusPct": parse_nullable_number(bonus_m.group(1) if bonus_m else None),
        "latestBonusFy": bonus_m.group(2) if bonus_m and bonus_m.group(2) else None,
    }


def update_fundamentals(symbols: list[str], max_workers: int = 10) -> None:
    """Fetch company fundamentals from MeroLagani for all active symbols."""
    log.info("Fetching fundamentals for %d symbols from MeroLagani...", len(symbols))

    def worker(sym: str) -> dict[str, Any] | None:
        url = f"https://merolagani.com/CompanyDetail.aspx?symbol={urllib.parse.quote(sym)}"
        try:
            html = http_get_text(url, timeout=15, retries=2)
            return parse_merolagani_fundamentals(sym, html)
        except Exception:
            return None

    results: list[dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = [pool.submit(worker, sym) for sym in symbols]
        for fut in as_completed(futures):
            row = fut.result()
            if row:
                results.append(row)

    results.sort(key=lambda r: r["symbol"])
    if not results:
        log.warning("No fundamentals retrieved; keeping previous file if present.")
        return

    fields = [
        "symbol",
        "companyName",
        "marketPrice",
        "pctChange",
        "lastTradedOn",
        "sharesOutstanding",
        "week52High",
        "week52Low",
        "avg120",
        "yield1yPct",
        "eps",
        "epsPeriod",
        "pe",
        "bookValue",
        "pbv",
        "latestDividendPct",
        "latestDividendFy",
        "latestBonusPct",
        "latestBonusFy",
    ]
    write_csv(ROOT_DIR / "fundamentals" / "fundamentals_latest.csv", fields, results)
    write_json_if_changed(
        ROOT_DIR / "fundamentals" / "fundamentals_latest.json",
        {
            "updatedAt": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "count": len(results),
            "bySymbol": {r["symbol"]: r for r in results},
        },
        data_key="bySymbol",
    )
    log.info("Saved fundamentals for %d symbols.", len(results))


def parse_sharesansar_news(html: str, kind: str) -> list[dict[str, Any]]:
    """Mirror parseShareSansarItems from nepse-analyzer-data.js."""
    pat = re.compile(
        r'<a[^>]+href="(https://www\.sharesansar\.com/newsdetail/[^"]+)"[^>]*>[\s\S]*?'
        r'<h4[^>]*class="[^"]*featured-news-title[^"]*"[^>]*>([\s\S]*?)</h4>',
        re.I,
    )
    items: list[dict[str, Any]] = []
    seen: set[str] = set()
    for m in pat.finditer(html):
        url = m.group(1).strip()
        title = decode_html(re.sub(r"<[^>]+>", "", m.group(2)))
        if not title or url in seen:
            continue
        seen.add(url)
        sentiment = "NEUTRAL"
        if POSITIVE_NEWS_RE.search(title) and not NEGATIVE_NEWS_RE.search(title):
            sentiment = "POSITIVE"
        elif NEGATIVE_NEWS_RE.search(title):
            sentiment = "NEGATIVE"
        items.append({"title": title, "url": url, "kind": kind, "sentiment": sentiment})
    return items


def update_news() -> None:
    """Fetch NEPSE announcements and latest news headlines from ShareSansar."""
    items: list[dict[str, Any]] = []
    for url, kind in (
        ("https://www.sharesansar.com/category/nepse-announcement", "announcement"),
        ("https://www.sharesansar.com/category/latest", "news"),
    ):
        try:
            html = http_get_text(url, timeout=20)
            items.extend(parse_sharesansar_news(html, kind))
        except Exception as exc:
            log.warning("ShareSansar %s failed: %s", kind, exc)

    if items:
        write_json_if_changed(
            ROOT_DIR / "news" / "latest_news.json",
            {
                "source": "sharesansar.com",
                "updatedAt": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                "count": len(items),
                "items": items,
            },
            data_key="items",
        )
        log.info("Saved %d news/announcement items.", len(items))


# ── Orchestrator ──────────────────────────────────────────────────────────────


def write_extension_manifest(backup_days: int = 5) -> None:
    """Write a compact extension_data/manifest.json index for nepse-extension."""
    fs_dates = sorted(
        p.stem.replace("floorsheet_", "")
        for p in (ROOT_DIR / "floorsheet").glob("floorsheet_*.csv")
        if re.fullmatch(r"floorsheet_\d{4}-\d{2}-\d{2}", p.stem)
    )
    unadj_files = sorted((ROOT_DIR / "ohlc_unadjusted_stock").glob("unadj_*.csv"))
    snap_files = sorted((ROOT_DIR / "market_snapshot").glob("snapshot_*.csv"))
    idx_files = sorted((ROOT_DIR / "ohlc_index").glob("index_*.csv"))

    latest_fs = fs_dates[-1] if fs_dates else ""
    latest_unadj = unadj_files[-1].stem.replace("unadj_", "") if unadj_files else ""
    latest_snap = snap_files[-1].stem.replace("snapshot_", "") if snap_files else ""
    latest_idx = idx_files[-1].stem.replace("index_", "") if idx_files else ""

    data_body = {
        "repo": "simple1314z/nepse-auto-data",
        "branch": "main",
        "latestFloorsheetDate": latest_fs,
        "latestStockDate": latest_snap or latest_unadj,
        "latestIndexDate": latest_idx,
        "firstFloorsheetDate": fs_dates[0] if fs_dates else "",
        "totalFloorsheetDays": len(fs_dates),
        "recentFloorsheetDates": list(reversed(fs_dates[-90:])),
        "allFloorsheetDates": fs_dates,
        "paths": {
            "symbols": "meta/symbols.json",
            "symbolsCsv": "meta/symbols.csv",
            "brokersCsv": "meta/brokers.csv",
            "marketSnapshotLatest": "market_snapshot/latest.json",
            "marketSnapshotCsv": f"market_snapshot/snapshot_{latest_snap}.csv" if latest_snap else "",
            "ohlcUnadjustedCsv": f"ohlc_unadjusted_stock/unadj_{latest_unadj}.csv" if latest_unadj else "",
            "ohlcIndexCsv": f"ohlc_index/index_{latest_idx}.csv" if latest_idx else "",
            "fundamentalsLatest": "fundamentals/fundamentals_latest.json",
            "fundamentalsCsv": "fundamentals/fundamentals_latest.csv",
            "newsLatest": "news/latest_news.json",
            "backup5d": f"extension_data/nepse_extension_backup_latest_{backup_days}d.json",
            "floorsheetPattern": "floorsheet/floorsheet_{DATE}.csv",
            "stockHistoryPattern": "history/stocks/{SYMBOL}.csv",
            "indexHistoryPattern": "history/indices/{ID}.csv",
        },
    }
    payload = {
        "updatedAt": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "data": data_body,
    }
    # Keep top-level fields easily accessible alongside `data` for simple consumers
    manifest_out = {
        "updatedAt": payload["updatedAt"],
        **data_body,
    }
    manifest_path = ROOT_DIR / "extension_data" / "manifest.json"
    if manifest_path.exists():
        try:
            existing = json.loads(manifest_path.read_text(encoding="utf-8"))
            existing_body = {k: v for k, v in existing.items() if k != "updatedAt"}
            if existing_body == data_body:
                return
        except Exception:
            pass
    write_json(manifest_path, manifest_out, pretty=False)
    log.info("Updated extension_data/manifest.json (latestFloorsheetDate=%s, total=%d)", latest_fs, len(fs_dates))


def main() -> None:
    parser = argparse.ArgumentParser(description="Download daily NEPSE data & extension datasets.")
    parser.add_argument("--date", type=str, default="", help="Override trading date (YYYY-MM-DD) for floorsheet.")
    parser.add_argument("--force-floorsheet", action="store_true", help="Re-download floorsheet even if file exists.")
    parser.add_argument("--skip-fundamentals", action="store_true", help="Skip MeroLagani per-symbol fundamentals.")
    parser.add_argument("--skip-news", action="store_true", help="Skip ShareSansar announcements/news.")
    parser.add_argument("--backfill-stock-history", action="store_true", help="Backfill >=200D stock OHLCV via ShareSansar UDF.")
    parser.add_argument("--backup-days", type=int, default=5, help="Days to include in extension_data Restore Backup JSON.")
    args = parser.parse_args()

    log.info("Starting NEPSE sync (NPT=%s)...", npt_now().strftime("%Y-%m-%d %H:%M:%S"))
    live_date, np_stocks = fetch_nepalipaisa_stock_live()
    if not live_date or not np_stocks:
        log.error("Failed to retrieve GetStockLive snapshot.")
        sys.exit(1)

    target_date = args.date.strip()
    symbols_meta = update_symbols_and_brokers(np_stocks)

    live_symbols = sorted({sanitize_symbol(r.get("stockSymbol", "")) for r in np_stocks if r.get("stockSymbol")})
    traded_live_symbols = sorted(
        {
            sanitize_symbol(r.get("stockSymbol", ""))
            for r in np_stocks
            if r.get("stockSymbol") and (parse_number(r.get("volume")) > 0 or parse_number(r.get("noOfTransactions")) > 0)
        }
    )
    expected_tx_total = sum(int(parse_number(r.get("noOfTransactions"))) for r in np_stocks)
    all_symbols = sorted({m["symbol"] for m in symbols_meta} | set(live_symbols))

    save_daily_stock_ohlc_and_snapshot(live_date, np_stocks)
    update_indices(live_date)

    if args.backfill_stock_history:
        backfill_stock_histories(live_symbols)

    if target_date:
        dates_to_sync = [target_date]
    else:
        dates_to_sync = detect_missing_recent_trading_dates(live_date, lookback_days=10)
        if live_date not in dates_to_sync:
            dates_to_sync.append(live_date)

    for fs_date in dates_to_sync:
        is_live_day = fs_date == live_date
        update_floorsheet(
            fs_date,
            all_symbols,
            force=args.force_floorsheet and is_live_day,
            priority_symbols=(traded_live_symbols or live_symbols),
            expected_tx_count=expected_tx_total if is_live_day else 0,
        )

    if not args.skip_fundamentals:
        update_fundamentals(live_symbols)
    if not args.skip_news:
        update_news()

    backup_out = ROOT_DIR / "extension_data" / f"nepse_extension_backup_latest_{args.backup_days}d.json"
    if (ROOT_DIR / "floorsheet").exists() and any((ROOT_DIR / "floorsheet").glob("floorsheet_*.csv")):
        payload = build_backup(ROOT_DIR / "floorsheet", backup_out, days=args.backup_days, include_raw=False)
        log.info("Updated %s (%s)", backup_out.name, payload["counts"])

    write_extension_manifest(backup_days=args.backup_days)
    log.info("NEPSE sync finished cleanly.")


if __name__ == "__main__":
    main()
