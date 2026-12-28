"""Build nepse-floorsheet-backup-v1 JSON files from floorsheet CSVs.

The output matches NepseFloorsheetDB.restoreBackupPayload in nepse-extension
so the user can import multi-day stock + broker intelligence directly via
the extension's Restore Backup button without modifying the extension.
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from nepse_common import NEPSE_BROKERS, NPT_TZ, normalize_broker_id, parse_number, sanitize_symbol


def deterministic_day_ms(date_str: str) -> int:
    """Return a deterministic epoch-ms timestamp (15:15 NPT) for a trading date."""
    try:
        dt = datetime.strptime(date_str[:10], "%Y-%m-%d").replace(hour=15, minute=15, tzinfo=NPT_TZ)
        return int(dt.timestamp() * 1000)
    except ValueError:
        return int(datetime.now(timezone.utc).timestamp() * 1000)


def aggregate_floorsheet_csv(csv_path: Path, filter_symbols: set[str] | None = None, include_raw: bool = False) -> dict[str, Any]:
    """Read one floorsheet_YYYY-MM-DD.csv and compute stock + broker daily stores."""
    stock_trades: dict[str, list[dict[str, Any]]] = defaultdict(list)
    broker_trades: dict[str, list[dict[str, Any]]] = defaultdict(list)
    raw_trades: list[dict[str, Any]] = []

    fallback_date = csv_path.stem.replace("floorsheet_", "")
    with csv_path.open("r", encoding="utf-8", errors="ignore", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            tx = str(row.get("transaction") or row.get("contractNo") or "").strip()
            sym = sanitize_symbol(row.get("symbol", ""))
            buyer = normalize_broker_id(row.get("buyer"))
            seller = normalize_broker_id(row.get("seller"))
            qty = parse_number(row.get("quantity") or row.get("qty"))
            rate = parse_number(row.get("rate"))
            amt = parse_number(row.get("amount")) or round(qty * rate, 2)
            date_str = str(row.get("date") or fallback_date).strip()[:10]
            if not tx or not sym or not buyer or not seller or qty <= 0 or not date_str:
                continue

            rec = {
                "id": f"{date_str}|{tx}",
                "contractNo": tx,
                "date": date_str,
                "symbol": sym,
                "buyer": buyer,
                "seller": seller,
                "qty": int(qty) if qty.is_integer() else qty,
                "rate": rate,
                "amount": round(amt, 2),
            }
            if not filter_symbols or sym in filter_symbols:
                stock_trades[sym].append(rec)
                if include_raw:
                    raw_trades.append(rec)
            broker_trades[buyer].append(rec)
            if seller != buyer:
                broker_trades[seller].append(rec)

    now_ms = deterministic_day_ms(fallback_date)
    daily_meta: list[dict[str, Any]] = []
    daily_summaries: list[dict[str, Any]] = []

    for sym, trades in sorted(stock_trades.items()):
        trades_sorted = sorted(trades, key=lambda t: t["contractNo"])
        date_str = trades_sorted[0]["date"]
        brokers: dict[str, dict[str, Any]] = {}
        total_qty = 0.0
        total_amt = 0.0
        self_qty = 0.0
        high_rate = 0.0
        low_rate = float("inf")
        first_rate = 0.0
        last_rate = 0.0

        for t in trades_sorted:
            qty = float(t["qty"])
            rate = float(t["rate"])
            amt = float(t["amount"])
            total_qty += qty
            total_amt += amt
            if rate > high_rate:
                high_rate = rate
            if 0 < rate < low_rate:
                low_rate = rate
            if first_rate == 0 and rate > 0:
                first_rate = rate
            if rate > 0:
                last_rate = rate

            b = brokers.setdefault(
                t["buyer"],
                {
                    "id": f"{date_str}|{sym}|{t['buyer']}",
                    "date": date_str,
                    "symbol": sym,
                    "brokerId": t["buyer"],
                    "buyQty": 0.0,
                    "buyAmt": 0.0,
                    "sellQty": 0.0,
                    "sellAmt": 0.0,
                    "netQty": 0.0,
                    "netAmt": 0.0,
                    "selfQty": 0.0,
                    "buyTrades": 0,
                    "sellTrades": 0,
                },
            )
            b["buyQty"] += qty
            b["buyAmt"] += amt
            b["buyTrades"] += 1

            s = brokers.setdefault(
                t["seller"],
                {
                    "id": f"{date_str}|{sym}|{t['seller']}",
                    "date": date_str,
                    "symbol": sym,
                    "brokerId": t["seller"],
                    "buyQty": 0.0,
                    "buyAmt": 0.0,
                    "sellQty": 0.0,
                    "sellAmt": 0.0,
                    "netQty": 0.0,
                    "netAmt": 0.0,
                    "selfQty": 0.0,
                    "buyTrades": 0,
                    "sellTrades": 0,
                },
            )
            s["sellQty"] += qty
            s["sellAmt"] += amt
            s["sellTrades"] += 1

            if t["buyer"] == t["seller"]:
                b["selfQty"] += qty
                self_qty += qty

        top_buy_broker = ""
        top_buy_net = 0.0
        top_sell_broker = ""
        top_sell_net = 0.0
        for b in brokers.values():
            b["buyAmt"] = round(b["buyAmt"], 2)
            b["sellAmt"] = round(b["sellAmt"], 2)
            b["netQty"] = b["buyQty"] - b["sellQty"]
            b["netAmt"] = round(b["buyAmt"] - b["sellAmt"], 2)
            if b["netQty"] > top_buy_net:
                top_buy_net = b["netQty"]
                top_buy_broker = b["brokerId"]
            if b["netQty"] < top_sell_net:
                top_sell_net = b["netQty"]
                top_sell_broker = b["brokerId"]
            daily_summaries.append(b)

        daily_meta.append(
            {
                "id": f"{date_str}|{sym}",
                "date": date_str,
                "symbol": sym,
                "totalQty": total_qty,
                "totalAmt": round(total_amt, 2),
                "tradeCount": len(trades_sorted),
                "vwap": round(total_amt / total_qty, 2) if total_qty > 0 else 0,
                "firstRate": first_rate,
                "lastRate": last_rate,
                "highRate": high_rate,
                "lowRate": 0 if low_rate == float("inf") else low_rate,
                "selfQty": self_qty,
                "selfPct": round((self_qty / total_qty) * 100, 2) if total_qty > 0 else 0,
                "topBuyBroker": top_buy_broker,
                "topBuyNetQty": top_buy_net,
                "topSellBroker": top_sell_broker,
                "topSellNetQty": top_sell_net,
                "asOfText": date_str,
                "updatedAt": now_ms,
                "isPartialDay": False,
            }
        )

    broker_daily_meta: list[dict[str, Any]] = []
    broker_daily_stocks: list[dict[str, Any]] = []
    for bid, trades in sorted(broker_trades.items(), key=lambda kv: int(kv[0])):
        date_str = trades[0]["date"]
        stocks_map: dict[str, dict[str, Any]] = {}
        t_buy_qty = t_buy_amt = t_sell_qty = t_sell_amt = t_self_qty = 0.0
        b_cnt = s_cnt = 0

        for t in trades:
            sym = t["symbol"]
            if filter_symbols and sym not in filter_symbols:
                continue
            qty = float(t["qty"])
            amt = float(t["amount"])
            row = stocks_map.setdefault(
                sym,
                {
                    "id": f"{date_str}|{bid}|{sym}",
                    "date": date_str,
                    "brokerId": bid,
                    "symbol": sym,
                    "buyQty": 0.0,
                    "buyAmt": 0.0,
                    "sellQty": 0.0,
                    "sellAmt": 0.0,
                    "netQty": 0.0,
                    "netAmt": 0.0,
                    "selfQty": 0.0,
                    "buyTrades": 0,
                    "sellTrades": 0,
                    "avgBuyRate": 0.0,
                    "avgSellRate": 0.0,
                },
            )
            is_buy = t["buyer"] == bid
            is_sell = t["seller"] == bid
            if is_buy:
                row["buyQty"] += qty
                row["buyAmt"] += amt
                row["buyTrades"] += 1
                t_buy_qty += qty
                t_buy_amt += amt
                b_cnt += 1
            if is_sell:
                row["sellQty"] += qty
                row["sellAmt"] += amt
                row["sellTrades"] += 1
                t_sell_qty += qty
                t_sell_amt += amt
                s_cnt += 1
            if is_buy and is_sell:
                row["selfQty"] += qty
                t_self_qty += qty

        if not stocks_map:
            continue

        top_bought_sym = ""
        top_bought_net = 0.0
        top_sold_sym = ""
        top_sold_net = 0.0
        for srow in stocks_map.values():
            srow["buyAmt"] = round(srow["buyAmt"], 2)
            srow["sellAmt"] = round(srow["sellAmt"], 2)
            srow["netQty"] = srow["buyQty"] - srow["sellQty"]
            srow["netAmt"] = round(srow["buyAmt"] - srow["sellAmt"], 2)
            srow["avgBuyRate"] = round(srow["buyAmt"] / srow["buyQty"], 2) if srow["buyQty"] > 0 else 0
            srow["avgSellRate"] = round(srow["sellAmt"] / srow["sellQty"], 2) if srow["sellQty"] > 0 else 0
            if srow["netQty"] > top_bought_net:
                top_bought_net = srow["netQty"]
                top_bought_sym = srow["symbol"]
            if srow["netQty"] < top_sold_net:
                top_sold_net = srow["netQty"]
                top_sold_sym = srow["symbol"]
            broker_daily_stocks.append(srow)

        broker_daily_meta.append(
            {
                "id": f"{date_str}|{bid}",
                "date": date_str,
                "brokerId": bid,
                "brokerName": NEPSE_BROKERS.get(int(bid), f"Broker #{bid}"),
                "totalBuyQty": t_buy_qty,
                "totalBuyAmt": round(t_buy_amt, 2),
                "totalSellQty": t_sell_qty,
                "totalSellAmt": round(t_sell_amt, 2),
                "netQty": t_buy_qty - t_sell_qty,
                "netAmt": round(t_buy_amt - t_sell_amt, 2),
                "totalTurnover": round(t_buy_amt + t_sell_amt, 2),
                "selfQty": t_self_qty,
                "buyTrades": b_cnt,
                "sellTrades": s_cnt,
                "tradeCount": b_cnt + s_cnt,
                "stockCount": len(stocks_map),
                "topBoughtSymbol": top_bought_sym,
                "topBoughtNetQty": top_bought_net,
                "topSoldSymbol": top_sold_sym,
                "topSoldNetQty": top_sold_net,
                "source": "full_market",
                "buyCompleted": True,
                "sellCompleted": True,
                "isPartialDay": False,
                "asOfText": date_str,
                "updatedAt": now_ms,
            }
        )

    return {
        "daily_meta": daily_meta,
        "daily_summaries": daily_summaries,
        "raw_trades": raw_trades,
        "broker_daily_meta": broker_daily_meta,
        "broker_daily_stocks": broker_daily_stocks,
    }


def build_backup(
    floorsheet_dir: Path,
    out_path: Path,
    days: int = 5,
    symbols: list[str] | None = None,
    include_raw: bool = False,
) -> dict[str, Any]:
    """Generate a nepse-floorsheet-backup-v1 JSON file from the latest N trading days."""
    csv_files = sorted(floorsheet_dir.glob("floorsheet_*.csv"))
    if days > 0:
        csv_files = csv_files[-days:]

    filter_set = {sanitize_symbol(s) for s in symbols if sanitize_symbol(s)} if symbols else None

    daily_meta: list[dict[str, Any]] = []
    daily_summaries: list[dict[str, Any]] = []
    raw_trades: list[dict[str, Any]] = []
    broker_daily_meta: list[dict[str, Any]] = []
    broker_daily_stocks: list[dict[str, Any]] = []

    for csv_path in csv_files:
        day_data = aggregate_floorsheet_csv(csv_path, filter_symbols=filter_set, include_raw=include_raw)
        daily_meta.extend(day_data["daily_meta"])
        daily_summaries.extend(day_data["daily_summaries"])
        raw_trades.extend(day_data["raw_trades"])
        broker_daily_meta.extend(day_data["broker_daily_meta"])
        broker_daily_stocks.extend(day_data["broker_daily_stocks"])

    payload = {
        "schema": "nepse-floorsheet-backup-v1",
        "exportedAt": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "filterSymbol": ",".join(sorted(filter_set)) if filter_set else None,
        "counts": {
            "tracked_stocks": 0,
            "daily_meta": len(daily_meta),
            "daily_summaries": len(daily_summaries),
            "raw_trades": len(raw_trades),
            "intraday_orderflow": 0,
            "tracked_brokers": 0,
            "broker_daily_meta": len(broker_daily_meta),
            "broker_daily_stocks": len(broker_daily_stocks),
        },
        "tracked_stocks": [],
        "daily_meta": daily_meta,
        "daily_summaries": daily_summaries,
        "raw_trades": raw_trades,
        "intraday_orderflow": [],
        "tracked_brokers": [],
        "broker_daily_meta": broker_daily_meta,
        "broker_daily_stocks": broker_daily_stocks,
        "settings": [],
    }

    out_path.parent.mkdir(parents=True, exist_ok=True)
    if out_path.exists():
        try:
            existing = json.loads(out_path.read_text(encoding="utf-8"))
            if (
                existing.get("schema") == payload["schema"]
                and existing.get("filterSymbol") == payload["filterSymbol"]
                and existing.get("counts") == payload["counts"]
                and existing.get("daily_meta") == payload["daily_meta"]
                and existing.get("broker_daily_meta") == payload["broker_daily_meta"]
                and existing.get("daily_summaries") == payload["daily_summaries"]
                and existing.get("broker_daily_stocks") == payload["broker_daily_stocks"]
                and existing.get("raw_trades") == payload["raw_trades"]
            ):
                return existing
        except Exception:
            pass

    with out_path.open("w", encoding="utf-8", newline="\n") as f:
        json.dump(payload, f, separators=(",", ":"))
    return payload


def main() -> None:
    root = SCRIPT_DIR.parent
    parser = argparse.ArgumentParser(description="Build nepse-extension Restore Backup JSON from floorsheet CSVs.")
    parser.add_argument("--floorsheet-dir", type=Path, default=root / "floorsheet")
    parser.add_argument("--out", type=Path, default=root / "extension_data" / "nepse_extension_backup_latest_5d.json")
    parser.add_argument("--days", type=int, default=5, help="Number of latest trading days to include (0 = all).")
    parser.add_argument("--symbols", type=str, default="", help="Optional comma-separated symbols filter.")
    parser.add_argument("--include-raw", action="store_true", help="Include raw individual contracts.")
    args = parser.parse_args()

    syms = [s.strip() for s in args.symbols.split(",") if s.strip()] if args.symbols else None
    payload = build_backup(
        floorsheet_dir=args.floorsheet_dir,
        out_path=args.out,
        days=args.days,
        symbols=syms,
        include_raw=args.include_raw,
    )
    print(
        f"Generated {args.out} ({args.out.stat().st_size / (1024 * 1024):.2f} MiB): "
        f"{payload['counts']}"
    )


if __name__ == "__main__":
    main()
