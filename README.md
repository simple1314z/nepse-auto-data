# NEPSE Auto Data & Extension Sync

Automated Nepal Stock Exchange (NEPSE) market data archive and daily GitHub Actions downloader, structured to match `socrateai-official/nepse-open-data` and provide every dataset required by `nepse-extension` (without modifying the extension).

## Folders

| Folder | Contents | Format / Usage |
|---|---|---|
| `floorsheet/` | Full daily market trades (`2024-01-01` onward) | `transaction,symbol,buyer,seller,quantity,rate,amount,date` |
| `extension_data/` | Ready-to-import `nepse-floorsheet-backup-v1` JSON (`5d`) | Import via `Restore Backup` in `nepse-extension` |
| `meta/` | Company symbols, sector mappings, and NEPSE brokers | `symbols.csv/.json`, `brokers.csv/.json` |
| `ohlc_unadjusted_stock/` | Daily unadjusted stock OHLCV | `date,close,open,high,low,volume,symbol` |
| `market_snapshot/` | Daily LTP, previous close, turnover, transactions | `snapshot_YYYY-MM-DD.csv`, `latest.json` |
| `ohlc_index/` | Daily NEPSE + 13 sector sub-indices | `index_YYYY-MM-DD.csv` |
| `history/indices/` | Multi-year OHLCV per index (`NEPSE`, `BANKING`, etc.) | Used for 200-day SMA Market Regime |
| `history/stocks/` | Per-symbol daily OHLCV history | Used for technical indicators & SMA breadth |
| `fundamentals/` | EPS, P/E, Book Value, PBV, Dividends, Bonus | `fundamentals_latest.json` & `.csv` |
| `news/` | NEPSE announcements & market news with sentiment | `latest_news.json` |

## Automation (GitHub Actions)

The workflow `.github/workflows/daily_nepse_sync.yml` runs automatically on GitHub's cloud servers:
- **Schedule:** Sunday–Thursday staggered after market close (`3:12 PM`, `3:28 PM`, `4:04 PM`, `5:02 PM`, `7:22 PM NPT`) plus a `7:08 AM NPT` Sun–Fri catch-up run (all off-peak UTC minutes, auto-backfilling any missed trading days).
- **Manual run:** Actions tab → **Auto Download NEPSE Data** → **Run workflow**
- **Holidays:** Skips automatically without empty commits when market is closed.

## Local Sync Helpers (Windows)

- **Get latest cloud data from GitHub -> PC:** Double-click `Get_Data_From_GitHub.bat` (or run `powershell -File scripts/sync_from_github.ps1`). Pulls any new daily datasets committed by GitHub Actions, including `extension_data/nepse_extension_backup_latest_5d.json` for `Restore Backup` in `nepse-extension`.
- **Download locally & send PC -> GitHub:** Double-click `Download_And_Send_To_GitHub.bat` (or run `powershell -File scripts/download_and_send_to_github.ps1`). Downloads latest NEPSE data locally, skips unchanged/holiday runs, and pushes updates to `origin/main`.

## Local CLI Usage

```bash
# Run full daily download + extension backup generation
python scripts/download_nepse_data.py

# Backfill >=200-day stock OHLCV history via ShareSansar UDF
python scripts/download_nepse_data.py --backfill-stock-history

# Build a custom Restore Backup JSON for specific stocks with raw contracts included
python scripts/build_extension_backup.py --days 30 --symbols NABIL,HDL --include-raw --out extension_data/custom_backup.json
```
