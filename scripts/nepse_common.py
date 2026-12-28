"""Shared NEPSE metadata, HTTP helpers, and parsing utilities."""

from __future__ import annotations

import html as html_lib
import json
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from typing import Any

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

NPT_TZ = timezone(timedelta(hours=5, minutes=45))

# Mirrors MARKET_REGIME_INDICES in nepse-extension/nepse-analyzer-engine.js
MARKET_REGIME_INDICES = [
    {"id": "NEPSE", "label": "NEPSE", "ssSymbol": "NEPSE Index", "npName": "Nepse", "stockSector": ""},
    {"id": "BANKING", "label": "Banking", "ssSymbol": "Banking SubIndex", "npName": "Banking", "stockSector": "Banking"},
    {"id": "DEVBANK", "label": "Development Bank", "ssSymbol": "Development Bank Index", "npName": "Development Bank", "stockSector": "Dev Banks"},
    {"id": "FINANCE", "label": "Finance", "ssSymbol": "Finance Index", "npName": "Finance", "stockSector": "Finance"},
    {"id": "HOTELS", "label": "Hotels And Tourism", "ssSymbol": "Hotels And Tourism", "npName": "Hotels And Tourism", "stockSector": "Hotels & Tourism"},
    {"id": "HYDROPOWER", "label": "HydroPower", "ssSymbol": "HydroPower Index", "npName": "HydroPower", "stockSector": "Hydropower"},
    {"id": "INVESTMENT", "label": "Investment", "ssSymbol": "Investment", "npName": "Investment", "stockSector": "Investment"},
    {"id": "LIFEINSU", "label": "Life Insurance", "ssSymbol": "Life Insurance", "npName": "Life Insurance", "stockSector": "Life Insurance"},
    {"id": "MANUFACTURE", "label": "Manu.& Pro.", "ssSymbol": "Manufacturing And Processing", "npName": "Manu.& Pro.", "stockSector": "Manufacturing"},
    {"id": "MICROFINANCE", "label": "Microfinance", "ssSymbol": "Microfinance Index", "npName": "Microfinance", "stockSector": "Microfinance"},
    {"id": "NONLIFE", "label": "Non Life Insurance", "ssSymbol": "Non Life Insurance", "npName": "Non Life Insurance", "stockSector": "Non-Life Insurance"},
    {"id": "OTHERS", "label": "Others", "ssSymbol": "Others Index", "npName": "Others", "stockSector": "Others"},
    {"id": "TRADING", "label": "Trading", "ssSymbol": "Trading Index", "npName": "Trading", "stockSector": "Tradings"},
    {"id": "MUTUALFUND", "label": "Mutual Fund", "ssSymbol": "Mutual Fund", "npName": "Mutual Fund", "stockSector": "Mutual Fund"},
]

SECTOR_MAP = [
    (re.compile(r"development\s*bank|dev\s*bank", re.I), "Dev Banks", "Development Bank Index"),
    (re.compile(r"commercial\s*bank|\bbanking\b", re.I), "Banking", "Banking SubIndex"),
    (re.compile(r"microfinance|laghubitta", re.I), "Microfinance", "Microfinance Index"),
    (re.compile(r"\bfinance\b", re.I), "Finance", "Finance Index"),
    (re.compile(r"hotel", re.I), "Hotels & Tourism", "Hotels And Tourism"),
    (re.compile(r"hydro", re.I), "Hydropower", "HydroPower Index"),
    (re.compile(r"investment", re.I), "Investment", "Investment"),
    (re.compile(r"non[\s-]*life", re.I), "Non-Life Insurance", "Non Life Insurance"),
    (re.compile(r"life\s*insurance", re.I), "Life Insurance", "Life Insurance"),
    (re.compile(r"manufacturing|manufactur", re.I), "Manufacturing", "Manufacturing And Processing"),
    (re.compile(r"mutual", re.I), "Mutual Fund", "Mutual Fund"),
    (re.compile(r"trading", re.I), "Tradings", "Trading Index"),
    (re.compile(r"^others?$", re.I), "Others", "Others Index"),
]

CHUKUL_SECTOR_TO_INDEX = {
    1: ("Banking", "Banking SubIndex"),
    2: ("Dev Banks", "Development Bank Index"),
    3: ("Finance", "Finance Index"),
    4: ("Hotels & Tourism", "Hotels And Tourism"),
    5: ("Hydropower", "HydroPower Index"),
    6: ("Investment", "Investment"),
    7: ("Life Insurance", "Life Insurance"),
    8: ("Manufacturing", "Manufacturing And Processing"),
    9: ("Microfinance", "Microfinance Index"),
    10: ("Non-Life Insurance", "Non Life Insurance"),
    11: ("Others", "Others Index"),
    12: ("Tradings", "Trading Index"),
    13: ("Mutual Fund", "Mutual Fund"),
}

# Mirrors NEPSE_BROKERS in nepse-extension/floorsheet-db.js
NEPSE_BROKERS = {
    1: "Kumari Securities Private Limited",
    3: "Arun Securities (PVT) Ltd.",
    4: "Opal Securities Investment (PVT) Ltd.",
    5: "Market Securities & Exchange (PVT) Ltd.",
    6: "Agrawal Securities (PVT) Ltd.",
    7: "J.F. Securities (PVT) Ltd.",
    8: "Ashutosh Brokerage & Securities (PVT) Ltd.",
    10: "Pragyan Securities (PVT) Ltd.",
    11: "Malla & Malla Stock Broking Company Pvt. Limited",
    13: "Thrive Brokerage House Pvt. Ltd",
    14: "Nepal Stock House (PVT) Ltd.",
    16: "Primo Securities (PVT) Ltd.",
    17: "ABC Securities Private Limited",
    18: "Sagarmatha Securities Private Limited",
    19: "Nepal Investment And Securities Trading Private Limited",
    20: "Sipla Securities Private Limited",
    21: "Midas Stock Broking Company Private Limited",
    22: "Siprabi Securities Pvt. Ltd.",
    25: "Sweta Securities Private Limited",
    26: "Asian Securities Private Ltd.",
    28: "Shree Krishna Securities Ltd.",
    29: "Trisul Securities & Invt. Ltd.",
    32: "Premier Securities Company Ltd.",
    33: "Dakshinkali Investment & Securities Pvt. Ltd.",
    34: "Vision Securities Pvt. Ltd",
    35: "Kohinoor Investment & Securities Pvt. Ltd.",
    36: "Secured Securities Ltd.",
    37: "Swarna Laxmi Securities Pvt. Ltd.",
    38: "Dipshikha Dhitopatra Karobar Co. Pvt Ltd.",
    39: "Sumeru Securities Pvt. Ltd.",
    40: "Creative Securities Pvt Ltd",
    41: "Linch Stock Market Ltd.",
    42: "Sani Securities Company Ltd.",
    43: "South Asian Bulls Pvt. Ltd.",
    44: "Dynamic Money Managers Securities Pvt. Ltd.",
    45: "Imperial Securities Company Pvt. Ltd.",
    46: "Kalika Securities Pvt. Ltd.",
    47: "Neev Securities Pvt. Ltd.",
    48: "Trishakti Securities Public Limited",
    49: "Online Securities Pvt. Ltd.",
    50: "Cristal Kanchanjanga Securities Pvt. Ltd.",
    51: "Oxford Securities Pvt. Ltd.",
    52: "Sundhara Securities Limited",
    53: "Investment Management Nepal Pvt. Ltd.",
    54: "Sewa Securities Pvt. Ltd.",
    55: "Bhrikuti Stock Broking Co. Pvt. Ltd.",
    56: "Sri Hari Securities Pvt. Ltd.",
    57: "Aryatara Investment & Securities",
    58: "Naasa Securities Co. Ltd.",
    59: "Deevyaa Securities & Stock House Pvt. Ltd",
    60: "Nagarik Stock Dealer",
    61: "Bhole Ganesh Securities LTD",
    62: "Capital Max Securities Ltd",
    63: "Himalayan Brokerage Company Limited",
    64: "SUN Securities PVT LTD",
    65: "Sharepro Securities Private Limited",
    66: "Miyo Securities Pvt Ltd",
    67: "Property Wizard Limited",
    68: "Elite Stock House Limited",
    69: "Index Securities Limited",
    70: "Infinity Securities Limited",
    71: "Shubhakamana Securities Pvt. LTD",
    72: "Hatemalo Financial Services Private Limited",
    73: "Money World Share Exchange PVT Ltd",
    74: "Kalash Stock Market Pvt. Ltd.",
    75: "Mega Stock Markets Limited",
    76: "Machhapuchchhre Securities Limited",
    77: "Nabil Stock Dealer Ltd.",
    78: "Garima Securities Limited",
    79: "Pahi Investment Pvt. Ltd.",
    80: "Indira Securities Pvt. Ltd",
    81: "Aakashbhairab Securities Ltd.",
    82: "N.M.B. Securities Limited",
    83: "Sanima Securities Limited",
    84: "Milky Way Share Broker Company LTD",
    85: "Capital Hub P. Ltd",
    86: "Stoxkarts Securities Limited",
    87: "S.P.S.A. Securities Limited",
    88: "Blue Chip Securities Ltd",
    89: "JBNL Securities Ltd",
    90: "Sajilo Broker Limited",
    91: "C.B.I.L. Securities Limited",
    92: "Roadshow Securities Limited",
    93: "Beni Securities Pvt. Ltd.",
    94: "K.B.L. Securities Limited",
    95: "Magnet Securities and Investment Company Private Limited",
    96: "Himalayan Securities Limited",
    97: "R.B.B. Securities Company Ltd",
    98: "TradeMow Securities Private Limited",
    99: "Prabhu Stock Market Limited",
    100: "Sunrise Securities Limited",
    101: "Apple Securities Private Limited",
}


def npt_now() -> datetime:
    """Return current datetime in Nepal Time (UTC+05:45)."""
    return datetime.now(NPT_TZ)


def http_get_bytes(
    url: str,
    headers: dict[str, str] | None = None,
    timeout: int = 20,
    retries: int = 3,
    backoff: float = 1.5,
) -> bytes:
    """Fetch URL bytes with retry and exponential backoff."""
    req_headers = {"User-Agent": USER_AGENT}
    if headers:
        req_headers.update(headers)
    last_err: Exception | None = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers=req_headers)
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.read()
        except urllib.error.HTTPError as err:
            last_err = err
            if err.code in (400, 404):
                raise
        except Exception as err:
            last_err = err
        if attempt < retries - 1:
            time.sleep(backoff * (2**attempt))
    assert last_err is not None
    raise last_err


def http_get_text(
    url: str,
    headers: dict[str, str] | None = None,
    timeout: int = 20,
    retries: int = 3,
) -> str:
    """Fetch UTF-8 decoded response body."""
    return http_get_bytes(url, headers=headers, timeout=timeout, retries=retries).decode(
        "utf-8", errors="ignore"
    )


def http_get_json(
    url: str,
    headers: dict[str, str] | None = None,
    timeout: int = 20,
    retries: int = 3,
) -> Any:
    """Fetch and parse JSON response."""
    return json.loads(http_get_text(url, headers=headers, timeout=timeout, retries=retries))


def resolve_sector_meta(raw_name: str) -> tuple[str, str]:
    """Map raw sector label to (sectorName, sectorIndexSymbol)."""
    clean = re.sub(r"\s+", " ", raw_name or "").strip()
    if not clean or clean == "N/A":
        return ("N/A", "")
    for pat, sec_name, idx_sym in SECTOR_MAP:
        if pat.search(clean):
            return (sec_name, idx_sym)
    return (clean, "")


def sanitize_symbol(sym: str) -> str:
    """Normalize NEPSE stock symbol while preserving debenture slashes (e.g. GBILD84/85)."""
    return re.sub(r"[^A-Z0-9._/-]", "", (sym or "").strip().upper())


def normalize_broker_id(val: Any) -> str:
    """Normalize broker number string; returns '' if invalid or hidden."""
    raw = str(val if val is not None else "").strip()
    if not raw or raw in ("-", "--") or raw.upper() in ("NA", "N/A"):
        return ""
    if not re.fullmatch(r"\d{1,6}", raw):
        return ""
    digits = raw.lstrip("0") or "0"
    return "" if digits == "0" else digits


def parse_number(val: Any, default: float = 0.0) -> float:
    """Parse numeric string with commas cleanly."""
    if isinstance(val, (int, float)):
        return float(val)
    cleaned = str(val if val is not None else "").replace(",", "").replace("%", "").strip()
    if not cleaned or cleaned in ("-", "N/A"):
        return default
    try:
        return float(cleaned)
    except ValueError:
        return default


def parse_nullable_number(val: Any) -> float | None:
    """Parse float or return None if absent/invalid."""
    if val is None:
        return None
    cleaned = str(val).replace(",", "").replace("%", "").strip()
    if not cleaned or cleaned in ("-", "N/A"):
        return None
    try:
        return float(cleaned)
    except ValueError:
        return None


def decode_html(text: str) -> str:
    """Decode HTML entities and collapse whitespace."""
    return re.sub(r"\s+", " ", html_lib.unescape(text or "")).strip()


def strip_tags(raw_html: str) -> str:
    """Convert HTML into pipe-delimited plain text matching extension parser."""
    cleaned = re.sub(r"<script[\s\S]*?</script>", " ", raw_html or "", flags=re.I)
    cleaned = re.sub(r"<style[\s\S]*?</style>", " ", cleaned, flags=re.I)
    cleaned = re.sub(r"<[^>]+>", "|", cleaned)
    return decode_html(cleaned)
