#!/usr/bin/env python3
"""
經濟氣象台｜by YT（v5 輕量全自動部署版）
- 美國 12 項核心指標：透過 FRED API 每日自動抓取與轉換
- 台灣 2 項市場情緒指標：每日全自動計算（Yahoo Finance ^TWII 125日乖離 + 證交所 MI_MARGN 近1個月融資變動率）
- 台灣 6 項總經月/季頻指標：讀取 data/tw_manual_override.json
- 輸出標準化 data/macro_weather.json 供 GitHub Pages 前端秒開同步
"""

from __future__ import annotations

import json
import logging
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

import requests

# ==============================================================================
# 1. 基本路徑與常數
# ==============================================================================
TZ_TAIPEI = timezone(timedelta(hours=8))
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
OUTPUT_PATH = DATA_DIR / "macro_weather.json"
TW_OVERRIDE_PATH = DATA_DIR / "tw_manual_override.json"

FRED_API_KEY = os.environ.get("FRED_API_KEY", "").strip()
FRED_BASE_URL = "https://api.stlouisfed.org/fred/series/observations"
YAHOO_TAIEX_URL = "https://query1.finance.yahoo.com/v8/finance/chart/%5ETWII"
TWSE_MARGIN_URL = "https://www.twse.com.tw/rwd/zh/marginTrading/MI_MARGN"

HTTP_TIMEOUT = 25
HTTP_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "zh-TW,zh;q=0.9,en;q=0.8",
}

# 若單一指標初次抓取失敗的保底基準（會標記 stale: true）
SEED_FALLBACK: dict[str, dict[str, Any]] = {
    "us_gdp": {"value": 2.6, "prev_value": 2.8, "period": "2026-Q3"},
    "us_indpro": {"value": 1.4, "prev_value": 1.1, "period": "2026-10"},
    "tw_ndc_score": {"value": 34.0, "prev_value": 32.0, "period": "2026-10"},
    "tw_gdp": {"value": 3.4, "prev_value": 3.1, "period": "2026-Q3"},
    "us_core_pce": {"value": 2.6, "prev_value": 2.7, "period": "2026-10"},
    "us_core_cpi": {"value": 2.9, "prev_value": 3.0, "period": "2026-11"},
    "us_ppi": {"value": 2.4, "prev_value": 2.2, "period": "2026-11"},
    "tw_cpi": {"value": 1.9, "prev_value": 2.0, "period": "2026-11"},
    "us_fed_rate": {"value": 3.75, "prev_value": 4.00, "period": "2026-12"},
    "us_t10y2y": {"value": 0.42, "prev_value": 0.38, "period": "2026-12"},
    "tw_m1b_m2": {"value": -0.4, "prev_value": -0.6, "period": "2026-10"},
    "tw_cbc_rate": {"value": 2.0, "prev_value": 2.0, "period": "2026-Q3"},
    "us_nfp": {"value": 165.0, "prev_value": 152.0, "period": "2026-11"},
    "us_sahm": {"value": 0.18, "prev_value": 0.20, "period": "2026-11"},
    "tw_export_orders": {"value": 6.8, "prev_value": 5.2, "period": "2026-10"},
    "us_vix": {"value": 15.8, "prev_value": 16.4, "period": "2026-12"},
    "us_hy_oas": {"value": 3.25, "prev_value": 3.30, "period": "2026-12"},
    "us_dxy_broad": {"value": 1.4, "prev_value": 1.2, "period": "2026-12"},
    "tw_taiex_ma125": {"value": 5.8, "prev_value": 5.2, "period": "2026-12-17"},
    "tw_margin_mom": {"value": 3.2, "prev_value": 2.6, "period": "2026-12-17"},
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("macro_weather")

# ==============================================================================
# 2. 20 項核心指標中繼資料（12 美 + 8 台）
# ==============================================================================
INDICATOR_META: list[dict[str, Any]] = [
    # 綜合景氣 (cycle)
    {"id": "us_gdp", "region": "US", "dimension": "cycle", "unit": "%", "source": "FRED:A191RL1Q225SBEA", "auto_daily": True},
    {"id": "us_indpro", "region": "US", "dimension": "cycle", "unit": "%", "source": "FRED:INDPRO", "auto_daily": True},
    {"id": "tw_ndc_score", "region": "TW", "dimension": "cycle", "unit": "分", "source": "TW_MANUAL:NDC", "auto_daily": False},
    {"id": "tw_gdp", "region": "TW", "dimension": "cycle", "unit": "%", "source": "TW_MANUAL:DGBAS", "auto_daily": False},
    # 通膨與物價 (inflation)
    {"id": "us_core_pce", "region": "US", "dimension": "inflation", "unit": "%", "source": "FRED:PCEPILFE", "auto_daily": True},
    {"id": "us_core_cpi", "region": "US", "dimension": "inflation", "unit": "%", "source": "FRED:CPILFESL", "auto_daily": True},
    {"id": "us_ppi", "region": "US", "dimension": "inflation", "unit": "%", "source": "FRED:PPIFIS", "auto_daily": True},
    {"id": "tw_cpi", "region": "TW", "dimension": "inflation", "unit": "%", "source": "TW_MANUAL:DGBAS", "auto_daily": False},
    # 利率與資金 (liquidity)
    {"id": "us_fed_rate", "region": "US", "dimension": "liquidity", "unit": "%", "source": "FRED:DFEDTARU", "auto_daily": True},
    {"id": "us_t10y2y", "region": "US", "dimension": "liquidity", "unit": "%", "source": "FRED:T10Y2Y", "auto_daily": True},
    {"id": "tw_m1b_m2", "region": "TW", "dimension": "liquidity", "unit": "%pt", "source": "TW_MANUAL:CBC", "auto_daily": False},
    {"id": "tw_cbc_rate", "region": "TW", "dimension": "liquidity", "unit": "%", "source": "TW_MANUAL:CBC", "auto_daily": False},
    # 能見度與動能 (labor)
    {"id": "us_nfp", "region": "US", "dimension": "labor", "unit": "K", "source": "FRED:PAYEMS", "auto_daily": True},
    {"id": "us_sahm", "region": "US", "dimension": "labor", "unit": "%pt", "source": "FRED:SAHMREALTIME", "auto_daily": True},
    {"id": "tw_export_orders", "region": "TW", "dimension": "labor", "unit": "%", "source": "TW_MANUAL:MOEA", "auto_daily": False},
    # 市場情緒 (sentiment：美 3 項 + 台 2 項全自動)
    {"id": "us_vix", "region": "US", "dimension": "sentiment", "unit": "點", "source": "FRED:VIXCLS", "auto_daily": True},
    {"id": "us_hy_oas", "region": "US", "dimension": "sentiment", "unit": "%", "source": "FRED:BAMLH0A0HYM2", "auto_daily": True},
    {"id": "us_dxy_broad", "region": "US", "dimension": "sentiment", "unit": "%", "source": "FRED:DTWEXBGS", "auto_daily": True},
    {"id": "tw_taiex_ma125", "region": "TW", "dimension": "sentiment", "unit": "%", "source": "YAHOO:^TWII", "auto_daily": True},
    {"id": "tw_margin_mom", "region": "TW", "dimension": "sentiment", "unit": "%", "source": "TWSE:MI_MARGN", "auto_daily": True},
]

LEVEL_SCORE = {5: 90, 4: 72, 3: 52, 2: 30, 1: 12}
LEVEL_WEATHER = {5: "sunny", 4: "partly_cloudy", 3: "cloudy", 2: "rain", 1: "storm"}
DIM_WEIGHTS = {
    "cycle": 0.25,
    "inflation": 0.20,
    "liquidity": 0.20,
    "labor": 0.20,
    "sentiment": 0.15,
}

# ==============================================================================
# 3. 單一指標五級氣象評分（與前端 index.html 100% 對齊）
# ==============================================================================
def eval_indicator_level(ind_id: str, v: float) -> int:
    if ind_id == "us_gdp":
        if 1.8 <= v <= 3.5: return 5
        if (0.5 <= v < 1.8) or (v > 3.5): return 4
        if 0.0 <= v < 0.5: return 3
        if -1.0 <= v < 0.0: return 2
        return 1

    if ind_id == "us_indpro":
        if v >= 2.0: return 5
        if v >= 0.0: return 4
        if v >= -1.5: return 3
        if v >= -4.0: return 2
        return 1

    if ind_id == "tw_ndc_score":
        if 23 <= v <= 31: return 5
        if (32 <= v <= 37) or (17 <= v <= 22): return 4
        if v >= 38: return 3
        if 13 <= v <= 16: return 2
        return 1

    if ind_id == "tw_gdp":
        if v >= 3.0: return 5
        if v >= 1.5: return 4
        if v >= 0.0: return 3
        if v >= -1.5: return 2
        return 1

    if ind_id == "us_core_pce":
        if 1.7 <= v <= 2.4: return 5
        if (2.4 < v <= 2.9) or (1.2 <= v < 1.7): return 4
        if (2.9 < v < 3.5) or (0.5 <= v < 1.2): return 3
        if (3.5 <= v < 4.5) or (v < 0.5): return 2
        return 1

    if ind_id == "us_core_cpi":
        if 1.8 <= v <= 2.6: return 5
        if (2.6 < v <= 3.2) or (1.2 <= v < 1.8): return 4
        if (3.2 < v < 4.0) or (0.5 <= v < 1.2): return 3
        if (4.0 <= v < 5.0) or (v < 0.5): return 2
        return 1

    if ind_id == "us_ppi":
        if 0.5 <= v <= 2.5: return 5
        if (2.5 < v <= 3.5) or (-0.5 <= v < 0.5): return 4
        if (3.5 < v <= 5.0) or (-2.0 <= v < -0.5): return 3
        if (5.0 < v <= 7.0) or (v < -2.0): return 2
        return 1

    if ind_id == "tw_cpi":
        if 0.8 <= v <= 2.0: return 5
        if (2.0 < v <= 2.5) or (0.2 <= v < 0.8): return 4
        if (2.5 < v <= 3.0) or (-0.5 <= v < 0.2): return 3
        if (3.0 < v <= 4.0) or (v < -0.5): return 2
        return 1

    if ind_id == "us_fed_rate":
        if 2.0 <= v <= 3.25: return 5
        if (3.25 < v <= 4.25) or (1.0 <= v < 2.0): return 4
        if (4.25 < v <= 5.0) or (v < 1.0): return 3
        if 5.0 < v <= 5.75: return 2
        return 1

    if ind_id == "us_t10y2y":
        if 0.50 <= v <= 1.80: return 5
        if (0.15 <= v < 0.50) or (v > 1.80): return 4
        if 0.00 <= v < 0.15: return 3
        if -0.50 <= v < 0.00: return 2
        return 1

    if ind_id == "tw_m1b_m2":
        if v >= 1.5: return 5
        if v >= 0.0: return 4
        if v >= -1.5: return 3
        if v >= -3.5: return 2
        return 1

    if ind_id == "tw_cbc_rate":
        if 1.50 <= v <= 2.00: return 5
        if (2.00 < v <= 2.50) or (1.25 <= v < 1.50): return 4
        if (2.50 < v <= 3.00) or (v < 1.25): return 3
        if 3.00 < v <= 3.50: return 2
        return 1

    if ind_id == "us_nfp":
        if 120 <= v <= 250: return 5
        if (75 <= v < 120) or (v > 250): return 4
        if 25 <= v < 75: return 3
        if -50 <= v < 25: return 2
        return 1

    if ind_id == "us_sahm":
        if v < 0.20: return 5
        if v < 0.35: return 4
        if v < 0.50: return 3
        if v < 0.75: return 2
        return 1

    if ind_id == "tw_export_orders":
        if v >= 8.0: return 5
        if v >= 1.0: return 4
        if v >= -5.0: return 3
        if v >= -15.0: return 2
        return 1

    if ind_id == "us_vix":
        if 12.0 <= v <= 18.0: return 5
        if (18.0 < v <= 22.0) or (v < 12.0): return 4
        if 22.0 < v <= 28.0: return 3
        if 28.0 < v <= 35.0: return 2
        return 1

    if ind_id == "us_hy_oas":
        if v < 3.5: return 5
        if v < 4.5: return 4
        if v < 5.5: return 3
        if v < 7.0: return 2
        return 1

    if ind_id == "us_dxy_broad":
        if -2.0 <= v <= 2.0: return 5
        if (2.0 < v <= 4.0) or (-4.0 <= v < -2.0): return 4
        if (4.0 < v <= 6.5) or (v < -4.0): return 3
        if 6.5 < v <= 9.0: return 2
        return 1

    if ind_id == "tw_taiex_ma125":
        if 1.0 <= v <= 7.0: return 5
        if (-2.0 <= v < 1.0) or (7.0 < v <= 12.0): return 4
        if (-6.0 <= v < -2.0) or (v > 12.0): return 3
        if -12.0 <= v < -6.0: return 2
        return 1

    if ind_id == "tw_margin_mom":
        if -1.0 <= v <= 4.5: return 5
        if (-4.0 <= v < -1.0) or (4.5 < v <= 8.0): return 4
        if (-8.0 <= v < -4.0) or (8.0 < v <= 12.0): return 3
        if (-12.0 <= v < -8.0) or (v > 12.0): return 2
        return 1

    return 3


# ==============================================================================
# 4. FRED API 抓取模組（12 項美國指標）
# ==============================================================================
def fetch_fred_observations(series_id: str, limit: int = 30) -> list[tuple[str, float]]:
    params = {
        "series_id": series_id,
        "api_key": FRED_API_KEY,
        "file_type": "json",
        "sort_order": "desc",
        "limit": limit,
    }
    resp = requests.get(FRED_BASE_URL, params=params, headers=HTTP_HEADERS, timeout=HTTP_TIMEOUT)
    resp.raise_for_status()
    payload = resp.json()

    valid: list[tuple[str, float]] = []
    for obs in payload.get("observations", []):
        raw_val = obs.get("value")
        if raw_val in (None, "", "."):
            continue
        valid.append((obs["date"], float(raw_val)))

    if len(valid) < 2:
        raise ValueError(f"FRED {series_id} 有效筆數不足: {len(valid)}")
    return valid


def format_period(date_str: str, freq: str = "M") -> str:
    dt = datetime.strptime(date_str, "%Y-%m-%d")
    if freq == "Q":
        return f"{dt.year}-Q{(dt.month - 1) // 3 + 1}"
    if freq == "D":
        return date_str
    return dt.strftime("%Y-%m")


def fetch_fred_direct(series_id: str, freq: str = "D", digits: int = 2) -> dict[str, Any]:
    obs = fetch_fred_observations(series_id, limit=25)
    return {
        "value": round(obs[0][1], digits),
        "prev_value": round(obs[1][1], digits),
        "period": format_period(obs[0][0], freq),
    }


def fetch_fred_yoy(series_id: str, digits: int = 2) -> dict[str, Any]:
    obs = fetch_fred_observations(series_id, limit=24)
    if len(obs) < 14:
        raise ValueError(f"FRED {series_id} 不足 14 期無法計算 YoY")
    cur_yoy = (obs[0][1] / obs[12][1] - 1.0) * 100.0
    prev_yoy = (obs[1][1] / obs[13][1] - 1.0) * 100.0
    return {
        "value": round(cur_yoy, digits),
        "prev_value": round(prev_yoy, digits),
        "period": format_period(obs[0][0], "M"),
    }


def fetch_fred_mom_diff(series_id: str, digits: int = 0) -> dict[str, Any]:
    obs = fetch_fred_observations(series_id, limit=10)
    cur_diff = obs[0][1] - obs[1][1]
    prev_diff = obs[1][1] - obs[2][1]
    return {
        "value": round(cur_diff, digits),
        "prev_value": round(prev_diff, digits),
        "period": format_period(obs[0][0], "M"),
    }


def fetch_fred_t10y2y() -> tuple[dict[str, Any], bool]:
    obs = fetch_fred_observations("T10Y2Y", limit=260)
    latest_dt = datetime.strptime(obs[0][0], "%Y-%m-%d")
    cutoff = latest_dt - timedelta(days=180)
    inverted_recently = any(
        datetime.strptime(d, "%Y-%m-%d") >= cutoff and val < 0.0
        for d, val in obs
    )
    return {
        "value": round(obs[0][1], 2),
        "prev_value": round(obs[1][1], 2),
        "period": format_period(obs[0][0], "D"),
    }, inverted_recently


def fetch_fred_dxy_ma250_dev() -> dict[str, Any]:
    obs = fetch_fred_observations("DTWEXBGS", limit=420)
    if len(obs) < 252:
        raise ValueError(f"DTWEXBGS 有效交易日不足 252 筆: {len(obs)}")
    vals = [v for _, v in obs]
    ma250_cur = sum(vals[:250]) / 250.0
    ma250_prev = sum(vals[1:251]) / 250.0
    return {
        "value": round((vals[0] / ma250_cur - 1.0) * 100.0, 2),
        "prev_value": round((vals[1] / ma250_prev - 1.0) * 100.0, 2),
        "period": format_period(obs[0][0], "D"),
    }


# ==============================================================================
# 5. 台灣全自動市場情緒指標抓取模組（台股 125 日均線乖離 + 證交所近 1 月融資變動率）
# ==============================================================================
def fetch_tw_taiex_ma125() -> dict[str, Any]:
    """透過 Yahoo Finance Chart API 抓取加權指數 (^TWII) 1 年日線，計算 125 日均線乖離率"""
    params = {"range": "1y", "interval": "1d"}
    resp = requests.get(YAHOO_TAIEX_URL, params=params, headers=HTTP_HEADERS, timeout=HTTP_TIMEOUT)
    resp.raise_for_status()
    payload = resp.json()

    result = payload.get("chart", {}).get("result")
    if not result:
        raise ValueError("Yahoo Finance ^TWII 回傳無有效 result")

    timestamps = result[0].get("timestamp", [])
    closes = result[0].get("indicators", {}).get("quote", [{}])[0].get("close", [])
    valid: list[tuple[int, float]] = [
        (ts, float(c)) for ts, c in zip(timestamps, closes) if c is not None
    ]
    if len(valid) < 126:
        raise ValueError(f"^TWII 有效交易日不足 126 筆: {len(valid)}")

    vals = [c for _, c in valid]
    ma125_cur = sum(vals[-125:]) / 125.0
    ma125_prev = sum(vals[-126:-1]) / 125.0

    dev_cur = (vals[-1] / ma125_cur - 1.0) * 100.0
    dev_prev = (vals[-2] / ma125_prev - 1.0) * 100.0
    latest_date = datetime.fromtimestamp(valid[-1][0], TZ_TAIPEI).strftime("%Y-%m-%d")

    return {
        "value": round(dev_cur, 2),
        "prev_value": round(dev_prev, 2),
        "period": latest_date,
    }


def _query_twse_margin_balance_on_or_before(start_dt: datetime, max_lookback: int = 12) -> tuple[str, float, float]:
    """
    查詢證交所大盤信用交易統計 (MI_MARGN, selectType=MS)，
    回傳 (西元日期 YYYY-MM-DD, 當日融資金額仟元, 前日融資金額仟元)。
    """
    for offset in range(max_lookback):
        dt = start_dt - timedelta(days=offset)
        # 略過週末減少無效請求
        if dt.weekday() >= 5:
            continue
        date_param = dt.strftime("%Y%m%d")
        params = {"response": "json", "date": date_param, "selectType": "MS"}
        resp = requests.get(TWSE_MARGIN_URL, params=params, headers=HTTP_HEADERS, timeout=HTTP_TIMEOUT)
        resp.raise_for_status()
        data = resp.json()

        if data.get("stat") != "OK":
            time.sleep(0.35)
            continue

        tables = data.get("tables", [])
        rows: list[list[Any]] = []
        if tables and isinstance(tables, list):
            for tbl in tables:
                if "融資金額" in json.dumps(tbl, ensure_ascii=False):
                    rows = tbl.get("data", [])
                    break
        elif "data" in data:
            rows = data.get("data", [])

        for row in rows:
            if row and "融資金額" in str(row[0]):
                # 欄位順序：[項目, 買進, 賣出, 現金償還, 前日餘額, 今日餘額]
                prev_bal = float(str(row[4]).replace(",", "").strip())
                today_bal = float(str(row[5]).replace(",", "").strip())
                if today_bal > 0 and prev_bal > 0:
                    return dt.strftime("%Y-%m-%d"), today_bal, prev_bal

        time.sleep(0.35)

    raise ValueError(f"證交所 MI_MARGN 於 {start_dt.strftime('%Y-%m-%d')} 往前 {max_lookback} 日查無融資金額資料")


def fetch_tw_margin_mom() -> dict[str, Any]:
    """透過證交所官方 API 計算大盤近 1 個月（約 30 日前交易日）融資餘額變動率 (%)"""
    now_tw = datetime.now(TZ_TAIPEI)
    latest_date, cur_bal, cur_prev_bal = _query_twse_margin_balance_on_or_before(now_tw, max_lookback=12)
    time.sleep(0.6)

    latest_dt = datetime.strptime(latest_date, "%Y-%m-%d").replace(tzinfo=TZ_TAIPEI)
    one_month_ago_target = latest_dt - timedelta(days=30)
    _, base_bal, base_prev_bal = _query_twse_margin_balance_on_or_before(one_month_ago_target, max_lookback=14)

    cur_mom = (cur_bal / base_bal - 1.0) * 100.0
    prev_mom = (cur_prev_bal / base_prev_bal - 1.0) * 100.0

    return {
        "value": round(cur_mom, 2),
        "prev_value": round(prev_mom, 2),
        "period": latest_date,
    }


# ==============================================================================
# 6. 綜合天象、維度加權與 4 條特報熔斷
# ==============================================================================
def load_json_if_exists(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        logger.warning("讀取 %s 失敗: %s", path.name, exc)
        return {}


def score_to_weather(score: float) -> tuple[str, str]:
    if score >= 80: return "sunny", "晴空萬里"
    if score >= 65: return "partly_cloudy", "多雲時晴"
    if score >= 50: return "cloudy", "陰天悶熱"
    if score >= 35: return "rain", "陣雨警報"
    return "storm", "颱風雷雨"


def evaluate_alerts(
    ind_map: dict[str, dict[str, Any]],
    t10y2y_inverted_180d: bool,
) -> tuple[list[dict[str, str]], float | None]:
    alerts: list[dict[str, str]] = []
    score_cap: float | None = None

    sahm = ind_map["us_sahm"]["value"]
    hy_oas = ind_map["us_hy_oas"]["value"]
    core_pce = ind_map["us_core_pce"]["value"]
    core_cpi = ind_map["us_core_cpi"]["value"]
    vix = ind_map["us_vix"]["value"]
    dxy = ind_map["us_dxy_broad"]["value"]
    t10y2y = ind_map["us_t10y2y"]["value"]

    if sahm >= 0.50 or hy_oas >= 6.0:
        score_cap = 34.0 if score_cap is None else min(score_cap, 34.0)
        alerts.append({
            "code": "RECESSION_STORM",
            "severity": "danger",
            "title": "🌀 衰退颱風警報（強制熔斷）",
            "detail": f"薩姆規則 {sahm:.2f} 或高收債利差 {hy_oas:.2f}% 達危機門檻，綜合天象強制鎖定警戒區。",
        })

    if core_pce >= 3.5 and core_cpi >= 4.0:
        score_cap = 49.0 if score_cap is None else min(score_cap, 49.0)
        alerts.append({
            "code": "INFLATION_HEAT",
            "severity": "warning",
            "title": "🔥 通膨高溫特報（強制熔斷）",
            "detail": f"美國核心 PCE ({core_pce:.2f}%) 與核心 CPI ({core_cpi:.2f}%) 同步過熱，壓抑降息空間。",
        })

    if vix >= 30.0 or dxy >= 6.5:
        alerts.append({
            "code": "MARKET_GALE",
            "severity": "caution",
            "title": "🌪️ 市場強風特報",
            "detail": f"VIX ({vix:.2f}) 或美元乖離 ({dxy:+.2f}%) 顯示風險偏好急降，留意流動性抽離。",
        })

    if t10y2y < 0.0 or t10y2y_inverted_180d:
        status = "倒掛中" if t10y2y < 0.0 else "180 日內剛解除倒掛"
        alerts.append({
            "code": "YIELD_INVERSION",
            "severity": "info",
            "title": "🌊 氣壓反轉觀察（低氣壓潛伏期）",
            "detail": f"美債 10Y-2Y 利差目前 {t10y2y:+.2f}%（{status}），需提防貨幣政策滯後效應。",
        })

    return alerts, score_cap


def compute_view(
    indicators: list[dict[str, Any]],
    mode: str,
    score_cap: float | None,
) -> dict[str, Any]:
    dimensions: dict[str, int] = {}

    for dim in DIM_WEIGHTS:
        us_scores = [i["score"] for i in indicators if i["dimension"] == dim and i["region"] == "US"]
        tw_scores = [i["score"] for i in indicators if i["dimension"] == dim and i["region"] == "TW"]

        if mode == "combined":
            if us_scores and tw_scores:
                dim_val = 0.65 * (sum(us_scores) / len(us_scores)) + 0.35 * (sum(tw_scores) / len(tw_scores))
            elif us_scores:
                dim_val = sum(us_scores) / len(us_scores)
            else:
                dim_val = sum(tw_scores) / len(tw_scores)
        elif mode == "us":
            dim_val = sum(us_scores) / len(us_scores) if us_scores else 50.0
        else:  # tw（現五大維度皆已有 100% 台灣本土指標）
            dim_val = sum(tw_scores) / len(tw_scores) if tw_scores else (sum(us_scores) / len(us_scores))

        dimensions[dim] = round(dim_val)

    raw_total = sum(dimensions[d] * w for d, w in DIM_WEIGHTS.items())
    capped_total = min(raw_total, score_cap) if score_cap is not None else raw_total
    final_score = round(capped_total)
    weather_code, label = score_to_weather(final_score)

    return {
        "score": final_score,
        "raw_score": round(raw_total),
        "capped": score_cap is not None and raw_total > score_cap,
        "weather_code": weather_code,
        "label": label,
        "dimensions": dimensions,
    }


# ==============================================================================
# 7. 主流程
# ==============================================================================
def main() -> None:
    if not FRED_API_KEY:
        logger.error("找不到環境變數 FRED_API_KEY！請先至 GitHub Settings -> Secrets 新增 FRED_API_KEY。")
        sys.exit(1)

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    prev_doc = load_json_if_exists(OUTPUT_PATH)
    prev_map = {item["id"]: item for item in prev_doc.get("indicators", [])}
    tw_override = load_json_if_exists(TW_OVERRIDE_PATH)

    t10y2y_inverted_180d = bool(
        prev_doc.get("meta", {}).get("t10y2y_inverted_within_180d", False)
    )

    auto_fetchers: dict[str, Callable[[], dict[str, Any]]] = {
        "us_gdp": lambda: fetch_fred_direct("A191RL1Q225SBEA", freq="Q", digits=2),
        "us_indpro": lambda: fetch_fred_yoy("INDPRO", digits=2),
        "us_core_pce": lambda: fetch_fred_yoy("PCEPILFE", digits=2),
        "us_core_cpi": lambda: fetch_fred_yoy("CPILFESL", digits=2),
        "us_ppi": lambda: fetch_fred_yoy("PPIFIS", digits=2),
        "us_fed_rate": lambda: fetch_fred_direct("DFEDTARU", freq="D", digits=2),
        "us_nfp": lambda: fetch_fred_mom_diff("PAYEMS", digits=0),
        "us_sahm": lambda: fetch_fred_direct("SAHMREALTIME", freq="M", digits=2),
        "us_vix": lambda: fetch_fred_direct("VIXCLS", freq="D", digits=2),
        "us_hy_oas": lambda: fetch_fred_direct("BAMLH0A0HYM2", freq="D", digits=2),
        "us_dxy_broad": fetch_fred_dxy_ma250_dev,
        # 台灣 2 項每日全自動市場情緒指標
        "tw_taiex_ma125": fetch_tw_taiex_ma125,
        "tw_margin_mom": fetch_tw_margin_mom,
    }

    indicators_out: list[dict[str, Any]] = []
    stale_count = 0

    for meta in INDICATOR_META:
        ind_id = meta["id"]
        fetched: dict[str, Any] | None = None
        stale = False

        if meta["auto_daily"]:
            try:
                if ind_id == "us_t10y2y":
                    fetched, t10y2y_inverted_180d = fetch_fred_t10y2y()
                else:
                    fetched = auto_fetchers[ind_id]()
                logger.info("AUTO OK  %-16s -> %s (%s)", ind_id, fetched["value"], fetched["period"])
            except Exception as exc:
                logger.warning("AUTO FAIL %-15s: %s", ind_id, exc)

        # 手動覆寫層：台灣 6 項總經月/季頻指標由此讀取；若全自動台灣指標失敗亦可用覆寫補位
        if ind_id in tw_override:
            ov = tw_override[ind_id]
            if fetched is None or (not meta["auto_daily"]) or str(ov.get("period", "")) > str(fetched.get("period", "")):
                fetched = {
                    "value": float(ov["value"]),
                    "prev_value": float(ov.get("prev_value", ov["value"])),
                    "period": str(ov["period"]),
                }
                logger.info("TW FILE  %-16s -> %s (%s)", ind_id, fetched["value"], fetched["period"])

        # 防開天窗容錯層
        if fetched is None:
            stale = True
            stale_count += 1
            if ind_id in prev_map:
                old = prev_map[ind_id]
                fetched = {
                    "value": float(old["value"]),
                    "prev_value": float(old["prev_value"]),
                    "period": str(old["period"]),
                }
            else:
                fetched = SEED_FALLBACK[ind_id]

        level = eval_indicator_level(ind_id, fetched["value"])
        indicators_out.append({
            "id": ind_id,
            "region": meta["region"],
            "dimension": meta["dimension"],
            "value": fetched["value"],
            "prev_value": fetched["prev_value"],
            "unit": meta["unit"],
            "period": fetched["period"],
            "score": LEVEL_SCORE[level],
            "level": level,
            "weather": LEVEL_WEATHER[level],
            "source": meta["source"],
            "stale": stale,
        })

    ind_map = {item["id"]: item for item in indicators_out}
    alerts, score_cap = evaluate_alerts(ind_map, t10y2y_inverted_180d)

    output_payload = {
        "schema_version": "1.1",
        "updated_at": datetime.now(TZ_TAIPEI).isoformat(timespec="seconds"),
        "meta": {
            "t10y2y_inverted_within_180d": t10y2y_inverted_180d,
            "stale_count": stale_count,
            "total_indicators": len(indicators_out),
        },
        "views": {
            "combined": compute_view(indicators_out, "combined", score_cap),
            "us": compute_view(indicators_out, "us", score_cap),
            "tw": compute_view(indicators_out, "tw", score_cap),
        },
        "alerts": alerts,
        "indicators": indicators_out,
    }

    OUTPUT_PATH.write_text(
        json.dumps(output_payload, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    logger.info(
        "完成輸出 %s｜台美綜合: %s 分 (%s)｜台灣: %s 分｜stale 筆數: %d",
        OUTPUT_PATH,
        output_payload["views"]["combined"]["score"],
        output_payload["views"]["combined"]["label"],
        output_payload["views"]["tw"]["score"],
        stale_count,
    )


if __name__ == "__main__":
    main()
