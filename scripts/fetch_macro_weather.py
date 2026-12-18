#!/usr/bin/env python3
"""
隨身財經氣象台｜Macro Weather Station（輕量半自動部署版）
- 美國 12 項核心指標：透過 FRED API 每日自動抓取與轉換
- 台灣 6 項核心指標：讀取 data/tw_manual_override.json
- 輸出標準化 data/macro_weather.json 供 GitHub Pages 前端秒開同步
"""

from __future__ import annotations

import json
import logging
import os
import sys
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
HTTP_TIMEOUT = 25
HTTP_HEADERS = {"User-Agent": "MacroWeatherStation/3.0 (+https://github.com/actions)"}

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
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("macro_weather")

# ==============================================================================
# 2. 18 項核心指標中繼資料
# ==============================================================================
INDICATOR_META: list[dict[str, str]] = [
    # 綜合天象 (cycle)
    {"id": "us_gdp", "region": "US", "dimension": "cycle", "unit": "%", "source": "FRED:A191RL1Q225SBEA"},
    {"id": "us_indpro", "region": "US", "dimension": "cycle", "unit": "%", "source": "FRED:INDPRO"},
    {"id": "tw_ndc_score", "region": "TW", "dimension": "cycle", "unit": "分", "source": "NDC:BusinessIndicator"},
    {"id": "tw_gdp", "region": "TW", "dimension": "cycle", "unit": "%", "source": "DGBAS:GDP_YoY"},
    # 氣溫計 (inflation)
    {"id": "us_core_pce", "region": "US", "dimension": "inflation", "unit": "%", "source": "FRED:PCEPILFE"},
    {"id": "us_core_cpi", "region": "US", "dimension": "inflation", "unit": "%", "source": "FRED:CPILFESL"},
    {"id": "us_ppi", "region": "US", "dimension": "inflation", "unit": "%", "source": "FRED:PPIFIS"},
    {"id": "tw_cpi", "region": "TW", "dimension": "inflation", "unit": "%", "source": "DGBAS:CPI_YoY"},
    # 氣壓與風向 (liquidity)
    {"id": "us_fed_rate", "region": "US", "dimension": "liquidity", "unit": "%", "source": "FRED:DFEDTARU"},
    {"id": "us_t10y2y", "region": "US", "dimension": "liquidity", "unit": "%", "source": "FRED:T10Y2Y"},
    {"id": "tw_m1b_m2", "region": "TW", "dimension": "liquidity", "unit": "%pt", "source": "CBC:M1B_M2_Spread"},
    {"id": "tw_cbc_rate", "region": "TW", "dimension": "liquidity", "unit": "%", "source": "CBC:DiscountRate"},
    # 濕度與能見度 (labor)
    {"id": "us_nfp", "region": "US", "dimension": "labor", "unit": "K", "source": "FRED:PAYEMS"},
    {"id": "us_sahm", "region": "US", "dimension": "labor", "unit": "%pt", "source": "FRED:SAHMREALTIME"},
    {"id": "tw_export_orders", "region": "TW", "dimension": "labor", "unit": "%", "source": "MOEA:ExportOrders"},
    # 陣風與雷達 (sentiment)
    {"id": "us_vix", "region": "US", "dimension": "sentiment", "unit": "點", "source": "FRED:VIXCLS"},
    {"id": "us_hy_oas", "region": "US", "dimension": "sentiment", "unit": "%", "source": "FRED:BAMLH0A0HYM2"},
    {"id": "us_dxy_broad", "region": "US", "dimension": "sentiment", "unit": "%", "source": "FRED:DTWEXBGS"},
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
# 3. 單一指標五級氣象評分（與前端 v3 100% 對齊）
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

    return 3


# ==============================================================================
# 4. FRED API 抓取與計算（12 項美國指標）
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
    # 抓取 420 筆日頻（扣除休市與國定假日空值，確保完整涵蓋 252 個有效交易日）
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
# 5. 綜合天象、維度加權與 4 條特報熔斷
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
        else:  # tw（第 5 維度 sentiment 自動沿用全球外溢雷達）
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
# 6. 主流程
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

    us_fetchers: dict[str, Callable[[], dict[str, Any]]] = {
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
    }

    indicators_out: list[dict[str, Any]] = []
    stale_count = 0

    for meta in INDICATOR_META:
        ind_id = meta["id"]
        fetched: dict[str, Any] | None = None
        stale = False

        if meta["region"] == "US":
            try:
                if ind_id == "us_t10y2y":
                    fetched, t10y2y_inverted_180d = fetch_fred_t10y2y()
                else:
                    fetched = us_fetchers[ind_id]()
                logger.info("FRED OK %-15s -> %s (%s)", ind_id, fetched["value"], fetched["period"])
            except Exception as exc:
                logger.warning("FRED FAIL %-13s: %s", ind_id, exc)
        else:
            if ind_id in tw_override:
                ov = tw_override[ind_id]
                fetched = {
                    "value": float(ov["value"]),
                    "prev_value": float(ov.get("prev_value", ov["value"])),
                    "period": str(ov["period"]),
                }
                logger.info("TW FILE %-15s -> %s (%s)", ind_id, fetched["value"], fetched["period"])
            else:
                logger.warning("TW MISSING %-12s (請檢查 data/tw_manual_override.json)", ind_id)

        # 防開天窗容錯：抓取或讀取失敗時沿用歷史快取或保底值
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
        "schema_version": "1.0",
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
        "完成輸出 %s｜台美綜合: %s 分 (%s)｜stale 筆數: %d",
        OUTPUT_PATH,
        output_payload["views"]["combined"]["score"],
        output_payload["views"]["combined"]["label"],
        stale_count,
    )


if __name__ == "__main__":
    main()
