"""Pure-Python helpers for the f2 external covariates (no Spark): US federal holiday calendar and the
Open-Meteo hourly -> target-hour mapping. Shared by the batch feature build and the live forecaster so
training and inference compute these columns identically."""
from __future__ import annotations

import json
from datetime import date, datetime, timedelta
from pathlib import Path

CONFIG_PATH = Path(__file__).resolve().parents[3] / "configs" / "external_features.json"

WX_FEATURES = ["wx_temp_c", "wx_apparent_temp_c", "wx_precip_mm", "wx_precip_prev3h_mm", "wx_snowfall_cm",
               "wx_wind_kmh", "wx_humidity_pct", "wx_cloud_pct", "wx_daylight"]
HOL_FEATURES = ["hol_is_holiday", "hol_adjacent"]
ACCUMULATED = {"precipitation": "wx_precip_mm", "snowfall": "wx_snowfall_cm"}
INSTANT = {"temperature_2m": "wx_temp_c", "apparent_temperature": "wx_apparent_temp_c",
           "wind_speed_10m": "wx_wind_kmh", "relative_humidity_2m": "wx_humidity_pct",
           "cloud_cover": "wx_cloud_pct", "is_day": "wx_daylight"}


def load_external_config(path: Path = CONFIG_PATH) -> dict:
    return json.loads(Path(path).read_text())


# ---------------------------------------------------------------- holidays (5 U.S.C. 6103)
def _nth_weekday(year: int, month: int, weekday: int, n: int) -> date:
    """n-th (1-based) weekday (Mon=0) of month; n=-1 -> last."""
    if n > 0:
        d = date(year, month, 1)
        d += timedelta(days=(weekday - d.weekday()) % 7)
        return d + timedelta(weeks=n - 1)
    d = date(year + (month == 12), month % 12 + 1, 1) - timedelta(days=1)
    return d - timedelta(days=(d.weekday() - weekday) % 7)


def federal_holidays(year: int) -> list[dict]:
    fixed = [("New Year's Day", date(year, 1, 1)), ("Juneteenth", date(year, 6, 19)),
             ("Independence Day", date(year, 7, 4)), ("Veterans Day", date(year, 11, 11)),
             ("Christmas Day", date(year, 12, 25))]
    floating = [("Martin Luther King Jr. Day", _nth_weekday(year, 1, 0, 3)),
                ("Washington's Birthday", _nth_weekday(year, 2, 0, 3)),
                ("Memorial Day", _nth_weekday(year, 5, 0, -1)),
                ("Labor Day", _nth_weekday(year, 9, 0, 1)),
                ("Columbus Day", _nth_weekday(year, 10, 0, 2)),
                ("Thanksgiving Day", _nth_weekday(year, 11, 3, 4))]
    out = []
    for name, d in fixed:
        obs = d - timedelta(days=1) if d.weekday() == 5 else d + timedelta(days=1) if d.weekday() == 6 else d
        out.append({"name": name, "date": d, "observed": obs})
    out += [{"name": n, "date": d, "observed": d} for n, d in floating]
    return sorted(out, key=lambda r: r["date"])


def holiday_flags(start: date, end: date) -> dict[date, dict]:
    """{local_date: {hol_is_holiday, hol_adjacent, hol_name}} for start <= date < end."""
    flagged: dict[date, str] = {}
    for y in range(start.year - 1, end.year + 2):
        for h in federal_holidays(y):
            for d in {h["date"], h["observed"]}:
                flagged[d] = h["name"] + (" (observed)" if d != h["date"] else "")
    out, d = {}, start
    while d < end:
        is_h = d in flagged
        adj = (not is_h) and ((d - timedelta(days=1)) in flagged or (d + timedelta(days=1)) in flagged)
        out[d] = {"hol_is_holiday": int(is_h), "hol_adjacent": int(adj), "hol_name": flagged.get(d)}
        d += timedelta(days=1)
    return out


# ---------------------------------------------------------------- weather
def merge_hourly(docs: list[dict]) -> dict[datetime, dict]:
    """Open-Meteo responses (timezone=GMT) -> {utc_timestamp: {var: value}}; later chunks never overwrite."""
    series: dict[datetime, dict] = {}
    for doc in docs:
        if doc.get("utc_offset_seconds", 0) != 0:
            raise ValueError("expected timezone=GMT responses")
        hourly = doc["hourly"]
        for i, t in enumerate(hourly["time"]):
            ts = datetime.fromisoformat(t)
            if ts in series:
                continue
            series[ts] = {v: hourly[v][i] for v in hourly if v != "time"}
    return series


def target_hour_weather(series: dict[datetime, dict], h: datetime) -> dict | None:
    """Weather features for target hour [h, h+1) UTC (see hour_mapping in external_features.json).
    Returns None if any required stamp/value is missing (no silent fill)."""
    a, b = series.get(h), series.get(h + timedelta(hours=1))
    prev = [series.get(h - timedelta(hours=k)) for k in (0, 1, 2)]
    if a is None or b is None or any(p is None for p in prev):
        return None
    out = {}
    for var, col in ACCUMULATED.items():
        if b.get(var) is None:
            return None
        out[col] = float(b[var])
    for var, col in INSTANT.items():
        if a.get(var) is None or b.get(var) is None:
            return None
        out[col] = (float(a[var]) + float(b[var])) / 2.0
    if any(p.get("precipitation") is None for p in prev):
        return None
    out["wx_precip_prev3h_mm"] = float(sum(p["precipitation"] for p in prev))
    return out


def open_meteo_params(cfg: dict, start: str, end: str) -> dict:
    w = cfg["weather"]
    return {"latitude": w["latitude"], "longitude": w["longitude"], "start_date": start, "end_date": end,
            "hourly": ",".join(w["hourly_variables"]), "timezone": w["timezone"]}
