"""Source 6: NASA FIRMS active-fire detections over India.

Uses the FIRMS "area" API with a MAP_KEY (env FIRMS_MAP_KEY). The API returns at most 5 days per call (it was 10 until 2025),
so we walk through the date range in 5-day windows and save one
CSV per window: data/raw/firms/<SOURCE>/<start-date>.csv  (resumable: existing files skipped).

  MODIS_SP  = standard (science-quality) archive, available with a lag of a few months
  MODIS_NRT = near-real-time, fills the most recent months the archive does not cover yet
MODIS is used (not VIIRS) because it is one consistent sensor for the whole 2015+ period.
Run:  python -m src.download.firms
"""
import datetime as dt
import io
import time

import pandas as pd
import requests

from src.utils import dir_size, env, human_size, load_config, log, path

AVAIL_URL = "https://firms.modaps.eosdis.nasa.gov/api/data_availability/csv/{key}/all"
KEEP = ["latitude", "longitude", "acq_date", "acq_time", "frp", "confidence", "satellite", "daynight"]


def availability(key):
    r = requests.get(AVAIL_URL.format(key=key), timeout=60)
    r.raise_for_status()
    df = pd.read_csv(io.StringIO(r.text))
    return {row.data_id: (dt.date.fromisoformat(row.min_date), dt.date.fromisoformat(row.max_date))
            for row in df.itertuples()}


def fetch_window(url, retries=5):
    for attempt in range(1, retries + 1):
        try:
            r = requests.get(url, timeout=180)
            if r.status_code == 200 and not r.text.lower().startswith(("invalid", "exceeding")):
                return r.text
            msg = r.text[:120]
        except requests.RequestException as e:
            msg = str(e)[:120]
        wait = 60 * attempt if "exceed" in msg.lower() else 10 * attempt
        log(f"    retry {attempt} in {wait}s: {msg}")
        time.sleep(wait)
    raise RuntimeError("FIRMS request failed: " + msg)


def main():
    cfg = load_config()
    src = cfg["sources"]
    key = env("FIRMS_MAP_KEY")
    avail = availability(key)
    start = dt.date.fromisoformat(cfg["dates"]["start"])
    end = dt.date.fromisoformat(cfg["dates"]["end"])
    covered_until = start - dt.timedelta(days=1)
    total = 0
    for source in src["firms_sources"]:  # SP first, then NRT continues where SP stops
        if source not in avail:
            log(f"{source} not offered by FIRMS right now, skipping")
            continue
        s_min, s_max = avail[source]
        day = max(start, s_min, covered_until + dt.timedelta(days=1))
        last = min(end, s_max)
        out = path("raw", "firms", source)
        out.mkdir(parents=True, exist_ok=True)
        log(f"{source}: {day} -> {last}")
        while day <= last:
            n_days = min(5, (last - day).days + 1)
            f = out / f"{day.isoformat()}.csv"
            if not f.exists():
                url = src["firms_area_url"].format(key=key, source=source, bbox=src["firms_india_bbox"],
                                                   days=n_days, date=day.isoformat())
                text = fetch_window(url)
                df = pd.read_csv(io.StringIO(text))
                df = df[[c for c in KEEP if c in df.columns]]
                df.to_csv(f, index=False)
                total += len(df)
                log(f"  {source} {day} (+{n_days}d): {len(df):,} fires")
                time.sleep(0.5)
            day += dt.timedelta(days=n_days)
        covered_until = last
    rows = sum(max(sum(1 for _ in open(f)) - 1, 0) for f in path("raw", "firms").rglob("*.csv"))
    log(f"FIRMS total: {rows:,} detections, {human_size(dir_size(path('raw', 'firms')))}")


if __name__ == "__main__":
    main()
