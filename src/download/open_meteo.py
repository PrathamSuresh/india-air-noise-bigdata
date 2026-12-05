"""Source 5: Open-Meteo historical weather (ERA5 reanalysis), hourly, no API key.

One request per focus city per year -> data/raw/open_meteo/city=<city>/year=<yyyy>.parquet
Times are requested directly in Asia/Kolkata so they line up with the IST air data.
Run:  python -m src.download.open_meteo
"""
import datetime as dt
import time

import pandas as pd
import requests

from src.utils import dir_size, human_size, load_config, log, path


def fetch_year(url, city, lat, lon, year, variables, end_date):
    start = f"{year}-01-01"
    end = min(dt.date(year, 12, 31), end_date).isoformat()
    params = {"latitude": lat, "longitude": lon, "start_date": start, "end_date": end,
              "hourly": ",".join(variables), "timezone": "Asia/Kolkata"}
    for attempt in range(1, 6):
        r = requests.get(url, params=params, timeout=120)
        if r.status_code == 400 and "boundary_layer_height" in variables:
            # Not every model offers BLH; drop it rather than lose the whole year.
            log(f"  {city} {year}: BLH not available ({r.text[:100]}), retrying without it")
            variables = [v for v in variables if v != "boundary_layer_height"]
            params["hourly"] = ",".join(variables)
            continue
        if r.status_code == 429:  # rate limited: wait and retry
            log(f"  rate limited, sleeping {60 * attempt}s")
            time.sleep(60 * attempt)
            continue
        r.raise_for_status()
        hourly = r.json()["hourly"]
        df = pd.DataFrame(hourly)
        df.insert(0, "city", city)
        df["time"] = pd.to_datetime(df["time"])  # local IST wall-clock time
        return df
    raise RuntimeError(f"failed {city} {year}")


def main():
    cfg = load_config()
    src = cfg["sources"]
    # The archive lags ~5 days behind today; never ask for the future.
    end_date = min(dt.date.fromisoformat(cfg["dates"]["end"]), dt.date.today() - dt.timedelta(days=7))
    start_year = int(cfg["dates"]["start"][:4])
    out = path("raw", "open_meteo")
    rows = 0
    for city, c in cfg["focus_cities"].items():
        for year in range(start_year, end_date.year + 1):
            f = out / f"city={city}" / f"year={year}.parquet"
            if f.exists():
                rows += pd.read_parquet(f, columns=["city"]).shape[0]
                continue
            df = fetch_year(src["open_meteo_url"], city, c["lat"], c["lon"], year,
                            list(src["open_meteo_hourly"]), end_date)
            f.parent.mkdir(parents=True, exist_ok=True)
            df.to_parquet(f, index=False)
            rows += len(df)
            log(f"{city} {year}: {len(df):,} hours")
            time.sleep(1.5)  # be polite to a free API
    log(f"Open-Meteo total: {rows:,} rows, {human_size(dir_size(out))}")


if __name__ == "__main__":
    main()
