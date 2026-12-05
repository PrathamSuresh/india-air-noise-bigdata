"""Source 4: OpenAQ archive on AWS Open Data (s3://openaq-data-archive), 2021 onward.

1. List all Indian locations with the OpenAQ v3 API (key in env OPENAQ_API_KEY).
2. Keep reference monitors within RADIUS_KM of a focus-city centre, active from 2021, whose
   provider is NOT "CPCB": OpenAQ's CPCB locations are the same instruments as the CPCB archive
   (source 1), so downloading them again would only duplicate data. What remains are independent
   monitors (US Embassy/AirNow, StateAir, CAAQM, data.gov.in).
   The full India location list (with lat/lon) is saved too: it gives coordinates for CPCB stations.
3. Copy their daily csv.gz files from the public bucket (unsigned boto3, no AWS account).
   Files keep the bucket layout: data/raw/openaq/locationid=<id>/year=<y>/month=<m>/*.csv.gz

Idempotent: files already on disk are skipped. Run:  python -m src.download.openaq
"""
import math
import sys
from concurrent.futures import ThreadPoolExecutor

import boto3
import pandas as pd
import requests
from botocore import UNSIGNED
from botocore.config import Config

from src.utils import dir_size, env, human_size, load_config, log, path

API = "https://api.openaq.org/v3/locations"
BUCKET = "openaq-data-archive"
RADIUS_KM = 40


def haversine_km(lat1, lon1, lat2, lon2):
    p = math.pi / 180
    a = (math.sin((lat2 - lat1) * p / 2) ** 2
         + math.cos(lat1 * p) * math.cos(lat2 * p) * math.sin((lon2 - lon1) * p / 2) ** 2)
    return 12742 * math.asin(math.sqrt(a))


def list_locations(key):
    rows, page = [], 1
    while True:
        r = requests.get(API, params={"iso": "IN", "limit": 1000, "page": page},
                         headers={"X-API-Key": key}, timeout=60)
        r.raise_for_status()
        res = r.json()["results"]
        for loc in res:
            c = loc.get("coordinates") or {}
            rows.append({
                "location_id": loc["id"], "name": loc.get("name"), "locality": loc.get("locality"),
                "lat": c.get("latitude"), "lon": c.get("longitude"),
                "provider": (loc.get("provider") or {}).get("name"),
                "is_monitor": loc.get("isMonitor"),
                "first": (loc.get("datetimeFirst") or {}).get("utc"),
                "last": (loc.get("datetimeLast") or {}).get("utc"),
                "parameters": ",".join(sorted({s["parameter"]["name"] for s in loc.get("sensors", [])})),
            })
        if len(res) < 1000:
            return pd.DataFrame(rows)
        page += 1


def assign_city(df, cities):
    def nearest(r):
        if pd.isna(r.lat):
            return None
        best = min(cities.items(), key=lambda kv: haversine_km(r.lat, r.lon, kv[1]["lat"], kv[1]["lon"]))
        return best[0] if haversine_km(r.lat, r.lon, best[1]["lat"], best[1]["lon"]) <= RADIUS_KM else None
    df["city"] = df.apply(nearest, axis=1)
    return df


def main():
    cfg = load_config()
    years = cfg["sources"]["openaq_years"]
    out = path("raw", "openaq")
    out.mkdir(parents=True, exist_ok=True)
    locs = assign_city(list_locations(env("OPENAQ_API_KEY")), cfg["focus_cities"])
    locs.to_csv(out / "locations_india.csv", index=False)
    sel = locs[locs.city.notna() & locs.is_monitor.fillna(False)
               & (locs.provider != "CPCB")
               & (pd.to_datetime(locs["last"], utc=True, errors="coerce") >= pd.Timestamp(f"{years[0]}-01-01", tz="UTC"))]
    log(f"{len(locs)} Indian locations, {len(sel)} non-CPCB reference monitors in focus cities active since {years[0]}")
    log(sel.groupby("city").size().to_string())
    if "--list-only" in sys.argv:
        return

    s3 = boto3.client("s3", config=Config(signature_version=UNSIGNED, max_pool_connections=32))
    keys = []
    for lid in sel.location_id:
        for y in years:
            pg = s3.get_paginator("list_objects_v2")
            for page in pg.paginate(Bucket=BUCKET, Prefix=f"records/csv.gz/locationid={lid}/year={y}/"):
                keys += [o["Key"] for o in page.get("Contents", [])]
    log(f"{len(keys):,} daily files to fetch")

    def get(k):
        dest = out / k.replace("records/csv.gz/", "")
        if dest.exists():
            return 0
        dest.parent.mkdir(parents=True, exist_ok=True)
        s3.download_file(BUCKET, k, str(dest))
        return 1

    done = 0
    with ThreadPoolExecutor(max_workers=24) as ex:
        for i, n in enumerate(ex.map(get, keys), 1):
            done += n
            if i % 5000 == 0:
                log(f"  {i:,}/{len(keys):,}")
    log(f"OpenAQ: {done:,} new files, total on disk {human_size(dir_size(out))}")


if __name__ == "__main__":
    main()
