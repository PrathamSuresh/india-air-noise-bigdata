"""Source 1: CPCB community archive (github.com/Vonter/india-cpcb-aqi).

Downloads
  * cpcb-aqi.csv.gz                       hourly AQI per station (wide: one column per hour)
  * cpcb-air-quality-<year>.parquet       15-minute pollutant concentrations per station (releases)

Idempotent: existing files are skipped. Run:  python -m src.download.cpcb
"""
import pyarrow.parquet as pq

from src.utils import download_file, human_size, load_config, log, path


def main():
    cfg = load_config()["sources"]
    out = path("raw", "cpcb")
    aqi = download_file(cfg["cpcb_aqi_url"], out / "cpcb-aqi.csv.gz")
    log(f"cpcb-aqi.csv.gz: {human_size(aqi.stat().st_size)}")

    total_rows, total_bytes = 0, 0
    for year in cfg["cpcb_15min_years"]:
        url = cfg["cpcb_15min_release_url"].format(year=year)
        f = download_file(url, out / "air_quality_15min" / f"cpcb-air-quality-{year}.parquet", timeout=600)
        rows = pq.ParquetFile(f).metadata.num_rows   # row count from the footer, no full read
        total_rows += rows
        total_bytes += f.stat().st_size
        log(f"  {year}: {rows:,} rows, {human_size(f.stat().st_size)}")
    log(f"CPCB 15-min total: {total_rows:,} rows, {human_size(total_bytes)}")


if __name__ == "__main__":
    main()
