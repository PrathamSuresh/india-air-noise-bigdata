"""Small helpers shared by the download scripts and notebooks."""
from __future__ import annotations

import datetime as dt
import os
import time
from pathlib import Path

import requests
import yaml

ROOT = Path(__file__).resolve().parents[1]


def load_config() -> dict:
    with open(ROOT / "config.yaml", encoding="utf-8") as f:
        return yaml.safe_load(f)


def path(kind: str, *parts: str) -> Path:
    """path('raw', 'kaggle') -> <root>/data/raw/kaggle"""
    return ROOT / load_config()["paths"][kind] / Path(*parts)


def env(name: str) -> str:
    """Read an API key from the environment. Never print the value."""
    val = os.environ.get(name, "").strip()
    if not val:
        raise RuntimeError(f"Environment variable {name} is missing (put it in .env)")
    return val


def human_size(n_bytes: float) -> str:
    for unit in ["B", "KB", "MB", "GB"]:
        if n_bytes < 1024:
            return f"{n_bytes:.1f} {unit}"
        n_bytes /= 1024
    return f"{n_bytes:.1f} TB"


def dir_size(p: Path) -> int:
    p = Path(p)
    if p.is_file():
        return p.stat().st_size
    return sum(f.stat().st_size for f in p.rglob("*") if f.is_file())


def log(msg: str) -> None:
    print(f"[{dt.datetime.now():%H:%M:%S}] {msg}", flush=True)


def download_file(url: str, dest: Path, retries: int = 4, headers: dict | None = None,
                  timeout: int = 120) -> Path:
    """Stream a URL to disk. Idempotent (skips existing files) and retries with backoff.
    Writes to <dest>.part first so a crash never leaves a half file that looks complete."""
    dest = Path(dest)
    if dest.exists() and dest.stat().st_size > 0:
        log(f"skip (exists) {dest.name} {human_size(dest.stat().st_size)}")
        return dest
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    for attempt in range(1, retries + 1):
        try:
            with requests.get(url, stream=True, timeout=timeout, headers=headers) as r:
                r.raise_for_status()
                with open(tmp, "wb") as f:
                    for chunk in r.iter_content(chunk_size=1 << 20):
                        f.write(chunk)
            tmp.replace(dest)
            log(f"downloaded {dest.name} {human_size(dest.stat().st_size)}")
            return dest
        except Exception as e:  # network errors, 5xx
            log(f"attempt {attempt}/{retries} failed for {dest.name}: {type(e).__name__}: {str(e)[:200]}")
            time.sleep(5 * attempt)
    raise RuntimeError(f"giving up on {url}")


def null_report(df):
    """Null percentage per column (one Spark job)."""
    from pyspark.sql import functions as F
    total = df.count()
    exprs = [(F.sum(F.col(c).isNull().cast("int")) / F.lit(max(total, 1)) * 100).alias(c) for c in df.columns]
    row = df.agg(*exprs).collect()[0].asDict()
    return total, {k: round(v or 0.0, 2) for k, v in row.items()}


def show_stage_summary(df, name: str, n: int = 5):
    """The standard check after every stage: rows, schema, null %, sample rows."""
    total, nulls = null_report(df)
    print(f"===== {name}: {total:,} rows, {len(df.columns)} columns =====")
    df.printSchema()
    print("null % per column:")
    for k, v in nulls.items():
        print(f"  {k:<28} {v:6.2f}%")
    df.show(n, truncate=False)
    return total, nulls
