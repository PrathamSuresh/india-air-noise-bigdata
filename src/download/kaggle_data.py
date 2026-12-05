"""Sources 2 + 3: Kaggle datasets by rohanrao (air quality 2015-2020, noise monitoring).

Auth: the kaggle CLI (>= 1.7) reads KAGGLE_API_TOKEN from the environment (set via .env).
Run:  python -m src.download.kaggle_data
"""
import subprocess
import zipfile

from src.utils import dir_size, env, human_size, load_config, log, path


def fetch(dataset: str, target):
    target.mkdir(parents=True, exist_ok=True)
    if any(target.glob("*.csv")):
        log(f"skip (exists) {dataset}")
    else:
        env("KAGGLE_API_TOKEN")  # fail early with a clear message if missing
        log(f"downloading {dataset}")
        subprocess.run(["kaggle", "datasets", "download", "-d", dataset, "-p", str(target)], check=True)
        for z in target.glob("*.zip"):
            with zipfile.ZipFile(z) as zf:
                zf.extractall(target)
            z.unlink()  # keep only the extracted CSVs (disk is tight)
    for f in sorted(target.rglob("*.csv")):
        with open(f, "rb") as fh:
            rows = sum(1 for _ in fh) - 1
        log(f"  {f.relative_to(target)}: {rows:,} rows, {human_size(f.stat().st_size)}")
    log(f"{dataset}: total {human_size(dir_size(target))}")


def main():
    cfg = load_config()["sources"]
    fetch(cfg["kaggle_air"], path("raw", "kaggle_air"))
    fetch(cfg["kaggle_noise"], path("raw", "kaggle_noise"))


if __name__ == "__main__":
    main()
