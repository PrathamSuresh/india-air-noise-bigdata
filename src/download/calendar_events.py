"""Sources 7 + 8: holidays/festivals and COVID-19 lockdown phases.

* National holidays come from the `holidays` package (country IN).
* Festival dates move every year (lunar calendar), so they are hand-checked against
  published Government of India holiday lists / drikpanchang and written out below.
  The script cross-checks the package's Diwali against our table and warns on mismatch.

Outputs: data/raw/calendar/events.csv, data/raw/calendar/lockdown_phases.csv
Run:  python -m src.download.calendar_events
"""
import datetime as dt

import holidays
import pandas as pd

from src.utils import load_config, log, path

# Main festival day (Diwali = Lakshmi Puja night; Holi = colour day / Dhulandi).
FESTIVALS = {
    "Diwali": {2015: "11-11", 2016: "10-30", 2017: "10-19", 2018: "11-07", 2019: "10-27", 2020: "11-14",
               2021: "11-04", 2022: "10-24", 2023: "11-12", 2024: "10-31", 2025: "10-20"},
    "Holi": {2015: "03-06", 2016: "03-24", 2017: "03-13", 2018: "03-02", 2019: "03-21", 2020: "03-10",
             2021: "03-29", 2022: "03-18", 2023: "03-08", 2024: "03-25", 2025: "03-14"},
    "Dussehra": {2015: "10-22", 2016: "10-11", 2017: "09-30", 2018: "10-19", 2019: "10-08", 2020: "10-25",
                 2021: "10-15", 2022: "10-05", 2023: "10-24", 2024: "10-12", 2025: "10-02"},
    "Ganesh Chaturthi": {2015: "09-17", 2016: "09-05", 2017: "08-25", 2018: "09-13", 2019: "09-02",
                         2020: "08-22", 2021: "09-10", 2022: "08-31", 2023: "09-19", 2024: "09-07",
                         2025: "08-27"},
}

LOCKDOWN = [
    ("Lockdown 1", "2020-03-25", "2020-04-14"),
    ("Lockdown 2", "2020-04-15", "2020-05-03"),
    ("Lockdown 3", "2020-05-04", "2020-05-17"),
    ("Lockdown 4", "2020-05-18", "2020-05-31"),
    ("Unlock 1", "2020-06-01", "2020-06-30"),
]


def build_events(years):
    rows = []
    for name, by_year in FESTIVALS.items():
        for y in years:
            if y in by_year:
                rows.append((f"{y}-{by_year[y]}", name, "festival"))
    for y in years:
        rows.append((f"{y}-12-31", "New Year's Eve", "festival"))
        for d, name in sorted(holidays.country_holidays("IN", years=y).items()):
            rows.append((d.isoformat(), name, "national_holiday"))
            if "diwali" in name.lower() and y in FESTIVALS["Diwali"] and d.isoformat()[5:] != FESTIVALS["Diwali"][y]:
                log(f"  note: holidays package says Diwali {y} = {d}, our table says {FESTIVALS['Diwali'][y]}")
    df = pd.DataFrame(rows, columns=["date", "event", "event_type"])
    # A festival listed by both sources keeps the 'festival' row (it's sorted first).
    return df.sort_values(["date", "event_type"]).drop_duplicates(["date", "event"]).reset_index(drop=True)


def main():
    cfg = load_config()
    years = range(int(cfg["dates"]["start"][:4]), int(cfg["dates"]["end"][:4]) + 1)
    out = path("raw", "calendar")
    out.mkdir(parents=True, exist_ok=True)
    ev = build_events(years)
    ev.to_csv(out / "events.csv", index=False)
    log(f"events.csv: {len(ev)} rows ({(ev.event_type == 'festival').sum()} festival days)")
    ld = pd.DataFrame(LOCKDOWN, columns=["phase", "start_date", "end_date"])
    ld.to_csv(out / "lockdown_phases.csv", index=False)
    log(f"lockdown_phases.csv: {len(ld)} rows")


if __name__ == "__main__":
    main()
