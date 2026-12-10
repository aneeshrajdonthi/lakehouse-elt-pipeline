"""Stage 0: simulate a source system dropping files into the landing zone.

The data is the real nycflights13 dataset (every flight that left JFK, LGA and EWR
in 2013, plus weather, planes, airports and airlines). Flights are written one
CSV per month, the way an upstream system would export them, so the downstream
stages can be run and backfilled month by month.

Usage:
    python -m pipeline.extract --month 2013-01     # one monthly flights drop
    python -m pipeline.extract --reference          # reference snapshots
"""
import argparse

import nycflights13 as nyc

from pipeline.config import LANDING, REFERENCE_TABLES


def extract_month(month: str) -> int:
    year, mon = (int(x) for x in month.split("-"))
    df = nyc.flights[(nyc.flights["year"] == year) & (nyc.flights["month"] == mon)]
    out = LANDING / "flights" / f"month={month}"
    out.mkdir(parents=True, exist_ok=True)
    # Overwrite, never append: re-running a month must not duplicate the drop.
    df.to_csv(out / "flights.csv", index=False)
    return len(df)


def extract_reference() -> dict:
    counts = {}
    for name in REFERENCE_TABLES:
        df = getattr(nyc, name)
        out = LANDING / name
        out.mkdir(parents=True, exist_ok=True)
        df.to_csv(out / f"{name}.csv", index=False)
        counts[name] = len(df)
    return counts


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--month")
    p.add_argument("--reference", action="store_true")
    a = p.parse_args()
    if a.reference:
        print(extract_reference())
    if a.month:
        print(f"flights {a.month}: {extract_month(a.month)} rows")
