"""Shared paths and settings for every pipeline stage."""
import os
from pathlib import Path

LAKE_ROOT = Path(os.environ.get("LAKE_ROOT", Path(__file__).resolve().parents[1] / "data"))

LANDING = LAKE_ROOT / "landing"   # raw CSV drops from the "source system", one folder per month
BRONZE = LAKE_ROOT / "bronze"     # raw data as Parquet, partitioned, with ingestion metadata
SILVER = LAKE_ROOT / "silver"     # cleaned, typed, de-duplicated data
REJECTS = LAKE_ROOT / "rejects"   # rows that failed silver checks, with a reason column

# Reference tables arrive as full snapshots; flights arrive as monthly increments.
REFERENCE_TABLES = ["airlines", "airports", "planes", "weather"]
