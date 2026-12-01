#!/usr/bin/env python3
"""
Fetch CDC PLACES health indicators for Wisconsin via the Socrata SODA API.

Source: https://data.cdc.gov/resource/cwsq-ngmh.json
        "PLACES: Local Data for Better Health, Census Tract Data, 2025 release"
        (survey data mostly from 2023). CDC reuses this dataset id for each new
        release and moves the previous release to a new id, so the id alone does
        not fix the release. See EXPECTED_RELEASE below: the script checks the
        dataset's published name before it fetches anything.

Usage:
  python fetch_cdc_places.py --dry-run           # preview only
  python fetch_cdc_places.py                     # fetch and save CSV
  python fetch_cdc_places.py --load              # fetch and load to PostGIS

Auth: No auth required for basic access (1 req/sec without token).
      Set SOCRATA_APP_TOKEN env var for higher rate limits.

Key measures fetched:
  OBESITY   — Adult obesity prevalence
  DIABETES  — Adult diabetes prevalence
  BPHIGH    — High blood pressure prevalence
  MHLTH     — Mental health not good (14+ days/month)
  PHLTH     — Physical health not good (14+ days/month)
  ACCESS2   — No healthcare access (no doctor visit in past year)
  CASTHMA   — Current asthma prevalence
  SMOKING   — Current cigarette smoking prevalence (also CSMOKING)
"""
import argparse
import csv
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
OUTPUT_DIR = os.path.join(SCRIPT_DIR, "..", "analysis", "output")
OUTPUT_FILE = os.path.join(OUTPUT_DIR, "wi_health_cdc_places.csv")

SOCRATA_BASE = "https://data.cdc.gov/resource/cwsq-ngmh.json"
SOCRATA_APP_TOKEN = os.environ.get("SOCRATA_APP_TOKEN", "")

WI_STATE_ABBR = "WI"

# Measures to fetch (CrudePrev = crude prevalence estimate).
#
# This is the CANONICAL PLACES set (aligned 2026-08-08): local and prod had
# drifted to different subsets (local carried BINGE but not PHLTH, prod the
# inverse) because different load days ran different versions of this list —
# and a factor model over per-environment feature sets is not one model.
# The old list also contained "SMOKING", which is not a PLACES measureid
# (CSMOKING is current smoking); it silently fetched zero rows.
TARGET_MEASURES = [
    "ACCESS2",
    "BINGE",
    "BPHIGH",
    "CASTHMA",
    "CSMOKING",
    "DIABETES",
    "MHLTH",
    "OBESITY",
    "PHLTH",
]

# Release pin. CDC keeps the CURRENT release at cwsq-ngmh and updates that
# resource in place when the next release arrives; the previous release is
# copied to a release-specific id (checked 2026-11-30 against the data.cdc.gov
# catalog: ai6z-tcin = 2024 release, em5e-5hvn = 2023 release, nw2y-v4gm = 2022,
# 373s-ayzu = 2021, 4ai3-zynv = 2020). No release-specific id exists yet for the
# 2025 release, so this script cannot pin by id. It pins by name instead:
# check_release() reads the dataset's metadata and stops if the name no longer
# says EXPECTED_RELEASE, so a future in-place update to the 2026 release cannot
# be loaded under the old label by accident.
EXPECTED_RELEASE = "2025 release"
METADATA_URL = "https://data.cdc.gov/api/views/cwsq-ngmh.json"

# Vintage label for stored rows. This is a STORAGE KEY, not display text: rows
# in the database, the Go adapter and the stored analyses all use the string
# "CDC-PLACES-2023", so it stays as it is. The label people see is
# "CDC PLACES, 2025 release (2023 survey data)". cwsq-ngmh used to be the
# PLACES 2023 release; it now holds the 2025 release, whose survey data is
# mostly BRFSS 2023. This script used to write the bare int 2022, which is how
# prod ended up with a different vintage string than local for the same data
# (the reconciliation migration 020 retires those rows).
VINTAGE = "CDC-PLACES-2023"

# indicator_meta for every measure this script loads — names identical to
# the rows the Go adapter registered, so the upsert is drift-free.
INDICATOR_META = {
    "cdc_access2":  {"source_id": "cdc-places", "name": "No Health Insurance Coverage", "unit": "percent", "direction": "lower_better"},
    "cdc_binge":    {"source_id": "cdc-places", "name": "Binge Drinking Prevalence", "unit": "percent", "direction": "lower_better"},
    "cdc_bphigh":   {"source_id": "cdc-places", "name": "High Blood Pressure Prevalence", "unit": "percent", "direction": "lower_better"},
    "cdc_casthma":  {"source_id": "cdc-places", "name": "Current Asthma Prevalence", "unit": "percent", "direction": "lower_better"},
    "cdc_csmoking": {"source_id": "cdc-places", "name": "Current Smoking Prevalence", "unit": "percent", "direction": "lower_better"},
    "cdc_diabetes": {"source_id": "cdc-places", "name": "Diagnosed Diabetes Prevalence", "unit": "percent", "direction": "lower_better"},
    "cdc_mhlth":    {"source_id": "cdc-places", "name": "Poor Mental Health Days", "unit": "percent", "direction": "lower_better"},
    "cdc_obesity":  {"source_id": "cdc-places", "name": "Obesity Prevalence", "unit": "percent", "direction": "lower_better"},
    "cdc_phlth":    {"source_id": "cdc-places", "name": "Poor Physical Health Days", "unit": "percent", "direction": "lower_better"},
}

# Socrata page size (max 50,000 per request)
PAGE_SIZE = 5000

# Rate limiting: 1 req/sec without token; relax with token
RATE_LIMIT_DELAY_NO_TOKEN = 1.1   # seconds
RATE_LIMIT_DELAY_WITH_TOKEN = 0.2  # seconds

OUTPUT_COLUMNS = [
    "geoid",
    "measure",
    "data_value",
    "low_confidence_limit",
    "high_confidence_limit",
]


def _rate_delay() -> float:
    return RATE_LIMIT_DELAY_WITH_TOKEN if SOCRATA_APP_TOKEN else RATE_LIMIT_DELAY_NO_TOKEN


def print_plan(args: argparse.Namespace) -> None:
    print("[dry-run] CDC PLACES health indicators fetch plan")
    print(f"  Endpoint  : {SOCRATA_BASE}")
    print(f"  Release   : must be named '...{EXPECTED_RELEASE}' (checked before fetching)")
    print(f"  Stored as : vintage key {VINTAGE} (display: CDC PLACES, 2025 release, 2023 survey data)")
    print(f"  State     : {WI_STATE_ABBR} (Wisconsin)")
    print(f"  Measures  : {', '.join(TARGET_MEASURES)}")
    print(f"  Filter    : stateabbr=WI, datavaluetypeid=CrdPrv (crude prevalence)")
    print(f"  Page size : {PAGE_SIZE}")
    print(f"  App token : {'SET (higher limits)' if SOCRATA_APP_TOKEN else 'NOT SET (1 req/sec)'}")
    print(f"  Output    : {OUTPUT_FILE}")
    print(f"  Columns   : {', '.join(OUTPUT_COLUMNS)}")
    print()
    print("  To set a Socrata app token (free, raises rate limits):")
    print("    export SOCRATA_APP_TOKEN=your_token_here")


def check_release() -> str:
    """Stop unless the dataset still publishes under EXPECTED_RELEASE.

    Returns the dataset's published name. Raises RuntimeError on a mismatch or
    when the metadata cannot be read: loading data of an unknown release under a
    fixed vintage key is worse than not loading.
    """
    req = urllib.request.Request(METADATA_URL, headers={"User-Agent": "policy-data-infrastructure/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            name = str(json.loads(resp.read().decode("utf-8")).get("name", ""))
    except (urllib.error.URLError, ValueError) as exc:
        raise RuntimeError(f"could not read CDC PLACES dataset metadata at {METADATA_URL}: {exc}") from exc
    if EXPECTED_RELEASE not in name:
        raise RuntimeError(
            f"CDC PLACES dataset is now named {name!r}, not the {EXPECTED_RELEASE!r} this script is pinned to. "
            "Check the release and survey year, then update EXPECTED_RELEASE and the display label together."
        )
    return name


def _build_url(measure: str, offset: int) -> str:
    params = {
        "$where": f"stateabbr='{WI_STATE_ABBR}' AND measureid='{measure}' AND datavaluetypeid='CrdPrv'",
        "$limit": str(PAGE_SIZE),
        "$offset": str(offset),
        "$select": "locationid,measureid,data_value,low_confidence_limit,high_confidence_limit",
    }
    if SOCRATA_APP_TOKEN:
        params["$$app_token"] = SOCRATA_APP_TOKEN

    query = urllib.parse.urlencode(params)
    return f"{SOCRATA_BASE}?{query}"


def _fetch_page(url: str) -> list[dict]:
    req = urllib.request.Request(
        url,
        headers={"User-Agent": "policy-data-infrastructure/1.0"},
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            if resp.status != 200:
                raise RuntimeError(f"HTTP {resp.status} from CDC PLACES API: {url}")
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")[:500]
        raise RuntimeError(
            f"CDC PLACES API HTTP {exc.code}: {exc.reason}\nURL: {url}\nBody: {body}"
        ) from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"CDC PLACES API network error: {exc.reason}\nURL: {url}") from exc


def fetch_data(args: argparse.Namespace) -> list[dict]:
    all_records: list[dict] = []
    delay = _rate_delay()

    for measure in TARGET_MEASURES:
        print(f"  Fetching measure: {measure}...", end="", flush=True)
        offset = 0
        measure_records: list[dict] = []

        while True:
            url = _build_url(measure, offset)
            try:
                page = _fetch_page(url)
            except RuntimeError as exc:
                print(f"\n  WARNING: {exc}", file=sys.stderr)
                break

            if not page:
                break

            for row in page:
                geoid = str(row.get("locationid", "")).strip().zfill(11)
                measure_id = str(row.get("measureid", "")).strip()
                data_val = row.get("data_value", "")
                low_ci = row.get("low_confidence_limit", "")
                high_ci = row.get("high_confidence_limit", "")

                measure_records.append({
                    "geoid":                geoid,
                    "measure":              measure_id,
                    "data_value":           _clean_val(data_val),
                    "low_confidence_limit": _clean_val(low_ci),
                    "high_confidence_limit": _clean_val(high_ci),
                })

            offset += len(page)
            time.sleep(delay)

            if len(page) < PAGE_SIZE:
                break

        print(f" {len(measure_records):,} tracts")
        all_records.extend(measure_records)

    print(f"\n  Total records: {len(all_records):,}")
    return all_records


def _clean_val(val) -> str | None:
    if val is None:
        return None
    s = str(val).strip()
    return s if s not in ("", "N/A", "-", "null") else None


def write_csv(records: list[dict]) -> None:
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    with open(OUTPUT_FILE, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=OUTPUT_COLUMNS)
        writer.writeheader()
        writer.writerows(records)
    print(f"  Wrote {len(records):,} rows to {OUTPUT_FILE}")


def null_audit(records: list[dict]) -> None:
    if not records:
        return
    print("\nNull audit:")
    for col in OUTPUT_COLUMNS:
        null_count = sum(1 for r in records if r.get(col) is None)
        pct = null_count / len(records) * 100 if records else 0
        print(f"  {col:<35} {null_count:>6} null  ({pct:.1f}%)")

    # Summary by measure
    from collections import Counter
    counts = Counter(r["measure"] for r in records)
    print("\nRecord counts by measure:")
    for measure in sorted(counts):
        print(f"  {measure:<15} {counts[measure]:>5}")


def load_to_db(records: list[dict]) -> None:
    """Load records to PostGIS via db.py."""
    try:
        import sys as _sys
        _sys.path.insert(0, SCRIPT_DIR)
        from lib.db import get_conn, bulk_load_indicators
    except ImportError as exc:
        print(f"  ERROR: Cannot import lib.db — {exc}", file=sys.stderr)
        sys.exit(1)

    print("Connecting to database...")
    conn = get_conn()

    indicators = []
    for rec in records:
        geoid = rec.get("geoid")
        measure = rec.get("measure")
        if not geoid or not measure:
            continue
        raw = rec.get("data_value")
        try:
            val = float(raw) if raw is not None else None
        except (ValueError, TypeError):
            val = None
        low_raw = rec.get("low_confidence_limit")
        high_raw = rec.get("high_confidence_limit")
        try:
            low_val = float(low_raw) if low_raw is not None else None
            high_val = float(high_raw) if high_raw is not None else None
        except (ValueError, TypeError):
            low_val = high_val = None

        # Store as a single indicator row; MOE approximated as half the CI width
        moe = None
        if low_val is not None and high_val is not None:
            moe = round((high_val - low_val) / 2, 4)

        indicators.append({
            "geoid":          geoid,
            # cdc_{measure} — the id scheme the live data uses. The old
            # cdc_places_{measure} scheme here would have minted a third
            # PLACES vocabulary beside the registered cdc_* rows (F4).
            "variable_id":    f"cdc_{measure.lower()}",
            "vintage":        VINTAGE,
            "value":          val,
            "margin_of_error": moe,
            "raw_value":      str(raw or ""),
        })

    from lib.db import upsert_indicator_meta
    n_meta = upsert_indicator_meta(conn, INDICATOR_META)
    print(f"  {n_meta} indicator_meta rows upserted")
    n = bulk_load_indicators(conn, indicators)
    conn.close()
    print(f"  {n} indicator rows written to database")
    print("  Remember: REFRESH MATERIALIZED VIEW CONCURRENTLY indicators_latest;")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Fetch CDC PLACES health indicators for Wisconsin.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print fetch plan without making API calls",
    )
    parser.add_argument(
        "--load",
        action="store_true",
        help="Load records to PostGIS after CSV write (requires PDI_DATABASE_URL)",
    )
    args = parser.parse_args()

    if args.dry_run:
        print_plan(args)
        return

    print(f"Dataset: {check_release()}")
    print("Fetching CDC PLACES health indicators for Wisconsin...")
    records = fetch_data(args)
    write_csv(records)
    null_audit(records)

    if args.load:
        load_to_db(records)

    print("\nDone.")


if __name__ == "__main__":
    main()
