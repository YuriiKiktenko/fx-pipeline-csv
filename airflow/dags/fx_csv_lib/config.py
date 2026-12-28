import os


def _require_env(name):
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Environment variable {name} is missing")
    return value


# ENV-based
GC_PROJECT_ID = _require_env("GC_PROJECT_ID")
FX_ZIP_URL = _require_env("FX_ZIP_URL")

# BQ fixed structure
BQ_META_DATASET = "fx_meta"
BQ_META_LOG_TABLE = "fx_ingestion_log"
BQ_META_CORE_TABLE = "fx_core_meta"
BQ_META_LATE_DATA_TABLE = "fx_late_data_diff"

BQ_RAW_SNAPSHOT_DATASET = "fx_raw_snapshots"
BQ_RAW_SNAPSHOT_TABLE_PREFIX = "fxsnap_"

BQ_RAW_DATASET = "fx_raw"
BQ_RAW_LONG_TABLE = "fx_raw_long"

BQ_STAGE_DATASET = "fx_stage"
BQ_STAGE_LONG_TABLE = "fx_stage_long"

BQ_CORE_DATASET = "fx_core"
BQ_CORE_DAILY_TABLE = "fx_core_daily"

# Google Buckets (depends on project_id)
GS_RAW_BUCKET = f"fx-raw-{GC_PROJECT_ID}"

# settings
MAX_ZIP_SIZE = 10 * 1024 * 1024  # 10 MB

REQUIRED_CURRENCIES = [
    "USD",
    "GBP",
    "JPY",
    "CHF",
    "CAD",
    "AUD",
]

# TARGET closing days: the ECB does not publish reference rates on these dates.
# Weekend dates are kept so the list matches the official calendar.
# Source (only dates marked with * are TARGET closing days):
# https://www.ecb.europa.eu/ecb/contacts/working-hours/html/index.en.html
HOLIDAYS = [
    # 2026
    "2026-01-01",
    "2026-04-03",
    "2026-04-06",
    "2026-05-01",
    "2026-12-25",
    "2026-12-26",
    # 2027
    "2027-01-01",
    "2027-03-26",
    "2027-03-29",
    "2027-05-01",
    "2027-12-25",
    "2027-12-26",
]

COUNT_DRIFT_WARN_PCT = 0.2
CURRENCY_COUNT_DRIFT_WARN_PCT = 0.1
RATE_JUMP_WARN_PCT = 0.04

LATE_DATA_DIFF_ENABLED = True
LATE_DATA_LOOKBACK_DAYS = 7
LATE_DATA_RATE_EPS = 0

if __name__ == "__main__":
    print("Running config directly")
    print("GC_PROJECT_ID:", GC_PROJECT_ID)
    print("FX_ZIP_URL", FX_ZIP_URL)
