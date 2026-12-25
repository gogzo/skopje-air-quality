"""
pulse.eco ingester: fetches raw sensor readings hour by hour and saves them
untouched into a landing zone, one JSON file per (type, hour).

Concepts used:
  - High-water mark: state.json remembers the last hour fully fetched.
  - Lookback: every run re-fetches the last few hours to catch late data.
  - Idempotency: one file per hour, overwritten on re-fetch, so reruns are safe.
  - Atomic writes: write to a temp file, then rename, so a crash never
    leaves a half-written file behind.

Usage:
  uv run ingest/ingester.py                      # normal incremental run
  uv run ingest/ingester.py --since 2026-12-01   # backfill from a date
"""

import argparse
import json
import logging
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

BASE_URL = "https://skopje.pulse.eco/rest"
TYPES = ["pm10", "pm25", "temperature", "humidity", "pressure", "noise_dba", "no2", "o3"]

LANDING_DIR = Path("data/landing")
STATE_FILE = Path("data/state.json")

LOOKBACK_HOURS = 3          # re-fetch this many already-done hours each run
FIRST_RUN_HOURS = 24        # with no state and no --since, start this far back
REQUEST_PAUSE_SEC = 0.3     # be polite to a free, community-run API
MAX_RETRIES = 3

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("ingester")


# ---------- time helpers (everything in UTC) ----------

def floor_to_hour(dt: datetime) -> datetime:
    return dt.replace(minute=0, second=0, microsecond=0)


def hours_between(start: datetime, end: datetime):
    """Yield hour starts from start to end, inclusive."""
    current = start
    while current <= end:
        yield current
        current += timedelta(hours=1)


# ---------- state (the high-water mark) ----------

def read_state() -> datetime | None:
    if not STATE_FILE.exists():
        return None
    data = json.loads(STATE_FILE.read_text())
    return datetime.fromisoformat(data["last_complete_hour"])


def write_state(last_complete_hour: datetime) -> None:
    atomic_write_json(STATE_FILE, {"last_complete_hour": last_complete_hour.isoformat()})


# ---------- file writing ----------

def atomic_write_json(path: Path, payload: dict) -> None:
    """Write to path.tmp first, then rename. A rename is all-or-nothing."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False))
    os.replace(tmp, path)


def landing_path(sensor_type: str, hour: datetime) -> Path:
    # Hive-style key=value folders: Spark reads these as columns later.
    return LANDING_DIR / f"type={sensor_type}" / f"date={hour:%Y-%m-%d}" / f"hour={hour:%H}.json"


# ---------- fetching ----------

def fetch_hour(session: requests.Session, sensor_type: str, hour: datetime) -> list:
    params = {
        "type": sensor_type,
        "from": hour.isoformat(),
        "to": (hour + timedelta(hours=1)).isoformat(),
    }
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            r = session.get(f"{BASE_URL}/dataRaw", params=params, timeout=30)
            r.raise_for_status()          # turns 4xx/5xx into an exception
            return r.json()
        except requests.RequestException as e:
            if attempt == MAX_RETRIES:
                raise
            wait = 2 ** attempt           # exponential backoff: 2s, 4s
            log.warning("%s %s failed (%s), retry %d in %ds", sensor_type, hour, e, attempt, wait)
            time.sleep(wait)


def ingest_hour(session: requests.Session, sensor_type: str, hour: datetime) -> int:
    records = fetch_hour(session, sensor_type, hour)
    # The "envelope": raw records plus metadata about how we got them.
    # Bronze keeps this so you can always trace a row back to its fetch.
    payload = {
        "source": f"{BASE_URL}/dataRaw",
        "type": sensor_type,
        "window_start": hour.isoformat(),
        "window_end": (hour + timedelta(hours=1)).isoformat(),
        "fetched_at": datetime.now(timezone.utc).isoformat(),
        "record_count": len(records),
        "records": records,               # untouched, exactly as the API sent them
    }
    atomic_write_json(landing_path(sensor_type, hour), payload)
    return len(records)


# ---------- main ----------

def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--since", help="backfill start date, e.g. 2026-12-01 (UTC)")
    args = parser.parse_args()

    now = datetime.now(timezone.utc)
    # The newest hour that is fully over. The current hour is still filling up.
    last_complete = floor_to_hour(now) - timedelta(hours=1)

    if args.since:
        start = datetime.fromisoformat(args.since).replace(tzinfo=timezone.utc)
        log.info("Backfill mode from %s", start)
    else:
        previous = read_state()
        if previous is None:
            start = last_complete - timedelta(hours=FIRST_RUN_HOURS - 1)
            log.info("No state found, first run from %s", start)
        else:
            # Next new hour, minus the lookback to catch late readings.
            start = previous + timedelta(hours=1) - timedelta(hours=LOOKBACK_HOURS)
            log.info("Last complete hour was %s, fetching from %s", previous, start)

    hours = list(hours_between(start, last_complete))
    if not hours:
        log.info("Nothing to fetch yet.")
        return

    log.info("Fetching %d hours x %d types = %d requests", len(hours), len(TYPES), len(hours) * len(TYPES))

    with requests.Session() as session:
        for hour in hours:
            counts = []
            for sensor_type in TYPES:
                n = ingest_hour(session, sensor_type, hour)
                counts.append(f"{sensor_type}={n}")
                time.sleep(REQUEST_PAUSE_SEC)
            log.info("%s  %s", hour.strftime("%Y-%m-%d %H:00"), " ".join(counts))

    # Only reached if every request above succeeded. If anything raised,
    # the state stays where it was and the next run retries those hours.
    write_state(last_complete)
    log.info("Done. High-water mark is now %s", last_complete)


if __name__ == "__main__":
    main()