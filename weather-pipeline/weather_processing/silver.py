"""Transform one hour of Tomorrow.io responses into the gold table's CSV format."""

import csv
import io
import json
import logging
import math
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path

SCHEMA = Path(__file__).resolve().parents[1] / "schemas" / "weather_realtime.json"
RANGES = {
    "temperature": (-90, 70),
    "humidity": (0, 100),
    "windSpeed": (0, 150),
    "cloudCover": (0, 100),
    "precipitationProbability": (0, 100),
}
logger = logging.getLogger(__name__)


def utc_string(value: datetime) -> str:
    if value.utcoffset() is None:
        raise ValueError("timestamp needs a UTC offset")
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def number(fields: dict, key: str) -> float | None:
    if key not in fields:
        return None
    value = fields[key]
    if type(value) not in (int, float) or not math.isfinite(value):
        raise ValueError(f"{key} must be a finite number")
    if key in RANGES:
        low, high = RANGES[key]
        if not low <= value <= high:
            raise ValueError(f"{key} outside [{low}, {high}]")
    return float(value)


def flatten(source: str, raw: bytes, processed: str) -> dict:
    payload = json.loads(raw)
    if not isinstance(payload, dict) or not isinstance(payload.get("data"), dict):
        raise ValueError("missing or invalid data")
    data = payload["data"]
    location = payload.get("location")
    values = data.get("values")
    if not isinstance(location, dict) or not isinstance(values, dict):
        raise ValueError("location and data.values must be objects")
    name = location.get("name")
    if not isinstance(name, str) or not name.strip():
        raise ValueError("missing location.name")
    if location.get("type") is not None and not isinstance(location["type"], str):
        raise ValueError("invalid location.type")
    if not isinstance(data.get("time"), str):
        raise ValueError("missing data.time")
    event = utc_string(datetime.fromisoformat(data["time"]))
    return {
        "source_object": source,
        "event_time": event,
        "location_name": name.strip(),
        "location_lat": number(location, "lat") if location.get("lat") is not None else None,
        "location_lon": number(location, "lon") if location.get("lon") is not None else None,
        "location_type": location.get("type"),
        "ingested_at_utc": processed,
        **{f"weather_{key}": number(values, key) for key in RANGES},
    }


def make_csv(objects: Iterable[tuple[str, bytes]], processed_at: datetime) -> bytes:
    """Keep the first valid object per observation in source-name order."""
    processed = utc_string(processed_at)
    inputs = sorted((name, body) for name, body in objects if name.endswith(".json"))
    if not inputs:
        raise ValueError("No JSON files under source prefix")
    columns = [field["name"] for field in json.loads(SCHEMA.read_text(encoding="utf-8"))]
    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=columns)
    writer.writeheader()
    seen = set()
    invalid = duplicates = 0
    for source, raw in inputs:
        try:
            row = flatten(source, raw, processed)
            key = row["location_name"], row["event_time"]
            if key in seen:
                duplicates += 1
                continue
            writer.writerow(row)
            seen.add(key)
        except (ValueError, OverflowError) as error:
            logger.warning("Skipping %s (%s)", source, error)
            invalid += 1
    logger.info(
        "Inputs=%d invalid=%d duplicates=%d rows=%d", len(inputs), invalid, duplicates, len(seen)
    )
    if not seen:
        raise ValueError("No valid weather records remain")
    return output.getvalue().encode("utf-8")
