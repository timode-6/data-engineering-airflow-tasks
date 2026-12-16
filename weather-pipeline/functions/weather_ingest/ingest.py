"""Fetch realtime weather from tomorrow.io and keep each raw response in bronze.

main.py only plugs in the real GCS client; everything here is plain Python,
so the tests need no Google libraries"""

from __future__ import annotations

import json
import re
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime

API_URL = "https://api.tomorrow.io/v4/weather/realtime"
BRONZE_PREFIX = "bronze/weather/realtime"
# The free plan allows 25 calls an hour; 3 cities every 10 minutes use 18.
MAX_LOCATIONS = 3

Fetch = Callable[[str, str], bytes]  # (location, api key) -> raw response body
Store = Callable[[str, bytes], None]  # (object name, raw body) -> None
StoreFactory = Callable[[str], Store]  # bucket name -> Store
Clock = Callable[[], datetime]


class ConfigError(ValueError):
    """The function's environment is missing something or is wrong."""


class UpstreamError(RuntimeError):
    """tomorrow.io didn't return weather."""


def log(severity: str, message: str, **fields: object) -> None:
    """One JSON line per event; Cloud Logging takes severity and message from it."""
    print(json.dumps({"severity": severity, "message": message, **fields}), flush=True)


def utc_now() -> datetime:
    return datetime.now(UTC)


def slug(location: str) -> str:
    """Folder name of a location: "New York" -> "new-york", "São Paulo" -> "sao-paulo"."""
    ascii_only = unicodedata.normalize("NFKD", location).encode("ascii", "ignore").decode()
    result = re.sub(r"[^a-z0-9]+", "-", ascii_only.lower()).strip("-")
    if not result:
        raise ConfigError(
            f"location {location!r} has no Latin letters or digits for its folder name"
        )
    return result


def parse_locations(raw: str) -> list[str]:
    """LOCATIONS="minsk, helsinki" -> ["minsk", "helsinki"].

    City names, not coordinates: only then does tomorrow.io return the
    location's name and type, which the gold table needs.
    """
    locations = [part.strip() for part in raw.split(",") if part.strip()]
    if not locations:
        raise ConfigError("LOCATIONS is empty")
    if len(locations) > MAX_LOCATIONS:
        raise ConfigError(
            f"the free plan's rate limit allows {MAX_LOCATIONS} locations, got {len(locations)}"
        )
    slugs = [slug(location) for location in locations]
    if len(set(slugs)) != len(slugs):
        raise ConfigError(f"two locations would share a folder: {slugs}")
    return locations


def object_name(location: str, fetched_at: datetime) -> str:
    """bronze/weather/realtime/<location>/YYYY/MM/DD/HH/<timestamp>.json, all in UTC."""
    if fetched_at.tzinfo is None:
        raise ValueError("fetched_at must be timezone-aware")
    utc = fetched_at.astimezone(UTC)
    return f"{BRONZE_PREFIX}/{slug(location)}/{utc:%Y/%m/%d/%H}/{utc:%Y%m%dT%H%M%SZ}.json"


def fetch_realtime(
    location: str, api_key: str, *, base_url: str = API_URL, timeout: float = 10.0
) -> bytes:
    """GET the current weather for one location and return the body untouched.

    tomorrow.io takes the key in the query string, so the URL is never logged
    or put into an error message.
    """
    query = urllib.parse.urlencode({"location": location, "units": "metric", "apikey": api_key})
    request = urllib.request.Request(f"{base_url}?{query}", headers={"Accept": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.read()
    except urllib.error.HTTPError as error:
        # Upstream error bodies may echo the request URL and its key.
        detail = "Too Many Calls" if error.code == 429 else "weather request failed"
        raise UpstreamError(
            f"tomorrow.io answered {error.code} for {location!r}: {detail}"
        ) from None
    except (urllib.error.URLError, TimeoutError) as error:
        reason = getattr(error, "reason", error)
        raise UpstreamError(f"tomorrow.io is unreachable for {location!r}: {reason}") from None


@dataclass
class RunResult:
    written: list[str] = field(default_factory=list)
    failed: dict[str, str] = field(default_factory=dict)


def run(
    locations: list[str],
    api_key: str,
    store: Store,
    *,
    fetch: Fetch = fetch_realtime,
    clock: Clock = utc_now,
) -> RunResult:
    """Fetch every location and store each body as is; one failure doesn't stop the rest."""
    result = RunResult()
    for location in locations:
        try:
            body = fetch(location, api_key)
            name = object_name(location, clock())
            store(name, body)
        except Exception as error:
            result.failed[location] = str(error)
            log("ERROR", "weather not stored", location=location, error=str(error))
        else:
            result.written.append(name)
            log("INFO", "raw response stored", location=location, object=name, bytes=len(body))
    return result


def handle(
    env: Mapping[str, str],
    store_for: StoreFactory,
    *,
    fetch: Fetch = fetch_realtime,
    clock: Clock = utc_now,
) -> tuple[dict, int]:
    """The function's answer: a JSON-ready summary and an HTTP status.

    502 when any location failed, so Cloud Scheduler records the run as failed.
    """
    try:
        bucket = env.get("BUCKET", "").strip()
        if not bucket:
            raise ConfigError("BUCKET is not set")
        api_key = env.get("TOMORROW_API_KEY", "").strip()
        if not api_key:
            raise ConfigError("TOMORROW_API_KEY is not set")
        locations = parse_locations(env.get("LOCATIONS", ""))
    except ConfigError as error:
        log("ERROR", "bad configuration", error=str(error))
        return {"error": str(error)}, 500

    result = run(locations, api_key, store_for(bucket), fetch=fetch, clock=clock)
    status = 502 if result.failed else 200
    return {"written": result.written, "failed": result.failed}, status
