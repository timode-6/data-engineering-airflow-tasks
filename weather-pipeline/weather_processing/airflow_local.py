"""Airflow task helpers for the local Compose network only."""

import csv
import hashlib
import io
import logging
from datetime import UTC, datetime

from google.api_core.client_options import ClientOptions
from google.auth.credentials import AnonymousCredentials
from google.cloud import bigquery, storage

from weather_processing import local_gold
from weather_processing.local_silver import process_hour, silver_key

BUCKET = "weather-local-lake"
PROJECT = "weather-local"
LOG = logging.getLogger(__name__)


def local_bucket():
    client = storage.Client(
        project=PROJECT,
        credentials=AnonymousCredentials(),
        client_options=ClientOptions(api_endpoint="http://gcs:4443"),
    )
    return client.bucket(BUCKET)


def write_hour(prefix: str, started: datetime) -> str:
    bucket = local_bucket()
    key = silver_key(prefix, started)
    if bucket.blob(key).exists():
        LOG.info("Reusing this run's Silver object %s", key)
        return f"gs://{BUCKET}/{key}"
    return process_hour(bucket, prefix, started)


def gold_keys(client, wanted):
    # This local demo has a small table. A cloud implementation should filter by partition.
    query = f"SELECT location_name, event_time FROM `{local_gold.TABLE_ID}`"
    found = set()
    for row in client.query(query).result():
        key = (row["location_name"], row["event_time"].astimezone(UTC))
        if key in wanted:
            if key in found:
                raise ValueError(f"Duplicate observation already in Gold: {key}")
            found.add(key)
    return found


def append_hour(uri: str) -> int:
    if not uri.startswith(f"gs://{BUCKET}/silver/"):
        raise ValueError("Expected a local Silver URI")
    key = uri.removeprefix(f"gs://{BUCKET}/")
    body = local_bucket().blob(key).download_as_bytes().decode("utf-8")
    rows = list(csv.DictReader(io.StringIO(body, newline="")))
    wanted = {
        (row["location_name"], datetime.fromisoformat(row["event_time"]).astimezone(UTC))
        for row in rows
    }
    if not wanted or len(wanted) != len(rows):
        raise ValueError("Silver CSV is empty or contains duplicate observations")
    client = bigquery.Client(
        project=PROJECT,
        credentials=AnonymousCredentials(),
        client_options=ClientOptions(api_endpoint="http://bigquery:9050"),
    )
    local_gold.ensure_table(client)
    existing = gold_keys(client, wanted)
    if existing == wanted:
        LOG.info("All %d observations already in Gold, appended 0", len(wanted))
        return 0
    # The full partition stays in Silver. Stage only missing rows for a mixed replay.
    pending = wanted - existing
    staged = None
    if existing:
        buffer = io.StringIO(newline="")
        writer = csv.DictWriter(buffer, fieldnames=list(rows[0]))
        writer.writeheader()
        for row in rows:
            event = datetime.fromisoformat(row["event_time"]).astimezone(UTC)
            if (row["location_name"], event) in pending:
                writer.writerow(row)
        content = buffer.getvalue().encode("utf-8")
        digest = hashlib.sha256(content).hexdigest()
        staged = local_bucket().blob(f"_local/gold-loads/{digest}.csv")
        if not staged.exists():
            staged.upload_from_string(content, content_type="text/csv", if_generation_match=0)
        if staged.download_as_bytes() != content:
            raise ValueError("Staging file mismatch")
        LOG.info("Staged %d new observations, skipped %d", len(pending), len(existing))
        local_gold.load_csv(client, f"gs://{BUCKET}/{staged.name}")
    else:
        local_gold.load_csv(client, uri)
    if gold_keys(client, wanted) != wanted:
        raise RuntimeError("Gold verification failed after load")
    if staged is not None:
        staged.delete()
    LOG.info("Verified %d observations, appended %d from %s", len(wanted), len(pending), uri)
    return len(pending)
