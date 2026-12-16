"""Run the Silver step against the local fake-gcs-server only."""

import argparse
import logging
import re
from datetime import UTC, datetime, timedelta

from weather_processing.silver import make_csv

BRONZE = "bronze/weather/realtime/"
ENDPOINT = "http://127.0.0.1:4443"


def source_prefix(path: str | None, now: datetime) -> str:
    if not path:
        return f"{BRONZE}minsk/{now.astimezone(UTC) - timedelta(hours=1):%Y/%m/%d/%H}/"
    path = path.rstrip("/") + "/"
    match = re.fullmatch(BRONZE + r"[a-z0-9-]+/(\d{4}/\d{2}/\d{2}/\d{2})/", path)
    if not match:
        raise ValueError("Expected bronze/weather/realtime/<location>/YYYY/MM/DD/HH/")
    datetime.strptime(match[1], "%Y/%m/%d/%H")
    return path


def silver_key(prefix: str, now: datetime) -> str:
    partition = prefix.removeprefix("bronze/")
    return f"silver/{partition}{now.astimezone(UTC):%Y%m%dT%H%M%S%fZ}.csv"


def process_hour(bucket, path: str | None, now: datetime) -> str:
    prefix = source_prefix(path, now)
    logging.info("Reading gs://%s/%s", bucket.name, prefix)
    objects = (
        (f"gs://{bucket.name}/{blob.name}", blob.download_as_bytes())
        for blob in bucket.list_blobs(prefix=prefix)
        if blob.name.endswith(".json")
    )
    body = make_csv(objects, now)
    destination = silver_key(prefix, now)
    blob = bucket.blob(destination)
    blob.upload_from_string(body, content_type="text/csv", if_generation_match=0)
    if blob.download_as_bytes() != body:
        raise RuntimeError("Uploaded CSV failed read-back verification")
    logging.info("Verified %s (%d CSV bytes)", destination, len(body))
    return f"gs://{bucket.name}/{destination}"


def main():
    from google.auth.credentials import AnonymousCredentials
    from google.cloud import storage

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-path", help="Bronze hour prefix, default previous UTC hour")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    client = storage.Client(
        project="weather-local",
        credentials=AnonymousCredentials(),
        client_options={"api_endpoint": ENDPOINT},
    )
    uri = process_hour(client.bucket("weather-local-lake"), args.source_path, datetime.now(UTC))
    print("Verified", uri)


if __name__ == "__main__":
    main()
