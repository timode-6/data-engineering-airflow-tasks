"""load a silver csv from local GCS into the bigquery emulator"""

import argparse
import hashlib
import logging
from pathlib import Path

from google.api_core.client_options import ClientOptions
from google.api_core.exceptions import NotFound
from google.auth.credentials import AnonymousCredentials
from google.cloud import bigquery

PROJECT = "weather-local"
DATASET = "weather_gold"
TABLE = "weather_realtime"
TABLE_ID = f"{PROJECT}.{DATASET}.{TABLE}"

ENDPOINT = "http://127.0.0.1:9050"

SCHEMA_PATH = Path(__file__).resolve().parents[1] / "schemas" / "weather_realtime.json"

logger = logging.getLogger(__name__)


def create_client() -> bigquery.Client:
    return bigquery.Client(
        project=PROJECT,
        credentials=AnonymousCredentials(),
        client_options=ClientOptions(api_endpoint=ENDPOINT),
    )


def ensure_table(client: bigquery.Client) -> None:
    schema = client.schema_from_json(str(SCHEMA_PATH))

    table = bigquery.Table(TABLE_ID, schema=schema)

    client.create_table(table, exists_ok=True)

    logger.info("Gold table ready: %s", TABLE_ID)


def load_csv(client: bigquery.Client, source_uri: str) -> None:
    schema = client.schema_from_json(str(SCHEMA_PATH))

    config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.CSV,
        skip_leading_rows=1,
        schema=schema,
        autodetect=False,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        create_disposition=bigquery.CreateDisposition.CREATE_NEVER,
    )

    # Normalize skipLeadingRows for the local BigQuery emulator.
    resource = config.to_api_repr()
    resource["load"]["skipLeadingRows"] = 1
    config = bigquery.LoadJobConfig.from_api_repr(resource)

    digest = hashlib.sha256(source_uri.encode()).hexdigest()
    job_id = f"weather_load_{digest}"

    try:
        job = client.get_job(job_id)
        logger.info("Found existing load job: %s", job_id)
    except NotFound:
        job = client.load_table_from_uri(
            source_uri,
            TABLE_ID,
            job_config=config,
            job_id=job_id,
        )

    job.result()

    logger.info("Load completed: %s", job.job_id)


def verify_table(client: bigquery.Client) -> None:
    query = f"""
        SELECT
            event_time,
            location_name,
            weather_temperature,
            weather_humidity,
            weather_windSpeed
        FROM `{TABLE_ID}`
        ORDER BY event_time DESC
        LIMIT 10
    """

    for row in client.query(query).result():
        print(dict(row.items()))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-uri", required=True)
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(levelname)s %(message)s",
    )

    client = create_client()

    ensure_table(client)
    load_csv(client, args.source_uri)
    verify_table(client)


if __name__ == "__main__":
    main()
