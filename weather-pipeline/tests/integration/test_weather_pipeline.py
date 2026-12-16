"""Integration tests against disposable emulators on a private Docker network."""

import csv
import io
import json
import os
import time
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from urllib.error import URLError
from urllib.request import urlopen

import pytest

pytest.importorskip("testcontainers", reason="Install requirements-integration.txt")

START = datetime(2026, 12, 15, 13, tzinfo=UTC)
PREFIX = "bronze/weather/realtime/minsk/2026/12/15/12/"


def endpoint(container, port):
    return f"http://{container.get_container_host_ip()}:{container.get_exposed_port(port)}"


def wait_ready(url):
    deadline = time.monotonic() + 60
    while True:
        try:
            with urlopen(url, timeout=2) as response:
                json.load(response)
            return
        except (URLError, OSError, ValueError) as error:
            if time.monotonic() >= deadline:
                raise RuntimeError(f"Emulator did not become ready at {url}") from error
            time.sleep(0.5)


@pytest.fixture(scope="module")
def emulators():
    from google.api_core.client_options import ClientOptions
    from google.auth.credentials import AnonymousCredentials
    from google.cloud import bigquery, storage
    from testcontainers.core.container import DockerContainer
    from testcontainers.core.network import Network

    from weather_processing import airflow_local as tasks
    from weather_processing import local_gold

    gcs_image = os.getenv("TEST_GCS_IMAGE", "fsouza/fake-gcs-server:latest")
    bq_image = os.getenv("TEST_BQ_IMAGE", "ghcr.io/goccy/bigquery-emulator:latest")
    with Network() as network, pytest.MonkeyPatch.context() as patch:
        gcs = (
            DockerContainer(gcs_image)
            .with_network(network)
            .with_network_aliases("test-gcs")
            .with_exposed_ports(4443)
            .with_command(["-scheme", "http", "-port", "4443", "-backend", "memory"])
        )
        bq = (
            DockerContainer(bq_image)
            .with_network(network)
            .with_exposed_ports(9050)
            .with_env("STORAGE_EMULATOR_HOST", "http://test-gcs:4443")
            .with_command(["--project=weather-local", "--dataset=weather_gold"])
        )
        with gcs, bq:
            gcs_url = endpoint(gcs, 4443)
            bq_url = endpoint(bq, 9050)
            wait_ready(f"{gcs_url}/storage/v1/b?project=weather-local")
            wait_ready(f"{bq_url}/bigquery/v2/projects/weather-local/datasets")
            patch.setenv("STORAGE_EMULATOR_HOST", gcs_url)
            patch.setenv("GOOGLE_CLOUD_PROJECT", "weather-local")
            credentials = AnonymousCredentials()
            storage_client = storage.Client(
                project="weather-local",
                credentials=credentials,
                client_options=ClientOptions(api_endpoint=gcs_url),
            )
            client = bigquery.Client(
                project="weather-local",
                credentials=credentials,
                client_options=ClientOptions(api_endpoint=bq_url),
            )
            try:
                bucket = storage_client.create_bucket(tasks.BUCKET)
                # Redirect only the task helpers. All writes, loads and queries use real SDKs.
                patch.setattr(tasks, "local_bucket", lambda: bucket)
                patch.setattr(tasks, "bigquery", SimpleNamespace(Client=lambda **kwargs: client))
                yield bucket, client, tasks, local_gold.TABLE_ID
            finally:
                client.close()
                storage_client.close()


def observation(minute, humidity=95):
    return json.dumps(
        {
            "data": {
                "time": f"2026-12-15T12:{minute:02d}:00Z",
                "values": {
                    "humidity": humidity,
                    "temperature": -4.71,
                    "precipitationProbability": 0,
                    "cloudCover": 100,
                    "windSpeed": 0.9,
                },
            },
            "location": {
                "name": "Мінск, Беларусь",
                "lat": 53.9,
                "lon": 27.56,
                "type": "administrative",
            },
        },
        ensure_ascii=False,
    ).encode()


def test_ingest_silver_gold_and_replay(emulators):
    import ingest
    from weather_processing.local_silver import source_prefix

    bucket, client, tasks, table = emulators
    assert source_prefix(None, START) == PREFIX

    def store(name, body):
        bucket.blob(name).upload_from_string(
            body, content_type="application/json", if_generation_match=0
        )

    def add(minute, raw):
        fetched = START.replace(hour=12, minute=minute)
        result = ingest.run(["minsk"], "dummy", store, fetch=lambda *_: raw, clock=lambda: fetched)
        assert not result.failed
        (name,) = result.written
        assert name.startswith(PREFIX)
        assert bucket.blob(name).download_as_bytes() == raw
        return name

    first = add(10, observation(10))
    add(11, observation(10))
    add(12, observation(12, humidity=101))
    add(13, b"{")
    uri = tasks.write_hour(PREFIX, START)
    assert uri.startswith(f"gs://{bucket.name}/silver/weather/realtime/minsk/2026/12/15/12/")
    assert tasks.write_hour(PREFIX, START) == uri
    raw = bucket.blob(uri.removeprefix(f"gs://{bucket.name}/")).download_as_bytes()
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8")))
    rows = list(reader)
    assert len(rows) == 1
    assert rows[0]["location_name"] == "Мінск, Беларусь"
    assert rows[0]["source_object"] == f"gs://{bucket.name}/{first}"
    assert float(rows[0]["weather_precipitationProbability"]) == 0
    assert tasks.append_hour(uri) == 1
    assert reader.fieldnames == [field.name for field in client.get_table(table).schema]
    assert tasks.append_hour(uri) == 0

    # A second valid observation arrives after an earlier run processed the hour.
    add(20, observation(20, humidity=89))
    updated = tasks.write_hour(PREFIX, START + timedelta(minutes=1))
    assert tasks.append_hour(updated) == 1
    replay = tasks.write_hour(PREFIX, START + timedelta(minutes=2))
    assert tasks.append_hour(replay) == 0
    records = list(client.query(f"SELECT * FROM `{table}` ORDER BY event_time").result())
    assert [row["event_time"] for row in records] == [
        START.replace(hour=12, minute=10),
        START.replace(hour=12, minute=20),
    ]
    assert [row["weather_humidity"] for row in records] == [95, 89]
    assert all(row["location_name"] == "Мінск, Беларусь" for row in records)


@pytest.mark.parametrize("invalid", [False, True], ids=["empty", "all-invalid"])
def test_no_silver_for_invalid_batch(emulators, invalid):
    bucket, _, tasks, _ = emulators
    hour = 9 if invalid else 8
    prefix = f"bronze/weather/realtime/minsk/2026/12/15/{hour:02d}/"
    if invalid:
        bucket.blob(prefix + "invalid.json").upload_from_string(observation(1, humidity=150))
    with pytest.raises(ValueError, match="No valid" if invalid else "No JSON"):
        tasks.write_hour(prefix, START)
    assert not list(bucket.list_blobs(prefix=prefix.replace("bronze/", "silver/")))
