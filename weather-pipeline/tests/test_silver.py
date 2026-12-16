import csv
import io
import json
import unittest
from contextlib import redirect_stdout
from datetime import UTC, datetime
from unittest.mock import Mock

from weather_processing.local_silver import process_hour, source_prefix
from weather_processing.silver import RANGES, make_csv

NOW = datetime(2026, 12, 15, 12, 5, tzinfo=UTC)
PREFIX = "bronze/weather/realtime/minsk/2026/12/15/11/"
NAME = PREFIX + "20261215T115725Z.json"
RAW = """{
    "data": {"time": "2026-12-15T11:57:00Z", "values": {
        "altimeterSetting": 1021.54, "cloudBase": 0.03, "cloudCeiling": 0.1,
        "cloudCover": 100, "dewPoint": -5.4, "freezingRainIntensity": 0,
        "humidity": 95, "pressureSeaLevel": 1023.75, "pressureSurfaceLevel": 995.25,
        "rainIntensity": 0, "sleetIntensity": 0, "snowIntensity": 0,
        "temperature": -4.71, "temperatureApparent": -4.7, "uvHealthConcern": 0,
        "uvIndex": 0, "visibility": 0.9, "weatherCode": 2000, "windDirection": 175,
        "windGust": 2.4, "windSpeed": 0.9, "precipitationProbability": 0
    }},
    "location": {"lat": 53.90247344970703, "lon": 27.56182289123535,
                 "name": "Мінск, Беларусь", "type": "administrative"}
}""".encode()


def rows(objects):
    return list(csv.DictReader(io.StringIO(make_csv(objects, NOW).decode())))


class SilverTests(unittest.TestCase):
    def test_minsk(self):
        (row,) = rows([(NAME, RAW)])
        self.assertEqual(
            list(row.values()),
            [
                NAME,
                "2026-12-15T11:57:00Z",
                "Мінск, Беларусь",
                "53.90247344970703",
                "27.56182289123535",
                "administrative",
                "2026-12-15T12:05:00Z",
                "-4.71",
                "95.0",
                "0.9",
                "100.0",
                "0.0",
            ],
        )

    def test_deduplicate_after_validation(self):
        equivalent = RAW.replace(b"11:57:00Z", b"14:57:00+03:00")
        with self.assertLogs("weather_processing.silver", level="WARNING"):
            result = rows([("c.json", equivalent), ("a.json", b"{"), ("b.json", RAW)])
        self.assertEqual([row["source_object"] for row in result], ["b.json"])

    def test_empty(self):
        with self.assertRaisesRegex(ValueError, "No JSON"):
            make_csv([("hello.txt", b"hi")], NOW)

    def test_absent_optional_fields(self):
        raw = b'{"data":{"time":"2026-12-15T11:57:00Z","values":{}},"location":{"name":"M"}}'
        (row,) = rows([(NAME, raw)])
        self.assertEqual(row["weather_temperature"], "")
        self.assertEqual(row["location_lat"], "")

    def test_invalid_structure(self):
        for raw in (
            b"{}",
            b"[]",
            b"{",
            RAW.replace(b'"values"', b'"missing"'),
            RAW.replace(b'"location"', b'"missing"'),
            RAW.replace(b'"name"', b'"other"'),
            RAW.replace(b"11:57:00Z", b"11:57:00"),
            RAW.replace(b'"time"', b'"x"'),
        ):
            with self.subTest(raw=raw), self.assertLogs(level="WARNING"):
                with self.assertRaisesRegex(ValueError, "No valid"):
                    make_csv([(NAME, raw)], NOW)

    def test_metric_boundaries_and_types(self):
        for field, (low, high) in RANGES.items():
            payload = json.loads(RAW)
            for value in (low, high, low - 1, high + 1, True, None, "1", float("inf"), []):
                payload["data"]["values"][field] = value
                inputs = [(NAME, json.dumps(payload).encode())]
                with self.subTest(field=field, value=value):
                    if type(value) is int and low <= value <= high:
                        self.assertEqual(len(rows(inputs)), 1)
                    else:
                        with self.assertLogs(level="WARNING"), self.assertRaises(ValueError):
                            make_csv(inputs, NOW)

    def test_previous_hour(self):
        midnight = datetime(2027, 1, 1, 0, 3, tzinfo=UTC)
        self.assertEqual(
            source_prefix(None, midnight), "bronze/weather/realtime/minsk/2026/12/31/23/"
        )
        self.assertEqual(source_prefix(None, NOW), PREFIX)

    def test_storage_round_trip(self):
        bucket = Mock()
        bucket.name = "weather-local-lake"
        blob = Mock()
        blob.name = NAME
        blob.download_as_bytes.return_value = RAW
        bucket.list_blobs.return_value = [blob]
        target = bucket.blob.return_value
        target.download_as_bytes.side_effect = lambda: target.upload_from_string.call_args.args[0]
        with redirect_stdout(io.StringIO()):
            uri = process_hour(bucket, PREFIX, NOW)
        bucket.list_blobs.assert_called_once_with(prefix=PREFIX)
        self.assertEqual(
            uri,
            "gs://weather-local-lake/silver/weather/realtime/minsk/"
            "2026/12/15/11/20261215T120500000000Z.csv",
        )
        self.assertIn(f"gs://weather-local-lake/{NAME}".encode(), target.download_as_bytes())
        self.assertEqual(target.upload_from_string.call_args.kwargs["if_generation_match"], 0)
