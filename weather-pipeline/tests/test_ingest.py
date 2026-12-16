import json
import threading
from datetime import UTC, datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlsplit

import pytest

import ingest
from ingest import (
    ConfigError,
    UpstreamError,
    fetch_realtime,
    handle,
    object_name,
    parse_locations,
    run,
    slug,
)

KEY = "secret-key-123"
NOW = datetime(2026, 11, 13, 15, 41, 5, tzinfo=UTC)
# Odd spacing on purpose: the body must be stored exactly as it came.
RAW = (
    b'{"data": {"time": "2026-11-13T15:41:00Z", "values": {"temperature": 3.1}},\n'
    b' "location": {"name": "Minsk, Belarus"}}  \n'
)


@pytest.mark.parametrize(
    ("location", "expected"),
    [
        ("minsk", "minsk"),
        ("  Helsinki ", "helsinki"),
        ("New York", "new-york"),
        ("São Paulo", "sao-paulo"),
        ("Frankfurt am Main", "frankfurt-am-main"),
    ],
)
def test_slug(location, expected):
    assert slug(location) == expected


def test_slug_needs_latin_letters_or_digits():
    with pytest.raises(ConfigError):
        slug("Минск")


def test_parse_locations_trims_and_skips_empty_parts():
    assert parse_locations(" minsk, Helsinki ,, ") == ["minsk", "Helsinki"]


@pytest.mark.parametrize(
    "raw",
    ["", " , ", "a,b,c,d", "Minsk, minsk", "New York, new-york"],
    ids=["empty", "only-commas", "over-rate-limit", "same-city", "same-folder"],
)
def test_parse_locations_rejects(raw):
    with pytest.raises(ConfigError):
        parse_locations(raw)


def test_object_name_partitions_by_utc_hour():
    minsk_time = NOW.astimezone(timezone(timedelta(hours=3)))  # 18:41 in Minsk
    assert object_name("Minsk", minsk_time) == (
        "bronze/weather/realtime/minsk/2026/11/13/15/20261113T154105Z.json"
    )


def test_object_name_rejects_naive_time():
    with pytest.raises(ValueError):
        object_name("minsk", datetime(2026, 11, 13, 15, 41, 5))


def test_run_stores_the_body_byte_for_byte():
    stored = {}
    result = run(["Minsk"], KEY, stored.__setitem__, fetch=lambda loc, key: RAW, clock=lambda: NOW)

    name = "bronze/weather/realtime/minsk/2026/11/13/15/20261113T154105Z.json"
    assert result.written == [name]
    assert result.failed == {}
    assert stored == {name: RAW}


def test_run_passes_location_and_key_to_fetch():
    calls = []

    def fetch(location, api_key):
        calls.append((location, api_key))
        return RAW

    run(["minsk", "helsinki"], KEY, lambda name, body: None, fetch=fetch, clock=lambda: NOW)
    assert calls == [("minsk", KEY), ("helsinki", KEY)]


def test_run_goes_on_after_a_failure(capsys):
    def fetch(location, api_key):
        if location == "minsk":
            raise UpstreamError("tomorrow.io answered 429 for 'minsk'")
        return RAW

    stored = {}
    result = run(["minsk", "helsinki"], KEY, stored.__setitem__, fetch=fetch, clock=lambda: NOW)

    assert list(stored) == ["bronze/weather/realtime/helsinki/2026/11/13/15/20261113T154105Z.json"]
    assert result.failed == {"minsk": "tomorrow.io answered 429 for 'minsk'"}
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [(e["severity"], e["location"]) for e in events] == [
        ("ERROR", "minsk"),
        ("INFO", "helsinki"),
    ]


def test_run_reports_storage_errors():
    def store(name, body):
        raise RuntimeError("412 precondition failed")

    result = run(["minsk"], KEY, store, fetch=lambda loc, key: RAW, clock=lambda: NOW)
    assert result.written == []
    assert result.failed == {"minsk": "412 precondition failed"}


# fetch_realtime against a local stand-in for tomorrow.io


@pytest.fixture
def api(monkeypatch):
    """Answers like tomorrow.io would; records every request it gets."""
    monkeypatch.setenv("no_proxy", "127.0.0.1,localhost")
    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")
    state = {"status": 200, "body": RAW, "requests": []}

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            state["requests"].append(self.path)
            self.send_response(state["status"])
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(state["body"])

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    state["url"] = f"http://127.0.0.1:{server.server_port}/v4/weather/realtime"
    yield state
    server.shutdown()
    server.server_close()


def test_fetch_realtime_asks_for_metric_units(api):
    body = fetch_realtime("New York", KEY, base_url=api["url"])

    assert body == RAW
    (path,) = api["requests"]
    query = parse_qs(urlsplit(path).query)
    assert query == {"location": ["New York"], "units": ["metric"], "apikey": [KEY]}


def test_fetch_realtime_error_names_the_status_but_not_the_key(api):
    api["status"] = 429
    api["body"] = json.dumps({"code": 429001, "url": f"?apikey={KEY}"}).encode()

    with pytest.raises(UpstreamError) as caught:
        fetch_realtime("minsk", KEY, base_url=api["url"])

    message = str(caught.value)
    assert "429" in message and "Too Many Calls" in message and "minsk" in message
    assert KEY not in message


def test_fetch_realtime_unreachable(monkeypatch):
    monkeypatch.setenv("no_proxy", "127.0.0.1,localhost")
    with HTTPServer(("127.0.0.1", 0), BaseHTTPRequestHandler) as server:
        closed_port = server.server_port  # free again once the server is closed
    with pytest.raises(UpstreamError, match="unreachable"):
        fetch_realtime("minsk", KEY, base_url=f"http://127.0.0.1:{closed_port}/", timeout=2)


# handle: what the HTTP function answers

ENV = {"BUCKET": "lake", "TOMORROW_API_KEY": f"  {KEY}\n", "LOCATIONS": "minsk"}


@pytest.mark.parametrize("missing", ["BUCKET", "TOMORROW_API_KEY", "LOCATIONS"])
def test_handle_rejects_incomplete_config(missing, capsys):
    env = {name: value for name, value in ENV.items() if name != missing}

    body, status = handle(env, lambda bucket: pytest.fail("must not store"))

    assert status == 500
    assert missing in body["error"]
    assert KEY not in capsys.readouterr().out


def test_handle_strips_the_key_and_uses_the_bucket():
    stores = {}
    seen_keys = []

    def store_for(bucket):
        stores[bucket] = {}
        return stores[bucket].__setitem__

    def fetch(location, api_key):
        seen_keys.append(api_key)
        return RAW

    body, status = handle(ENV, store_for, fetch=fetch, clock=lambda: NOW)

    assert status == 200
    assert body == {
        "written": ["bronze/weather/realtime/minsk/2026/11/13/15/20261113T154105Z.json"],
        "failed": {},
    }
    assert list(stores) == ["lake"]
    assert seen_keys == [KEY]


def test_handle_answers_502_when_a_location_fails():
    def fetch(location, api_key):
        raise UpstreamError("tomorrow.io answered 503 for 'minsk'")

    body, status = handle(ENV, lambda bucket: lambda n, b: None, fetch=fetch, clock=lambda: NOW)

    assert status == 502
    assert body == {"written": [], "failed": {"minsk": "tomorrow.io answered 503 for 'minsk'"}}


def test_log_lines_are_json_with_severity(capsys):
    ingest.log("INFO", "hello", location="minsk")
    assert json.loads(capsys.readouterr().out) == {
        "severity": "INFO",
        "message": "hello",
        "location": "minsk",
    }
