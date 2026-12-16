"""Ensure the Compose emulator has its bucket, including on an empty volume."""

import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


def initialize():
    request = Request(
        "http://gcs:4443/storage/v1/b?project=weather-local",
        data=b'{"name":"weather-local-lake"}',
        headers={"Content-Type": "application/json"},
    )
    for attempt in range(30):
        try:
            with urlopen(request, timeout=3):
                print("Created weather-local-lake")
                return
        except HTTPError as error:
            if error.code == 409:
                print("weather-local-lake already exists")
                return
            if error.code < 500 or attempt == 29:
                raise
        except (URLError, TimeoutError):
            if attempt == 29:
                raise
        time.sleep(1)


if __name__ == "__main__":
    initialize()
