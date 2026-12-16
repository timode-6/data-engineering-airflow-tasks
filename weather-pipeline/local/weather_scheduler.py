"""POST once at each UTC ten-minute boundary while this process is running."""

import json
import logging
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime

INTERVAL = 600
URL = "http://ingest:8080/"


def next_tick(now: float) -> int:
    return (int(now) // INTERVAL + 1) * INTERVAL


def trigger(url: str = URL) -> None:
    request = urllib.request.Request(url, data=b"", method="POST")
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            result = json.load(response)
        written = result.get("written")
        if not written or result.get("failed"):
            logging.error("Ingestion returned no files or reported a failure")
            return
        logging.info("Ingestion succeeded: %s", written)
    except urllib.error.HTTPError as error:
        logging.error("Ingestion HTTP %s, check ingest logs", error.code)
        error.close()
    except (OSError, ValueError) as error:
        logging.error("Ingestion failed: %s", error)


def main() -> None:
    logging.Formatter.converter = time.gmtime
    logging.basicConfig(level=logging.INFO, format="%(asctime)s UTC %(levelname)s %(message)s")
    while True:
        target = next_tick(time.time())
        logging.info("Next invocation: %s", datetime.fromtimestamp(target, UTC).isoformat())
        while (remaining := target - time.time()) > 0:
            time.sleep(min(remaining, 30))
        trigger()


if __name__ == "__main__":
    main()
