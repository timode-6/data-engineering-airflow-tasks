"""HTTP entry point of the Cloud Run function; Cloud Scheduler calls it every 10 minutes."""

import functools
import json
import os

import functions_framework
from google.cloud import storage

from ingest import Store, handle


@functools.cache
def _bucket(name: str) -> storage.Bucket:
    # One client per instance, reused by later requests. bucket() makes no API
    # call, so the function's account needs no permission on the bucket itself.
    return storage.Client().bucket(name)


def _store_in(bucket_name: str) -> Store:
    bucket = _bucket(bucket_name)

    def store(name: str, body: bytes) -> None:
        # if_generation_match=0: create only. A raw file is never overwritten,
        # and creating is all the function's account is allowed to do.
        bucket.blob(name).upload_from_string(
            body, content_type="application/json", if_generation_match=0
        )

    return store


@functions_framework.http
def ingest_weather(request):
    body, status = handle(os.environ, _store_in)
    return json.dumps(body), status, {"Content-Type": "application/json"}
