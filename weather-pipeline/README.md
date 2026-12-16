# Weather pipeline on GCP

Realtime weather from [tomorrow.io](https://docs.tomorrow.io/) goes through a
small medallion pipeline on Google Cloud. Terraform provisions everything.

```
tomorrow.io realtime API
  │  Cloud Scheduler, every 10 minutes
  ▼
Cloud Run function (gen2), API key from Secret Manager
  │  the raw response, as is
  ▼
GCS    bronze/weather/realtime/<location>/YYYY/MM/DD/HH/<timestamp>.json
  │  local Airflow DAG weather_silver_processing: the previous UTC hour,
  │  flattened, validated, deduplicated
  ▼
GCS    silver/weather/realtime/<location>/YYYY/MM/DD/HH/<run_ts>.csv
  │  BigQuery load job, append
  ▼
BigQuery   weather_gold.weather_realtime
```

Each service has its own service account with only the permissions it uses.
Local Airflow has no key file: it signs in as you and impersonates its account.

## Local demo with Docker Compose

Run from the repository root in fish with Docker Compose v2 or newer. The local run
uses an actual Tomorrow.io key, a Cloud Storage emulator and a BigQuery emulator.
Testcontainers uses fixtures and needs no API key. Both emulators use the upstream
latest tags from the tested environment. Record image digests when reproducing the run.

```fish
function dcweather
    docker compose -f compose.yaml -f compose.airflow.yaml -f compose.ingest.yaml $argv
end
read -sx TOMORROW_API_KEY
dcweather config --quiet
dcweather up -d --build
dcweather ps -a
dcweather logs --tail=20 init-lake weather-scheduler ingest
```

The one-shot init-lake service creates weather-local-lake and exits successfully
when the bucket already exists. The scheduler calls the function at minutes 00,
10, 20, 30, 40 and 50 UTC while the host is awake. For an immediate test run
`curl -fsS -X POST http://127.0.0.1:8082/` and copy the returned folder through HH/.
The API key is supplied through the local shell or a gitignored .env. Keep Compose
configuration dumps containing expanded environment variables private.

Open http://127.0.0.1:8081 and sign in as admin. Read the local generated password
with `dcweather exec airflow cat /opt/airflow/weather-passwords.json`.
Once the DAG is visible, substitute the actual folder for the example below.

```fish
dcweather exec airflow airflow dags list-import-errors
dcweather exec airflow airflow dags trigger weather_silver_processing --conf '{"source_path":"bronze/weather/realtime/minsk/2026/12/15/13/"}'
dcweather exec airflow airflow dags list-runs weather_silver_processing
```

Omit --conf to process the previous completed UTC hour. Empty input and all-invalid
batches fail. A run writes one CSV. Rows are ordered by source name and the first
valid observation for each location and normalized UTC time wins. Missing metrics
are allowed. Explicit nulls, strings, booleans and nonfinite metrics are rejected.
The local loader skips keys already in Gold and stages only missing observations
for mixed replays. It scans the small emulator table and assumes one active writer.

```fish
curl -fsS 'http://localhost:4443/storage/v1/b/weather-local-lake/o?prefix=silver/'
curl -fsS http://localhost:9050/bigquery/v2/projects/weather-local/queries -H 'Content-Type: application/json' -d '{"query":"SELECT source_object, event_time, location_name, ingested_at_utc FROM weather_gold.weather_realtime ORDER BY event_time","useLegacySql":false}'
dcweather stop
```

Named volumes retain the lake, SQLite-backed BigQuery and Airflow metadata.
When updating an existing checkout, keep the same Compose project name and volumes.
The cleanup command above stops local ingestion. Use `dcweather down` to remove containers
while keeping volumes.

## Deploy to a dedicated GCP project

You need a Google Cloud project with billing, the
[gcloud CLI](https://cloud.google.com/sdk/docs/install),
[Terraform](https://developer.hashicorp.com/terraform/install) 1.11 or newer
and an API key from [app.tomorrow.io](https://app.tomorrow.io/development/keys).

```
gcloud auth login
gcloud auth application-default login     # credentials Terraform uses
gcloud auth application-default set-quota-project <project-id>

cd terraform
cp terraform.tfvars.example terraform.tfvars   # set project_id, owner, your account
terraform init
```

The API key goes in only as an environment variable. Terraform sends it to
Secret Manager as a write-only value, so it's in no file and not in the state.
Every `plan` and `apply` needs it set:

```
read -s TF_VAR_tomorrow_api_key && export TF_VAR_tomorrow_api_key   # bash
read -sx TF_VAR_tomorrow_api_key                                    # fish

terraform fmt -check
terraform validate
terraform plan
terraform apply
cd ..
```

If the first `apply` fails right after enabling the APIs, wait a minute and
run it again: new APIs take a moment to become usable. Building the function
takes another two or three minutes.

To change the key, set the new one and raise `api_key_version` in
`terraform.tfvars`.

## What Terraform creates

| Resource | Name (env dev) | Notes |
| --- | --- | --- |
| Bucket | `<project-id>-weather-dev-lake` | bronze/ and silver/ prefixes; bronze moves to Nearline after 30 days |
| Bucket | `<project-id>-weather-dev-sources` | zipped function source, one object per code version |
| Secret | `weather-dev-tomorrow-api-key` | the key arrives write-only, never stored in the state |
| Artifact Registry | `weather-dev-functions` | the function's images |
| Function | `weather-dev-ingest` | Cloud Run function (gen2), Python 3.13, 256 MB, at most one instance |
| Scheduler job | `weather-dev-ingest` | every 10 minutes (UTC), calls the function with an OIDC token |
| BigQuery table | `weather_gold.weather_realtime` | partitioned by day of `event_time`, clustered by `location_name` |
| Service account | `weather-dev-ingest` | the function's identity: creates objects under bronze/ only, reads the API key |
| Service account | `weather-dev-build` | builds the function: reads its source, pushes to its repository, writes build logs |
| Service account | `weather-dev-scheduler` | may only invoke the function |
| Service account | `weather-dev-airflow` | reads the lake, creates objects under silver/ only, appends to the gold table, runs load jobs |

The function accepts only requests with an identity token from an account that
has `run.invoker` on it: the scheduler's, or a project owner's for testing.
The buckets, dataset and table are protected from deletion while `protect_data`
is true.

## Cloud Airflow on Linux

Run the following fish commands from the repository root after applying Terraform.
Configure airflow_impersonators with the ADC user before deployment. Cloud Compose
uses its own project and mounts the local ADC file read-only for impersonation.

```fish
set -gx WEATHER_UID (id -u)
set -gx WEATHER_ADC "$HOME/.config/gcloud/application_default_credentials.json"
set -gx WEATHER_REGION (terraform -chdir=terraform output -raw region)
set -gx WEATHER_BUCKET (terraform -chdir=terraform output -raw lake_bucket)
set -gx WEATHER_TABLE (terraform -chdir=terraform output -raw gold_table)
set -gx WEATHER_ACCOUNT (terraform -chdir=terraform output -json service_accounts | python -c 'import json,sys; print(json.load(sys.stdin)["airflow"])')
docker compose -f compose.gcp.yaml up -d --build
docker compose -f compose.gcp.yaml exec airflow airflow dags list-import-errors
docker compose -f compose.gcp.yaml exec airflow cat /opt/airflow/weather-passwords.json
```

Trigger the same manual DAG at http://127.0.0.1:8083 after Bronze has an object.
Each run targets one location. WEATHER_LOCATION defaults to minsk and accepts the
folder slug. For other cities specify a full Bronze hour prefix. GCSHook and
BigQueryInsertJobOperator use the Airflow service account. The load uses the
existing Terraform schema and WRITE_APPEND. Each new manual cloud run gets a new
CSV URI and may append observations seen in an earlier run. Check the original
job before replaying a completed hour. Within a run, the same source URI gives
a stable job ID. A previously completed job can cause Airflow to report a conflict.

## Check the function

Run the scheduler job once instead of waiting up to 10 minutes
(`terraform output run_ingest_now` prints this command for your project),
then look at the new file and the function's logs:

```
gcloud scheduler jobs run weather-dev-ingest --location europe-west1
gcloud storage ls --recursive $(terraform -chdir=terraform output -raw bronze_uri)
gcloud logging read 'resource.type="cloud_run_revision" AND resource.labels.service_name="weather-dev-ingest"' --limit 10
```

Calling it directly, as a project owner:

```
curl -X POST -H "Authorization: Bearer $(gcloud auth print-identity-token)" $(terraform -chdir=terraform output -raw function_url)
```

## Ingest function

`functions/weather_ingest` fetches the current weather for each city in
`LOCATIONS` (metric units) and stores tomorrow.io's response byte for byte as
`bronze/weather/realtime/<city>/YYYY/MM/DD/HH/<YYYYMMDDTHHMMSSZ>.json`, by fetch
time in UTC. It never overwrites a file. If any city fails, it answers 502, so
Cloud Scheduler records the run as failed.

| Variable | Meaning |
| --- | --- |
| `BUCKET` | the lake bucket |
| `LOCATIONS` | up to 3 city names, comma-separated, e.g. `minsk`. Names, not coordinates: only then does the response include the location's name and type |
| `TOMORROW_API_KEY` | comes from Secret Manager once deployed |

## Tests

```fish
python -m venv .venv
source .venv/bin/activate.fish
python -m pip install -r requirements-integration.txt
python -m pytest -q
ruff check .
ruff format --check .
```

For unit tests alone install requirements-dev.txt and run
`python -m pytest tests/test_ingest.py tests/test_silver.py`. Integration tests use
Docker, isolated ports, disposable storage and no real API calls. They exercise
the processing helpers. Check the DAG itself in Airflow. See LOCAL_EVIDENCE.md
for results recorded before the consolidation changes.

## Cloud cleanup

Save the scheduler and function logs, Bronze and Silver object listings, successful
Airflow graph, and query results first. Stop the cloud Airflow project using
`docker compose -f compose.gcp.yaml down`. Check the dedicated project ID, set
protect_data to false in terraform.tfvars, review and apply the change, then review
the destruction plan. The API key environment variable must still be available.

```fish
terraform -chdir=terraform apply
terraform -chdir=terraform plan -destroy
terraform -chdir=terraform destroy
```

Check for residual resources including service-created build buckets. Terraform
leaves enabled APIs in place. Disable billing on the dedicated trial project and
close a dedicated trial billing account only when authorized and no other projects
depend on it.
