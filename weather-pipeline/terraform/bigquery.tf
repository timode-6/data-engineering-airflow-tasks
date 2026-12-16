resource "google_bigquery_dataset" "gold" {
  dataset_id                 = var.dataset_id
  location                   = var.region # load jobs need the bucket and the dataset in one location
  description                = "Gold layer of the weather pipeline."
  delete_contents_on_destroy = !var.protect_data

  depends_on = [google_project_service.enabled]
}

resource "google_bigquery_table" "weather_realtime" {
  dataset_id          = google_bigquery_dataset.gold.dataset_id
  table_id            = var.table_id
  description         = "Validated realtime weather from tomorrow.io, appended by the weather_silver_processing DAG."
  deletion_protection = var.protect_data

  # The silver CSV has the same columns in the same order.
  schema = file("${path.module}/../schemas/weather_realtime.json")

  time_partitioning {
    type  = "DAY"
    field = "event_time"
  }

  clustering = ["location_name"]
}

# Airflow appends to this one table...
resource "google_bigquery_table_iam_member" "airflow_edits_gold" {
  project    = google_bigquery_table.weather_realtime.project
  dataset_id = google_bigquery_table.weather_realtime.dataset_id
  table_id   = google_bigquery_table.weather_realtime.table_id
  role       = "roles/bigquery.dataEditor"
  member     = google_service_account.airflow.member
}

# ...through load jobs, which are created at project level.
resource "google_project_iam_member" "airflow_runs_jobs" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = google_service_account.airflow.member
}
