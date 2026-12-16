output "lake_bucket" {
  description = "Bucket holding the bronze and silver layers."
  value       = google_storage_bucket.lake.name
}

output "bronze_uri" {
  description = "Where the function writes raw API responses."
  value       = "gs://${google_storage_bucket.lake.name}/${local.bronze_prefix}"
}

output "silver_uri" {
  description = "Where the DAG writes validated CSV files."
  value       = "gs://${google_storage_bucket.lake.name}/${local.silver_prefix}"
}

output "gold_table" {
  description = "BigQuery table the DAG appends to."
  value       = "${var.project_id}.${google_bigquery_dataset.gold.dataset_id}.${google_bigquery_table.weather_realtime.table_id}"
}

output "api_key_secret" {
  description = "Secret Manager secret holding the tomorrow.io API key."
  value       = google_secret_manager_secret.tomorrow_api_key.secret_id
}

output "function_url" {
  description = "URL of the ingest function. Callers need an identity token and run.invoker."
  value       = google_cloudfunctions2_function.ingest.service_config[0].uri
}

output "scheduler_job" {
  description = "Cloud Scheduler job that calls the function."
  value       = google_cloud_scheduler_job.ingest.name
}

output "run_ingest_now" {
  description = "Runs the scheduler job once, without waiting for the schedule."
  value       = "gcloud scheduler jobs run ${google_cloud_scheduler_job.ingest.name} --location ${var.region} --project ${var.project_id}"
}

output "service_accounts" {
  description = "Service account of each service."
  value       = { for service, account in local.service_accounts : service => account.email }
}

output "region" {
  description = "Location used by the Airflow BigQuery load job."
  value       = var.region
}
