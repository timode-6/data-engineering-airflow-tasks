# One lake bucket; the layers are prefixes, as the task's paths are:
#   bronze/weather/realtime/<location>/YYYY/MM/DD/HH/<timestamp>.json
#   silver/weather/realtime/<location>/YYYY/MM/DD/HH/<run_ts>.csv
resource "google_storage_bucket" "lake" {
  name                        = local.lake_bucket
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true # IAM only, no object ACLs; needed for IAM conditions
  public_access_prevention    = "enforced"
  force_destroy               = !var.protect_data

  # The DAG reads only the last hour, so raw files go to a cheaper class after a month.
  lifecycle_rule {
    condition {
      age            = 30
      matches_prefix = [local.bronze_prefix]
    }
    action {
      type          = "SetStorageClass"
      storage_class = "NEARLINE"
    }
  }

  depends_on = [google_project_service.enabled]
}

# The function may only add new objects, and only under bronze/.
resource "google_storage_bucket_iam_member" "ingest_creates_bronze" {
  bucket = google_storage_bucket.lake.name
  role   = "roles/storage.objectCreator"
  member = google_service_account.ingest.member

  condition {
    title       = "bronze-only"
    description = "New objects under ${local.bronze_prefix}"
    expression  = "resource.name.startsWith(\"projects/_/buckets/${google_storage_bucket.lake.name}/objects/${local.bronze_prefix}\")"
  }
}

# Airflow reads both layers: bronze to process it, silver for the BigQuery load job.
resource "google_storage_bucket_iam_member" "airflow_reads_lake" {
  bucket = google_storage_bucket.lake.name
  role   = "roles/storage.objectViewer"
  member = google_service_account.airflow.member
}

# ...and writes only under silver/.
resource "google_storage_bucket_iam_member" "airflow_creates_silver" {
  bucket = google_storage_bucket.lake.name
  role   = "roles/storage.objectCreator"
  member = google_service_account.airflow.member

  condition {
    title       = "silver-only"
    description = "New objects under ${local.silver_prefix}"
    expression  = "resource.name.startsWith(\"projects/_/buckets/${google_storage_bucket.lake.name}/objects/${local.silver_prefix}\")"
  }
}

# A BigQuery load job needs the source bucket metadata as well as object access.
resource "google_project_iam_custom_role" "lake_metadata" {
  project     = var.project_id
  role_id     = replace("${local.name}_lake_metadata", "-", "_")
  title       = "${local.name} lake metadata reader"
  permissions = ["storage.buckets.get"]

  depends_on = [google_project_service.enabled]
}

resource "google_storage_bucket_iam_member" "airflow_lake_metadata" {
  bucket = google_storage_bucket.lake.name
  role   = google_project_iam_custom_role.lake_metadata.name
  member = google_service_account.airflow.member
}
