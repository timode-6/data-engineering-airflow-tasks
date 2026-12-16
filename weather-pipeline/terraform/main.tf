locals {
  name = "${var.name_prefix}-${var.env}"

  labels = {
    app        = var.name_prefix
    env        = var.env
    owner      = var.owner
    managed_by = "terraform"
  }

  lake_bucket   = "${var.project_id}-${local.name}-lake"
  bronze_prefix = "bronze/weather/realtime/"
  silver_prefix = "silver/weather/realtime/"

  services = toset([
    "artifactregistry.googleapis.com",     # images of the function
    "bigquery.googleapis.com",             # gold table and load jobs
    "cloudbuild.googleapis.com",           # builds the function from source
    "cloudfunctions.googleapis.com",       # the function
    "cloudresourcemanager.googleapis.com", # project-level IAM bindings
    "cloudscheduler.googleapis.com",       # the 10-minute trigger
    "iam.googleapis.com",                  # service accounts
    "iamcredentials.googleapis.com",       # Airflow impersonating its account
    "run.googleapis.com",                  # functions gen2 run on Cloud Run
    "secretmanager.googleapis.com",        # the API key
    "storage.googleapis.com",              # bronze and silver
  ])
}

# The APIs stay on if this config is destroyed: other things in the project may use them.
resource "google_project_service" "enabled" {
  for_each = local.services

  service            = each.value
  disable_on_destroy = false
}
