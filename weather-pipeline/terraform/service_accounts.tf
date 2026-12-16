# One service account per service. Their permissions sit next to the resources
# they apply to: storage.tf, secrets.tf, bigquery.tf, function.tf and scheduler.tf.

resource "google_service_account" "ingest" {
  account_id   = "${local.name}-ingest"
  display_name = "Weather ingest function"
  description  = "Runtime identity of the function: reads the API key, writes raw responses to bronze."

  depends_on = [google_project_service.enabled]
}

resource "google_service_account" "build" {
  account_id   = "${local.name}-build"
  display_name = "Weather function build"
  description  = "Builds the function: reads its source, pushes the image, writes build logs."

  depends_on = [google_project_service.enabled]
}

resource "google_service_account" "scheduler" {
  account_id   = "${local.name}-scheduler"
  display_name = "Weather scheduler"
  description  = "Cloud Scheduler calls the function as this account."

  depends_on = [google_project_service.enabled]
}

resource "google_service_account" "airflow" {
  account_id   = "${local.name}-airflow"
  display_name = "Weather Airflow"
  description  = "Used by local Airflow through impersonation: reads bronze, writes silver, loads gold."

  depends_on = [google_project_service.enabled]
}

# Local Airflow has no key file: it signs in as you and impersonates this account.
resource "google_service_account_iam_member" "airflow_impersonators" {
  for_each = toset(var.airflow_impersonators)

  service_account_id = google_service_account.airflow.name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = each.value
}

locals {
  service_accounts = {
    ingest    = google_service_account.ingest
    build     = google_service_account.build
    scheduler = google_service_account.scheduler
    airflow   = google_service_account.airflow
  }
}
