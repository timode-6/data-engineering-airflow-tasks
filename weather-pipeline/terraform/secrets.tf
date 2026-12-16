resource "google_secret_manager_secret" "tomorrow_api_key" {
  secret_id = "${local.name}-tomorrow-api-key"

  replication {
    auto {}
  }

  depends_on = [google_project_service.enabled]
}

# secret_data_wo is write-only: Terraform sends the key to Secret Manager and
# keeps nothing of it in the state. Raising api_key_version sends a new key.
resource "google_secret_manager_secret_version" "tomorrow_api_key" {
  secret                 = google_secret_manager_secret.tomorrow_api_key.id
  secret_data_wo         = var.tomorrow_api_key
  secret_data_wo_version = var.api_key_version
}

resource "google_secret_manager_secret_iam_member" "ingest_reads_api_key" {
  project   = google_secret_manager_secret.tomorrow_api_key.project
  secret_id = google_secret_manager_secret.tomorrow_api_key.secret_id
  role      = "roles/secretmanager.secretAccessor"
  member    = google_service_account.ingest.member
}
