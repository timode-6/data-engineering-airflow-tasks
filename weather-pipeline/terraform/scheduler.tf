# Only the scheduler's account may call the function.
resource "google_cloud_run_service_iam_member" "scheduler_invokes_ingest" {
  location = google_cloudfunctions2_function.ingest.location
  service  = google_cloudfunctions2_function.ingest.name
  role     = "roles/run.invoker"
  member   = google_service_account.scheduler.member
}

# Calls the function with an OIDC token of the scheduler's account. A failed
# run isn't retried: the next one comes 10 minutes later anyway.
resource "google_cloud_scheduler_job" "ingest" {
  name        = "${local.name}-ingest"
  region      = var.region
  description = "Calls the weather ingest function (${var.schedule}, UTC)."
  schedule    = var.schedule
  time_zone   = "Etc/UTC"

  http_target {
    http_method = "POST"
    uri         = google_cloudfunctions2_function.ingest.service_config[0].uri

    oidc_token {
      service_account_email = google_service_account.scheduler.email
      audience              = google_cloudfunctions2_function.ingest.service_config[0].uri
    }
  }

  depends_on = [google_cloud_run_service_iam_member.scheduler_invokes_ingest]
}
