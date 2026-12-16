# The function's source is zipped from ../functions/weather_ingest on every
# plan. The object name carries the zip's hash, so changed code means a new
# object, and the function is rebuilt from it.
resource "google_storage_bucket" "sources" {
  name                        = "${var.project_id}-${local.name}-sources"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = !var.protect_data

  depends_on = [google_project_service.enabled]
}

data "archive_file" "ingest_source" {
  type        = "zip"
  source_dir  = "${path.module}/../functions/weather_ingest"
  output_path = "${path.module}/../build/weather_ingest.zip"
  excludes    = ["__pycache__", "**/__pycache__/**", "**/*.pyc"]
}

resource "google_storage_bucket_object" "ingest_source" {
  bucket = google_storage_bucket.sources.name
  name   = "weather_ingest/${data.archive_file.ingest_source.output_md5}.zip"
  source = data.archive_file.ingest_source.output_path

  lifecycle {
    create_before_destroy = true
  }
}

# Our own image repository instead of the default gcf-artifacts: the build
# account can push only here, and destroy removes it with everything else.
resource "google_artifact_registry_repository" "functions" {
  repository_id = "${local.name}-functions"
  location      = var.region
  format        = "DOCKER"
  description   = "Images of the weather ingest function."

  depends_on = [google_project_service.enabled]
}

# The build account reads the source, pushes the image and writes build logs.
# Google's docs grant it roles/run.builder on the project; these three are narrower.
resource "google_storage_bucket_iam_member" "build_reads_sources" {
  bucket = google_storage_bucket.sources.name
  role   = "roles/storage.objectViewer"
  member = google_service_account.build.member
}

resource "google_artifact_registry_repository_iam_member" "build_pushes_images" {
  location   = google_artifact_registry_repository.functions.location
  repository = google_artifact_registry_repository.functions.repository_id
  role       = "roles/artifactregistry.writer"
  member     = google_service_account.build.member
}

resource "google_project_iam_member" "build_writes_logs" {
  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = google_service_account.build.member
}

# A Cloud Run function (gen2). Ingress is open, but every request needs an
# identity token from someone with run.invoker: only the scheduler's account has it.
resource "google_cloudfunctions2_function" "ingest" {
  name        = "${local.name}-ingest"
  location    = var.region
  description = "Fetches realtime weather from tomorrow.io and stores the raw responses in bronze."

  build_config {
    runtime           = "python313"
    entry_point       = "ingest_weather"
    service_account   = google_service_account.build.id
    docker_repository = google_artifact_registry_repository.functions.id

    source {
      storage_source {
        bucket = google_storage_bucket.sources.name
        object = google_storage_bucket_object.ingest_source.name
      }
    }
  }

  service_config {
    service_account_email = google_service_account.ingest.email
    available_memory      = "256M"
    timeout_seconds       = 60
    min_instance_count    = 0
    max_instance_count    = 1
    ingress_settings      = "ALLOW_ALL"

    environment_variables = {
      BUCKET    = google_storage_bucket.lake.name
      LOCATIONS = join(",", var.locations)
    }

    secret_environment_variables {
      key        = "TOMORROW_API_KEY"
      project_id = var.project_id
      secret     = google_secret_manager_secret.tomorrow_api_key.secret_id
      version    = google_secret_manager_secret_version.tomorrow_api_key.version
    }
  }

  # The key and every permission must exist before the build and the first start.
  depends_on = [
    google_secret_manager_secret_version.tomorrow_api_key,
    google_secret_manager_secret_iam_member.ingest_reads_api_key,
    google_storage_bucket_iam_member.build_reads_sources,
    google_artifact_registry_repository_iam_member.build_pushes_images,
    google_project_iam_member.build_writes_logs,
  ]
}
