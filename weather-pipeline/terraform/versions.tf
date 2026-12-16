terraform {
  # 1.11 for write-only arguments: the API key reaches Secret Manager but not the state.
  required_version = ">= 1.11, < 2.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "= 8.12.0"
    }
    archive = {
      source  = "hashicorp/archive"
      version = "= 2.8.1"
    }
  }

  # State stays local and gitignored. A team would keep it in a GCS bucket
  # with versioning instead:
  #   backend "gcs" {
  #     bucket = "<state bucket>"
  #     prefix = "weather-pipeline"
  #   }
}
