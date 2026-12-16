variable "project_id" {
  description = "ID of the GCP project to deploy into."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{4,28}[a-z0-9]$", var.project_id))
    error_message = "project_id must be 6-30 lowercase letters, digits or hyphens, starting with a letter."
  }
}

variable "region" {
  description = "Region for the bucket, the BigQuery dataset and the function."
  type        = string
  default     = "europe-west1"

  validation {
    condition     = can(regex("^[a-z]+-[a-z]+[0-9]+$", var.region))
    error_message = "region must look like europe-west1."
  }
}

variable "env" {
  description = "Environment name, used in resource names and labels."
  type        = string
  default     = "dev"

  validation {
    condition     = contains(["dev", "test", "prod"], var.env)
    error_message = "env must be dev, test or prod."
  }
}

variable "owner" {
  description = "Owner label put on every resource, for example your name."
  type        = string

  validation {
    condition     = can(regex("^[a-z0-9_-]{1,63}$", var.owner))
    error_message = "owner must be 1-63 lowercase letters, digits, underscores or hyphens (a valid label value)."
  }
}

variable "name_prefix" {
  description = "Prefix of resource names."
  type        = string
  default     = "weather"

  validation {
    # Keeps service account IDs within their 30-character limit.
    condition     = can(regex("^[a-z][a-z0-9-]{1,13}$", var.name_prefix))
    error_message = "name_prefix must be 2-14 lowercase letters, digits or hyphens, starting with a letter."
  }
}

variable "dataset_id" {
  description = "BigQuery dataset of the gold layer."
  type        = string
  default     = "weather_gold"

  validation {
    condition     = length(var.dataset_id) <= 1024 && can(regex("^[a-zA-Z0-9_]+$", var.dataset_id))
    error_message = "dataset_id may contain only letters, digits and underscores."
  }
}

variable "table_id" {
  description = "BigQuery table the DAG appends to."
  type        = string
  default     = "weather_realtime"

  validation {
    condition     = length(var.table_id) <= 1024 && can(regex("^[a-zA-Z0-9_]+$", var.table_id))
    error_message = "table_id may contain only letters, digits and underscores."
  }
}

variable "airflow_impersonators" {
  description = "Principals allowed to act as the Airflow service account, for example [\"user:you@example.com\"]."
  type        = list(string)
  default     = []

  validation {
    condition     = alltrue([for member in var.airflow_impersonators : can(regex("^(user|group|serviceAccount):[^@]+@[^@]+$", member))])
    error_message = "Each impersonator must look like user:name@example.com, group:name@example.com or serviceAccount:name@project.iam.gserviceaccount.com."
  }
}

variable "protect_data" {
  description = "Keep the buckets, dataset and table from being deleted with their data. Set to false only to tear everything down."
  type        = bool
  default     = true
}

variable "tomorrow_api_key" {
  description = "tomorrow.io API key. Set it as TF_VAR_tomorrow_api_key: it goes to Secret Manager as a write-only value and never into the state."
  type        = string
  sensitive   = true
  ephemeral   = true
  nullable    = false
}

variable "api_key_version" {
  description = "Raise by one to send a new tomorrow_api_key to Secret Manager."
  type        = number
  default     = 1

  validation {
    condition     = var.api_key_version >= 1 && floor(var.api_key_version) == var.api_key_version
    error_message = "api_key_version must be a whole number, 1 or more."
  }
}

variable "locations" {
  description = "Cities the function fetches, as names tomorrow.io understands (not coordinates)."
  type        = list(string)
  default     = ["minsk"]

  validation {
    # The free plan allows 25 calls an hour; 3 cities every 10 minutes make 18.
    condition     = length(var.locations) >= 1 && length(var.locations) <= 3
    error_message = "Use 1 to 3 locations: more would go over the free plan's 25 calls an hour."
  }

  validation {
    condition     = alltrue([for location in var.locations : trimspace(location) != "" && !strcontains(location, ",")])
    error_message = "Locations can't be empty or contain commas."
  }
}

variable "schedule" {
  description = "When Cloud Scheduler calls the function, as a cron expression in UTC."
  type        = string
  default     = "*/10 * * * *"

  validation {
    condition     = length(split(" ", trimspace(var.schedule))) == 5
    error_message = "schedule must be a five-field cron expression, for example */10 * * * *."
  }
}
