variable "project_id" {
  description = "Google Cloud project ID that owns the pipeline resources."
  type        = string
}

variable "region" {
  description = "Cloud Run, BigQuery, and Cloud Storage region."
  type        = string
  default     = "europe-west3"
}

variable "artifact_registry_location" {
  description = "Artifact Registry location used by the GitHub deployment workflow."
  type        = string
  default     = "europe-west3"
}

variable "artifact_registry_repository" {
  description = "Artifact Registry Docker repository name; set GAR_REPOSITORY to the same value in GitHub."
  type        = string
  default     = "urban-surge"
}

variable "ingestion_job_name" {
  description = "Cloud Run ingestion job name; set CLOUD_RUN_INGESTION_JOB to the same value in GitHub and Airflow."
  type        = string
  default     = "urban-surge-ingest"
}

variable "dbt_job_name" {
  description = "Cloud Run dbt job name; set CLOUD_RUN_DBT_JOB to the same value in GitHub and Airflow."
  type        = string
  default     = "urban-surge-dbt"
}

variable "metadata_refresh_job_name" {
  description = "Cloud Run Iceberg metadata refresh job name; set CLOUD_RUN_METADATA_REFRESH_JOB to the same value in GitHub and Airflow."
  type        = string
  default     = "urban-surge-metadata-refresh"
}

variable "openmetadata_job_name" {
  description = "Cloud Run OpenMetadata job name; set CLOUD_RUN_OPENMETADATA_JOB to the same value in GitHub and Airflow."
  type        = string
  default     = "urban-surge-openmetadata"
}

variable "airflow_service_account_email" {
  description = "Optional external Airflow service account email used by Astro or self-managed Airflow."
  type        = string
  nullable    = true
  default     = null

  validation {
    condition = var.airflow_service_account_email == null ? true : can(
      regex("^[^@]+@[^@]+\\.iam\\.gserviceaccount\\.com$", var.airflow_service_account_email)
    )
    error_message = "airflow_service_account_email must be a full .iam.gserviceaccount.com email or null."
  }
}

variable "airflow_host" {
  description = "Optional external Airflow webserver base URL used by OpenMetadata's Airflow connector."
  type        = string
  default     = ""

  validation {
    condition     = var.airflow_host == "" ? true : can(regex("^https://[^/]+/?$", var.airflow_host))
    error_message = "airflow_host must be empty or an HTTPS base URL without a path."
  }
}

variable "openmetadata_host" {
  description = "Optional OpenMetadata API URL, including its /api path, when the catalog VM is active."
  type        = string
  default     = ""

  validation {
    condition     = var.openmetadata_host == "" ? true : can(regex("^https://[^/]+/api/?$", var.openmetadata_host))
    error_message = "openmetadata_host must be empty or an HTTPS URL ending in /api."
  }
}

variable "openmetadata_dbt_sync_enabled" {
  description = "Whether the OpenMetadata job should ingest dbt metadata and lineage."
  type        = bool
  default     = false
}

variable "github_repo" {
  description = "GitHub repository allowed to authenticate through Workload Identity Federation, in owner/repo format."
  type        = string

  validation {
    condition     = can(regex("^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$", var.github_repo))
    error_message = "github_repo must be in owner/repo format."
  }
}

variable "hourly_schedule" {
  description = "Cloud Scheduler cron schedule for the hourly pipeline."
  type        = string
  default     = "0 * * * *"
}

variable "daily_schedule" {
  description = "Cloud Scheduler cron schedule for the daily pipeline."
  type        = string
  default     = "0 6 * * *"
}

variable "enable_schedules" {
  description = "Whether the hourly and daily Cloud Scheduler jobs should run. Leave false until staging succeeds."
  type        = bool
  default     = false
}

variable "scheduler_time_zone" {
  description = "IANA time zone used by Cloud Scheduler."
  type        = string
  default     = "Etc/UTC"
}

variable "billing_account_id" {
  description = "ID of the existing Cloud Billing account linked to this project."
  type        = string
}

variable "alert_email" {
  description = "Email address that should receive billing budget alerts."
  type        = string

  validation {
    condition     = can(regex("^[^@]+@[^@]+\\.[^@]+$", var.alert_email))
    error_message = "alert_email must be a valid email address."
  }
}

variable "monthly_budget_eur" {
  description = "Monthly alert threshold in whole EUR; this does not cap or stop spending."
  type        = string
  default     = "100"
}