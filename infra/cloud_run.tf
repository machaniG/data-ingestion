resource "google_artifact_registry_repository" "repo" {
  project       = var.project_id
  location      = var.artifact_registry_location
  repository_id = var.artifact_registry_repository
  format        = "DOCKER"

  depends_on = [google_project_service.apis["artifactregistry.googleapis.com"]]
}

locals {
  image_base = "${var.artifact_registry_location}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.repo.repository_id}"
}

resource "google_project_service_identity" "cloud_run" {
  provider = google-beta
  project  = var.project_id
  service  = "run.googleapis.com"

  depends_on = [
    google_project_service.apis["serviceusage.googleapis.com"],
    google_project_service.apis["run.googleapis.com"],
  ]
}

resource "google_cloud_run_v2_job" "ingestion" {
  project             = var.project_id
  name                = var.ingestion_job_name
  location            = var.region
  deletion_protection = false

  depends_on = [google_project_service_identity.cloud_run]

  lifecycle {
    ignore_changes = [template[0].template[0].containers[0].image]
  }

  template {
    template {
      service_account = google_service_account.ingestion.email
      timeout         = "3600s"
      max_retries     = 1

      containers {
        image = "${local.image_base}/urban-surge-ingest:bootstrap"
        args  = ["--help"]

        resources {
          limits = {
            cpu    = "1"
            memory = "2Gi"
          }
        }

        env {
          name  = "GCP_PROJECT_ID"
          value = var.project_id
        }
        env {
          name  = "DESTINATION__FILESYSTEM__BUCKET_URL"
          value = "gs://${google_storage_bucket.lakehouse_raw.name}"
        }
        env {
          name  = "GOVERNANCE_BUCKET"
          value = google_storage_bucket.governance_archive.name
        }
        env {
          name = "TOMTOM_API_KEY"
          value_source {
            secret_key_ref {
              secret  = google_secret_manager_secret.tomtom_api_key.secret_id
              version = "latest"
            }
          }
        }
      }
    }
  }
}

resource "google_cloud_run_v2_job" "dbt" {
  project             = var.project_id
  name                = var.dbt_job_name
  location            = var.region
  deletion_protection = false

  depends_on = [google_project_service_identity.cloud_run]

  lifecycle {
    ignore_changes = [template[0].template[0].containers[0].image]
  }

  template {
    template {
      service_account = google_service_account.dbt.email
      timeout         = "3600s"
      max_retries     = 1

      containers {
        image = "${local.image_base}/urban-surge-dbt:bootstrap"
        args  = ["--help"]

        resources {
          limits = {
            cpu    = "1"
            memory = "2Gi"
          }
        }

        env {
          name  = "GCP_PROJECT_ID"
          value = var.project_id
        }
        env {
          name  = "DBT_ARTIFACTS_BUCKET"
          value = google_storage_bucket.governance_archive.name
        }
      }
    }
  }
}

resource "google_cloud_run_v2_job" "metadata_refresh" {
  project             = var.project_id
  name                = var.metadata_refresh_job_name
  location            = var.region
  deletion_protection = false

  depends_on = [google_project_service_identity.cloud_run]

  lifecycle {
    ignore_changes = [template[0].template[0].containers[0].image]
  }

  template {
    template {
      service_account = google_service_account.metadata_refresh.email
      timeout         = "3600s"
      max_retries     = 1

      containers {
        image   = "${local.image_base}/urban-surge-ingest:bootstrap"
        command = ["python", "-m", "ingestion.monitoring.iceberg_metadata"]
        args    = ["--help"]

        resources {
          limits = {
            cpu    = "1"
            memory = "1Gi"
          }
        }

        env {
          name  = "GCP_PROJECT_ID"
          value = var.project_id
        }
        env {
          name  = "GCS_BUCKET"
          value = google_storage_bucket.lakehouse_raw.name
        }
        env {
          name  = "GOVERNANCE_BUCKET"
          value = google_storage_bucket.governance_archive.name
        }
        env {
          name  = "CLOUD_RUN_REGION"
          value = var.region
        }
        env {
          name  = "BIGQUERY_CONNECTION_ID"
          value = google_bigquery_connection.gcs_lakehouse_conn.connection_id
        }
      }
    }
  }
}

resource "google_cloud_run_v2_job" "openmetadata" {
  project             = var.project_id
  name                = var.openmetadata_job_name
  location            = var.region
  deletion_protection = false

  depends_on = [google_project_service_identity.cloud_run]

  lifecycle {
    ignore_changes = [template[0].template[0].containers[0].image]
  }

  template {
    template {
      service_account = google_service_account.openmetadata.email
      timeout         = "3600s"
      max_retries     = 1

      containers {
        image = "${local.image_base}/urban-surge-openmetadata:bootstrap"

        resources {
          limits = {
            cpu    = "1"
            memory = "2Gi"
          }
        }

        env {
          name  = "OPENMETADATA_DBT_SYNC_ENABLED"
          value = tostring(var.openmetadata_dbt_sync_enabled)
        }
        env {
          name  = "GCP_PROJECT_ID"
          value = var.project_id
        }
        env {
          name  = "GOOGLE_CLOUD_PROJECT"
          value = var.project_id
        }
        env {
          name  = "DBT_ARTIFACTS_BUCKET"
          value = google_storage_bucket.governance_archive.name
        }
        env {
          name  = "DBT_ARTIFACTS_PREFIX"
          value = "openmetadata/dbt/"
        }
        dynamic "env" {
          for_each = var.openmetadata_host == "" ? [] : [var.openmetadata_host]

          content {
            name  = "OPENMETADATA_HOST"
            value = env.value
          }
        }
        dynamic "env" {
          for_each = var.airflow_host == "" ? [] : [var.airflow_host]

          content {
            name  = "AIRFLOW_HOST"
            value = env.value
          }
        }
        dynamic "env" {
          for_each = var.openmetadata_host == "" ? [] : [google_secret_manager_secret.openmetadata_jwt.secret_id]

          content {
            name = "OPENMETADATA_JWT_TOKEN"
            value_source {
              secret_key_ref {
                secret  = env.value
                version = "latest"
              }
            }
          }
        }
      }
    }
  }
}

output "gcp_project_id" {
  description = "Set this as the GitHub Actions repository variable GCP_PROJECT_ID."
  value       = var.project_id
}

output "gar_location" {
  description = "Set this as the GitHub Actions repository variable GAR_LOCATION."
  value       = var.artifact_registry_location
}

output "gar_repository" {
  description = "Set this as the GitHub Actions repository variable GAR_REPOSITORY."
  value       = google_artifact_registry_repository.repo.repository_id
}

output "cloud_run_region" {
  description = "Set this as the GitHub Actions repository variable CLOUD_RUN_REGION and in Airflow."
  value       = var.region
}

output "cloud_run_job_names" {
  description = "Set these names as GitHub Actions repository variables and use the same names in Workflows and Airflow."
  value = {
    ingestion        = google_cloud_run_v2_job.ingestion.name
    metadata_refresh = google_cloud_run_v2_job.metadata_refresh.name
    dbt              = google_cloud_run_v2_job.dbt.name
    openmetadata     = google_cloud_run_v2_job.openmetadata.name
  }
}
