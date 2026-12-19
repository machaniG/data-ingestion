locals {
  dbt_output_datasets = {
    intermediate = google_bigquery_dataset.analytics_marts.dataset_id
    staging      = google_bigquery_dataset.analytics_marts_staging.dataset_id
    marts        = google_bigquery_dataset.analytics_marts_analytics_marts.dataset_id
    elementary   = google_bigquery_dataset.analytics_marts_elementary.dataset_id
  }

  metadata_visible_datasets = merge(
    { raw_external = google_bigquery_dataset.raw_external.dataset_id },
    local.dbt_output_datasets,
  )

  runtime_service_accounts = {
    ingestion        = google_service_account.ingestion.email
    metadata_refresh = google_service_account.metadata_refresh.email
    dbt              = google_service_account.dbt.email
    openmetadata     = google_service_account.openmetadata.email
  }

  airflow_invocable_jobs = var.airflow_service_account_email == null ? {} : {
    ingestion = {
      name   = google_cloud_run_v2_job.ingestion.name
      member = "serviceAccount:${var.airflow_service_account_email}"
    }
    metadata_refresh = {
      name   = google_cloud_run_v2_job.metadata_refresh.name
      member = "serviceAccount:${var.airflow_service_account_email}"
    }
    dbt = {
      name   = google_cloud_run_v2_job.dbt.name
      member = "serviceAccount:${var.airflow_service_account_email}"
    }
    openmetadata = {
      name   = google_cloud_run_v2_job.openmetadata.name
      member = "serviceAccount:${var.airflow_service_account_email}"
    }
  }

  workflow_invocable_jobs = {
    ingestion        = google_cloud_run_v2_job.ingestion.name
    metadata_refresh = google_cloud_run_v2_job.metadata_refresh.name
    dbt              = google_cloud_run_v2_job.dbt.name
  }

}

resource "google_service_account" "ingestion" {
  project      = var.project_id
  account_id   = "urban-surge-ingestion"
  display_name = "Urban Surge ingestion Cloud Run job"

  depends_on = [google_project_service.apis["iam.googleapis.com"]]
}

resource "google_service_account" "dbt" {
  project      = var.project_id
  account_id   = "urban-surge-dbt"
  display_name = "Urban Surge dbt Cloud Run job"

  depends_on = [google_project_service.apis["iam.googleapis.com"]]
}

resource "google_service_account" "metadata_refresh" {
  project      = var.project_id
  account_id   = "urban-surge-metadata-refresh"
  display_name = "Urban Surge Iceberg metadata refresh job"

  depends_on = [google_project_service.apis["iam.googleapis.com"]]
}

resource "google_service_account" "openmetadata" {
  project      = var.project_id
  account_id   = "urban-surge-openmetadata"
  display_name = "Urban Surge OpenMetadata Cloud Run job"

  depends_on = [google_project_service.apis["iam.googleapis.com"]]
}

resource "google_service_account" "github_deployer" {
  project      = var.project_id
  account_id   = "github-cloudrun-deployer"
  display_name = "GitHub Actions Cloud Run deployer"

  depends_on = [google_project_service.apis["iam.googleapis.com"]]
}

resource "google_storage_bucket_iam_member" "ingestion_lakehouse_admin" {
  bucket = google_storage_bucket.lakehouse_raw.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.ingestion.email}"
}

resource "google_storage_bucket_iam_member" "ingestion_lakehouse_bucket_viewer" {
  bucket = google_storage_bucket.lakehouse_raw.name
  role   = "roles/storage.bucketViewer"
  member = "serviceAccount:${google_service_account.ingestion.email}"
}

resource "google_storage_bucket_iam_member" "ingestion_archive_creator" {
  bucket = google_storage_bucket.governance_archive.name
  role   = "roles/storage.objectCreator"
  member = "serviceAccount:${google_service_account.ingestion.email}"
}

resource "google_storage_bucket_iam_member" "dbt_artifact_creator" {
  bucket = google_storage_bucket.governance_archive.name
  role   = "roles/storage.objectCreator"
  member = "serviceAccount:${google_service_account.dbt.email}"
}

resource "google_storage_bucket_iam_member" "metadata_refresh_source_viewer" {
  bucket = google_storage_bucket.lakehouse_raw.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.metadata_refresh.email}"
}

resource "google_storage_bucket_iam_member" "metadata_refresh_archive_creator" {
  bucket = google_storage_bucket.governance_archive.name
  role   = "roles/storage.objectCreator"
  member = "serviceAccount:${google_service_account.metadata_refresh.email}"
}

resource "google_storage_bucket_iam_member" "openmetadata_artifact_viewer" {
  bucket = google_storage_bucket.governance_archive.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.openmetadata.email}"
}

resource "google_project_iam_member" "dbt_bigquery_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.dbt.email}"
}

resource "google_bigquery_dataset_iam_member" "dbt_source_viewer" {
  project    = var.project_id
  dataset_id = google_bigquery_dataset.raw_external.dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.dbt.email}"
}

resource "google_bigquery_dataset_iam_member" "dbt_output_editor" {
  for_each = local.dbt_output_datasets

  project    = var.project_id
  dataset_id = each.value
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.dbt.email}"
}

resource "google_bigquery_connection_iam_member" "dbt_connection_user" {
  project       = var.project_id
  location      = google_bigquery_connection.gcs_lakehouse_conn.location
  connection_id = google_bigquery_connection.gcs_lakehouse_conn.connection_id
  role          = "roles/bigquery.connectionUser"
  member        = "serviceAccount:${google_service_account.dbt.email}"
}

resource "google_project_iam_member" "metadata_refresh_bigquery_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.metadata_refresh.email}"
}

resource "google_bigquery_dataset_iam_member" "metadata_refresh_table_editor" {
  project    = var.project_id
  dataset_id = google_bigquery_dataset.raw_external.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.metadata_refresh.email}"
}

resource "google_bigquery_connection_iam_member" "metadata_refresh_connection_user" {
  project       = var.project_id
  location      = google_bigquery_connection.gcs_lakehouse_conn.location
  connection_id = google_bigquery_connection.gcs_lakehouse_conn.connection_id
  role          = "roles/bigquery.connectionUser"
  member        = "serviceAccount:${google_service_account.metadata_refresh.email}"
}

resource "google_project_iam_custom_role" "metadata_refresh_connection_delegate" {
  project     = var.project_id
  role_id     = "metadataRefreshConnectionDelegate"
  title       = "Metadata Refresh BigQuery Connection Delegate"
  description = "Allows creating authorized external tables with the configured BigQuery connection."
  permissions = ["bigquery.connections.delegate"]
  stage       = "BETA"

  depends_on = [google_project_service.apis["iam.googleapis.com"]]
}

resource "google_bigquery_connection_iam_member" "metadata_refresh_connection_delegate" {
  project       = var.project_id
  location      = google_bigquery_connection.gcs_lakehouse_conn.location
  connection_id = google_bigquery_connection.gcs_lakehouse_conn.connection_id
  role          = google_project_iam_custom_role.metadata_refresh_connection_delegate.name
  member        = "serviceAccount:${google_service_account.metadata_refresh.email}"
}

resource "google_project_iam_member" "openmetadata_bigquery_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.openmetadata.email}"
}

resource "google_bigquery_dataset_iam_member" "openmetadata_dataset_viewer" {
  for_each = local.metadata_visible_datasets

  project    = var.project_id
  dataset_id = each.value
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.openmetadata.email}"
}

resource "google_project_iam_member" "airflow_cloud_run_viewer" {
  for_each = var.airflow_service_account_email == null ? {} : { airflow = var.airflow_service_account_email }

  project = var.project_id
  role    = "roles/run.viewer"
  member  = "serviceAccount:${each.value}"
}

resource "google_project_iam_member" "airflow_service_usage_consumer" {
  for_each = var.airflow_service_account_email == null ? {} : { airflow = var.airflow_service_account_email }

  project = var.project_id
  role    = "roles/serviceusage.serviceUsageConsumer"
  member  = "serviceAccount:${each.value}"
}

resource "google_cloud_run_v2_job_iam_member" "airflow_job_invoker" {
  for_each = local.airflow_invocable_jobs

  project  = var.project_id
  location = var.region
  name     = each.value.name
  role     = "roles/run.invoker"
  member   = each.value.member
}

resource "google_service_account" "workflow_runner" {
  project      = var.project_id
  account_id   = "urban-surge-workflow"
  display_name = "Urban Surge Workflows execution identity"

  depends_on = [google_project_service.apis["iam.googleapis.com"]]
}

resource "google_service_account" "scheduler_invoker" {
  project      = var.project_id
  account_id   = "urban-surge-scheduler"
  display_name = "Urban Surge Cloud Scheduler invoker"

  depends_on = [google_project_service.apis["iam.googleapis.com"]]
}

resource "google_project_iam_member" "workflow_runner_cloud_run_viewer" {
  project = var.project_id
  role    = "roles/run.viewer"
  member  = "serviceAccount:${google_service_account.workflow_runner.email}"
}

resource "google_project_iam_member" "workflow_runner_service_usage_consumer" {
  project = var.project_id
  role    = "roles/serviceusage.serviceUsageConsumer"
  member  = "serviceAccount:${google_service_account.workflow_runner.email}"
}

resource "google_cloud_run_v2_job_iam_member" "workflow_job_invoker" {
  for_each = local.workflow_invocable_jobs

  project  = var.project_id
  location = var.region
  name     = each.value
  role     = "roles/run.developer"
  member   = "serviceAccount:${google_service_account.workflow_runner.email}"

  lifecycle {
    replace_triggered_by = [
      google_cloud_run_v2_job.ingestion.uid,
      google_cloud_run_v2_job.metadata_refresh.uid,
      google_cloud_run_v2_job.dbt.uid,
    ]
  }
}

resource "google_project_iam_member" "scheduler_workflow_invoker" {
  project = var.project_id
  role    = "roles/workflows.invoker"
  member  = "serviceAccount:${google_service_account.scheduler_invoker.email}"
}

resource "google_project_iam_member" "scheduler_service_usage_consumer" {
  project = var.project_id
  role    = "roles/serviceusage.serviceUsageConsumer"
  member  = "serviceAccount:${google_service_account.scheduler_invoker.email}"
}

resource "google_secret_manager_secret" "tomtom_api_key" {
  project   = var.project_id
  secret_id = "tomtom-api-key"

  replication {
    auto {}
  }

  depends_on = [google_project_service.apis["secretmanager.googleapis.com"]]
}

resource "google_secret_manager_secret_iam_member" "ingestion_secret_accessor" {
  project   = var.project_id
  secret_id = google_secret_manager_secret.tomtom_api_key.secret_id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.ingestion.email}"
}

resource "google_secret_manager_secret" "openmetadata_jwt" {
  project   = var.project_id
  secret_id = "openmetadata-jwt-token"

  replication {
    auto {}
  }

  depends_on = [google_project_service.apis["secretmanager.googleapis.com"]]
}

resource "google_secret_manager_secret_iam_member" "openmetadata_secret_accessor" {
  project   = var.project_id
  secret_id = google_secret_manager_secret.openmetadata_jwt.secret_id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.openmetadata.email}"
}

