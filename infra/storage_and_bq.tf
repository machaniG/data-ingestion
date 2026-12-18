locals {
  enabled_services = toset([
    "artifactregistry.googleapis.com",
    "bigquery.googleapis.com",
    "bigqueryconnection.googleapis.com",
    "cloudscheduler.googleapis.com",
    "cloudresourcemanager.googleapis.com",
    "iam.googleapis.com",
    "iamcredentials.googleapis.com",
    "run.googleapis.com",
    "secretmanager.googleapis.com",
    "serviceusage.googleapis.com",
    "storage.googleapis.com",
    "sts.googleapis.com",
    "workflows.googleapis.com",
  ])
}

resource "google_project_service" "apis" {
  for_each = local.enabled_services

  project            = var.project_id
  service            = each.value
  disable_on_destroy = false
}

resource "google_storage_bucket" "lakehouse_raw" {
  name                        = "${var.project_id}-urban-surge-data"
  location                    = var.region
  uniform_bucket_level_access = true
  force_destroy               = false

  depends_on = [google_project_service.apis["storage.googleapis.com"]]
}

resource "google_storage_bucket" "governance_archive" {
  name                        = "${var.project_id}-urban-surge-governance"
  location                    = var.region
  uniform_bucket_level_access = true
  force_destroy               = false

  retention_policy {
    is_locked        = false
    retention_period = 3024000
  }

  versioning {
    enabled = true
  }

  lifecycle {
    ignore_changes = [retention_policy[0].is_locked]
  }

  depends_on = [google_project_service.apis["storage.googleapis.com"]]
}

resource "google_bigquery_dataset" "raw_external" {
  project    = var.project_id
  dataset_id = "raw_external"
  location   = var.region

  depends_on = [google_project_service.apis["bigquery.googleapis.com"]]
}

resource "google_bigquery_dataset" "analytics_marts" {
  project    = var.project_id
  dataset_id = "analytics_marts"
  location   = var.region

  depends_on = [google_project_service.apis["bigquery.googleapis.com"]]
}

resource "google_bigquery_dataset" "analytics_marts_staging" {
  project    = var.project_id
  dataset_id = "analytics_marts_staging"
  location   = var.region

  depends_on = [google_project_service.apis["bigquery.googleapis.com"]]
}

resource "google_bigquery_dataset" "analytics_marts_analytics_marts" {
  project    = var.project_id
  dataset_id = "analytics_marts_analytics_marts"
  location   = var.region

  depends_on = [google_project_service.apis["bigquery.googleapis.com"]]
}

resource "google_bigquery_dataset" "analytics_marts_elementary" {
  project    = var.project_id
  dataset_id = "analytics_marts_elementary"
  location   = var.region

  depends_on = [google_project_service.apis["bigquery.googleapis.com"]]
}

resource "google_bigquery_connection" "gcs_lakehouse_conn" {
  project       = var.project_id
  connection_id = "urban-surge-gcs"
  location      = var.region
  cloud_resource {}

  depends_on = [
    google_project_service.apis["bigqueryconnection.googleapis.com"],
  ]
}

resource "google_storage_bucket_iam_member" "biglake_gcs_viewer" {
  bucket = google_storage_bucket.lakehouse_raw.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_bigquery_connection.gcs_lakehouse_conn.cloud_resource[0].service_account_id}"
}
