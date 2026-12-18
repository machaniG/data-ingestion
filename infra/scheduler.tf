locals {
  pipeline_workflow_source = templatefile(
    "${path.module}/workflows/pipeline.yaml.tftpl",
    {
      project_id                = var.project_id
      region                    = var.region
      ingestion_job_name        = var.ingestion_job_name
      metadata_refresh_job_name = var.metadata_refresh_job_name
      dbt_job_name              = var.dbt_job_name
    },
  )

  scheduled_pipelines = {
    hourly = {
      schedule = var.hourly_schedule
      pipeline = "hourly"
    }
    daily = {
      schedule = var.daily_schedule
      pipeline = "daily"
    }
  }
}

data "google_project" "current" {
  project_id = var.project_id
}

resource "google_project_service_identity" "workflows" {
  provider = google-beta
  project  = var.project_id
  service  = "workflows.googleapis.com"

  depends_on = [
    google_project_service.apis["serviceusage.googleapis.com"],
    google_project_service.apis["workflows.googleapis.com"],
  ]
}

resource "google_service_account_iam_member" "workflows_service_agent_user" {
  service_account_id = google_service_account.workflow_runner.name
  role               = "roles/iam.serviceAccountUser"
  member             = google_project_service_identity.workflows.member

  depends_on = [google_project_service_identity.workflows]
}

resource "google_workflows_workflow" "pipeline" {
  project         = var.project_id
  name            = "urban-surge-pipeline"
  region          = var.region
  description     = "Runs ingestion, Iceberg metadata refresh/archive, and dbt."
  service_account = google_service_account.workflow_runner.email
  source_contents = local.pipeline_workflow_source

  depends_on = [
    google_project_service.apis["workflows.googleapis.com"],
    google_service_account_iam_member.workflows_service_agent_user,
  ]
}

resource "google_cloud_scheduler_job" "pipeline" {
  for_each = local.scheduled_pipelines

  project     = var.project_id
  name        = "urban-surge-${each.key}"
  region      = var.region
  description = "Starts the ${each.key} Urban Surge Workflows pipeline."
  schedule    = each.value.schedule
  time_zone   = var.scheduler_time_zone
  paused      = !var.enable_schedules

  http_target {
    http_method = "POST"
    uri         = "https://workflowexecutions.googleapis.com/v1/projects/${var.project_id}/locations/${var.region}/workflows/${google_workflows_workflow.pipeline.name}/executions"
    headers = {
      "Content-Type" = "application/json"
    }
    body = base64encode(jsonencode({
      argument = jsonencode({ pipeline = each.value.pipeline })
    }))

    oauth_token {
      service_account_email = google_service_account.scheduler_invoker.email
      scope                 = "https://www.googleapis.com/auth/cloud-platform"
    }
  }

  depends_on = [
    google_project_service.apis["cloudscheduler.googleapis.com"],
    google_project_iam_member.scheduler_workflow_invoker,
  ]
}

output "workflow_name" {
  description = "Cloud Workflows pipeline that chains ingestion, metadata refresh, and dbt."
  value       = google_workflows_workflow.pipeline.name
}

output "cloud_scheduler_jobs" {
  description = "Cloud Scheduler jobs and their schedules."
  value = {
    for key, job in google_cloud_scheduler_job.pipeline : key => {
      name      = job.name
      schedule  = job.schedule
      time_zone = job.time_zone
    }
  }
}
