# Terraform provisioning

This configuration provisions the core serverless pipeline in an existing,
billing-enabled Google Cloud project:

- Cloud Run Jobs for ingestion, Iceberg metadata refresh, dbt, and optional
  OpenMetadata ingestion
- GCS lakehouse and governance buckets
- BigQuery datasets and the BigLake connection
- Cloud Workflows and Cloud Scheduler for hourly/daily orchestration
- Per-job service accounts, Secret Manager secret resources, and GitHub Actions
  Workload Identity Federation

It does not create a project, attach billing, create an OpenMetadata server, or
provision Airflow. Cloud Scheduler and Workflows are the production scheduler;
the DAGs in `dags/` can be used separately with Astro or self-managed Airflow.

## Prerequisites

1. Create a Google Cloud project and attach a billing account.
2. Install and authenticate the Google Cloud CLI and Terraform.
3. Choose a globally unique GCS bucket for Terraform state. Create it before
   `terraform init`; it is separate from the data and governance buckets.
4. Copy `terraform.tfvars.example` to `terraform.tfvars` and set `project_id`
   and `github_repo`. The optional Airflow and OpenMetadata settings can remain
   unset until those services are configured. Never put API keys or JWTs in
   `terraform.tfvars`.

The backend bucket must exist before Terraform can initialize its remote state:

```bash
export GCP_PROJECT_ID="your-gcp-project-id"
export TF_STATE_BUCKET="${GCP_PROJECT_ID}-terraform-state"

gcloud config set project "$GCP_PROJECT_ID"
gcloud storage buckets create "gs://${TF_STATE_BUCKET}" \
  --project "$GCP_PROJECT_ID" \
  --location "europe-west3" \
  --uniform-bucket-level-access
gcloud storage buckets update "gs://${TF_STATE_BUCKET}" --versioning

cp -n terraform.tfvars.example terraform.tfvars
# Edit terraform.tfvars with the project ID and GitHub repository.
terraform init -backend-config="bucket=${TF_STATE_BUCKET}"
terraform fmt -check -recursive
terraform validate
```

Skip bucket creation if it already exists. If you use another state bucket,
pass its name to `terraform init`; do not commit local backend configuration.

## Bootstrap images and provision

The Cloud Run Jobs initially refer to `bootstrap` image tags. Create the
Artifact Registry repository first, then build and push the initial images from
the repository root:

```bash
terraform apply \
  -target=google_artifact_registry_repository.repo \
  -var-file=terraform.tfvars

cd ..
export GAR_LOCATION="europe-west3"
export GAR_REPOSITORY="urban-surge"
gcloud auth configure-docker "${GAR_LOCATION}-docker.pkg.dev" --quiet

docker buildx build --platform linux/amd64 --file Dockerfile.dbt \
  --tag "${GAR_LOCATION}-docker.pkg.dev/${GCP_PROJECT_ID}/${GAR_REPOSITORY}/urban-surge-dbt:bootstrap" \
  --push .
docker buildx build --platform linux/amd64 --file Dockerfile \
  --tag "${GAR_LOCATION}-docker.pkg.dev/${GCP_PROJECT_ID}/${GAR_REPOSITORY}/urban-surge-ingest:bootstrap" \
  --push .
docker buildx build --platform linux/amd64 --file Dockerfile.openmetadata \
  --tag "${GAR_LOCATION}-docker.pkg.dev/${GCP_PROJECT_ID}/${GAR_REPOSITORY}/urban-surge-openmetadata:bootstrap" \
  --push .

cd infra
terraform plan -var-file=terraform.tfvars
terraform apply -var-file=terraform.tfvars
```

Review the plan before applying. Terraform creates the secret resources but not
their secret versions. Add `TOMTOM_API_KEY` to `tomtom-api-key` before running
traffic ingestion. Add an OpenMetadata JWT only when the optional server and
ingestion job are ready. See [instructions.md](../instructions.md) for the
secret commands and a staging checklist.

Terraform creates the hourly and daily Scheduler jobs and Workflows pipeline.
The schedules default to **paused** (`enable_schedules = false`); the cron
defaults are hourly at minute 0 and daily at 06:00 UTC. Run a manual staging
execution first. Only set `enable_schedules = true` after validating the full
ingestion → metadata refresh/archive → dbt sequence, then apply Terraform again.

The governance bucket has a 35-day retention policy and object versioning. The
policy is not locked automatically. Validate the archive behavior before
locking retention; locked retention is difficult or impossible to reverse.

## GitHub Actions deployment

Use the Terraform outputs in GitHub **Settings → Secrets and variables →
Actions**:

- Repository variables: `GCP_PROJECT_ID`, `GAR_LOCATION`, `GAR_REPOSITORY`,
  `CLOUD_RUN_REGION`, `CLOUD_RUN_INGESTION_JOB`,
  `CLOUD_RUN_METADATA_REFRESH_JOB`, `CLOUD_RUN_DBT_JOB`, and
  `CLOUD_RUN_OPENMETADATA_JOB`.
- Repository secrets: `GCP_WORKLOAD_IDENTITY_PROVIDER` and
  `GCP_DEPLOY_SERVICE_ACCOUNT`.

The WIF provider trusts only the repository set by `github_repo`. The deployer
can publish images and update Cloud Run Jobs; each job uses its own runtime
service account. The metadata refresh job reuses the ingestion image.

## Optional Airflow

To run the DAGs with Astro or self-managed Airflow, set
`airflow_service_account_email` to that environment's Google service account
and apply Terraform. Terraform grants it permission to invoke and inspect the
Cloud Run Jobs; the job service accounts, not Airflow, access BigQuery and GCS.
Configure the Airflow environment with `GCP_PROJECT_ID`,
`CLOUD_RUN_REGION`, and the Cloud Run job names, then deploy the files in
`dags/`. Configure Google credentials for the Airflow service account through
the Airflow provider's supported ADC/WIF connection. Composer is not required.

OpenMetadata Airflow ingestion is separate and remains disabled by default.
When using it, configure the OpenMetadata API and Airflow host, then grant the
OpenMetadata runtime identity Airflow's read-only `Viewer` role in the Airflow
UI.

## Costs and state

Cloud Scheduler has three free jobs per billing account and Workflows includes
monthly free-step allowances; Workflows polling beyond the allowance may cost
a small amount. Cloud Run Jobs have no idle compute charge. Executions can
incur Cloud Run, BigQuery, and network charges. Stored GCS objects, BigQuery
data, and Artifact Registry images can also incur storage charges, so $0 idle
cost is not guaranteed. Configure billing budgets and alerts before staging.

Use a normal `terraform plan` and `terraform apply` for later changes. If a
bucket, dataset, or other resource already exists outside this Terraform state,
import it before applying rather than deleting or recreating it.
