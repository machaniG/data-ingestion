# Terraform & Google provider version constraints
terraform {
  required_version = ">= 1.6.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 6.0.0"
    }
    google-beta = {
      source  = "hashicorp/google-beta"
      version = "~> 6.0.0"
    }
  }

  backend "gcs" {
    # Supply the pre-created state bucket with -backend-config during init.
    prefix = "urban-surge/prod"
  }
}

provider "google" {
  project               = var.project_id
  region                = var.region
  billing_project       = var.project_id
  user_project_override = true
}

provider "google-beta" {
  project               = var.project_id
  region                = var.region
  billing_project       = var.project_id
  user_project_override = true
}
