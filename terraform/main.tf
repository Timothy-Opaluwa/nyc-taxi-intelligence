terraform {
  required_version = ">= 1.17.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 7.0"
    }
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

locals {
  common_labels = {
    project     = "nyc-taxi-intelligence"
    environment = var.environment
    managed_by  = "terraform"
    domain      = "transportation"
  }
}

# ==========================================
# GOOGLE CLOUD STORAGE - DATA LAKE
# ==========================================

resource "google_storage_bucket" "data_lake" {
  name          = var.bucket_name
  project       = var.project_id
  location      = var.region
  storage_class = "STANDARD"

  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = false

  labels = local.common_labels

  versioning {
    enabled = false
  }

  soft_delete_policy {
    retention_duration_seconds = 604800
  }

  lifecycle {
    prevent_destroy = true
  }
}

# ==========================================
# BIGQUERY - WAREHOUSE DATASET
# ==========================================

resource "google_bigquery_dataset" "warehouse" {
  project    = var.project_id
  dataset_id = var.warehouse_dataset_id
  location   = var.region

  friendly_name = "NYC Taxi Data Warehouse"

  description = "Validated and standardized NYC yellow taxi trip records."

  delete_contents_on_destroy = false

  labels = merge(local.common_labels, {
    layer = "warehouse"
  })

  lifecycle {
    prevent_destroy = true
  }
}

# ==========================================
# BIGQUERY - ANALYTICS DATASET
# ==========================================

resource "google_bigquery_dataset" "analytics" {
  project    = var.project_id
  dataset_id = var.analytics_dataset_id
  location   = var.region

  friendly_name = "NYC Taxi Analytics"

  description = "Business-ready fact tables, dimensions and analytical data marts."

  delete_contents_on_destroy = false

  labels = merge(local.common_labels, {
    layer = "gold"
  })

  lifecycle {
    prevent_destroy = true
  }
}