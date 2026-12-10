variable "project_id" {
  description = "Google Cloud project ID"
  type        = string

  validation {
    condition     = length(trimspace(var.project_id)) > 0
    error_message = "The Google Cloud project ID must not be empty."
  }
}

variable "region" {
  description = "Google Cloud region for all platform resources"
  type        = string
  default     = "us-central1"
}

variable "environment" {
  description = "Deployment environment"
  type        = string
  default     = "dev"

  validation {
    condition = contains(
      ["dev", "staging", "prod"],
      var.environment
    )

    error_message = "Environment must be dev, staging or prod."
  }
}

variable "bucket_name" {
  description = "Globally unique Cloud Storage bucket name"
  type        = string

  validation {
    condition = can(
      regex("^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$", var.bucket_name)
    )

    error_message = "Bucket name must contain 3 to 63 lowercase letters, numbers or hyphens, and start and end with a letter or number."
  }
}

variable "warehouse_dataset_id" {
  description = "BigQuery warehouse dataset ID"
  type        = string
  default     = "nyc_taxi_warehouse"
}

variable "analytics_dataset_id" {
  description = "BigQuery analytics dataset ID"
  type        = string
  default     = "nyc_taxi_analytics"
}