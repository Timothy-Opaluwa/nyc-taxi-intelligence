output "project_id" {
  description = "Google Cloud project ID"
  value       = var.project_id
}

output "region" {
  description = "Deployment region"
  value       = var.region
}

output "environment" {
  description = "Deployment environment"
  value       = var.environment
}

output "data_lake_bucket" {
  description = "Cloud Storage data lake bucket name"
  value       = google_storage_bucket.data_lake.name
}

output "bronze_path" {
  description = "Raw data storage path"
  value       = "gs://${google_storage_bucket.data_lake.name}/bronze/"
}

output "silver_path" {
  description = "Processed data storage path"
  value       = "gs://${google_storage_bucket.data_lake.name}/silver/"
}

output "metadata_path" {
  description = "Pipeline metadata and ingestion manifests"
  value       = "gs://${google_storage_bucket.data_lake.name}/metadata/"
}

output "quarantine_path" {
  description = "Rejected data storage path"
  value       = "gs://${google_storage_bucket.data_lake.name}/quarantine/"
}

output "reference_path" {
  description = "Reference datasets storage path"
  value       = "gs://${google_storage_bucket.data_lake.name}/reference/"
}

output "warehouse_dataset" {
  description = "Fully qualified BigQuery warehouse dataset"
  value       = "${var.project_id}.${google_bigquery_dataset.warehouse.dataset_id}"
}

output "analytics_dataset" {
  description = "Fully qualified BigQuery analytics dataset"
  value       = "${var.project_id}.${google_bigquery_dataset.analytics.dataset_id}"
}