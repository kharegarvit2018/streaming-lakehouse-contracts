output "unity_catalog_name" {
  description = "Governed 3-level namespace catalog name."
  value       = databricks_catalog.aegispay_prod.name
}

output "medallion_schema_full_names" {
  description = "Fully qualified Unity Catalog schema identifiers (bronze, silver, gold)."
  value       = { for tier, schema in databricks_schema.medallion : tier => "${schema.catalog_name}.${schema.name}" }
}

output "storage_credential_id" {
  description = "Unity Catalog storage credential identifier."
  value       = databricks_storage_credential.lakehouse_s3.id
}

output "external_location_url" {
  description = "Governed S3 external location root URL."
  value       = databricks_external_location.lakehouse_root.url
}

output "silver_liquid_clustered_table_id" {
  description = "Fully qualified Silver table clustered by (corridor, status) with RLS and PAN column masking."
  value       = databricks_sql_table.silver_cleared_payments.id
}

output "streaming_workflow_job_id" {
  description = "Databricks Workflow Job ID running spark_streaming.py on Photon + AQE."
  value       = databricks_job.streaming_lakehouse_workflow.id
}
