output "kms_key_arn" {
  description = "ARN of the customer-managed KMS key encrypting S3 Iceberg tiers and Athena results."
  value       = aws_kms_key.lakehouse.arn
}

output "medallion_bucket_arns" {
  description = "Map of Bronze, Silver, and Gold S3 Iceberg bucket ARNs."
  value       = { for tier, bucket in aws_s3_bucket.lakehouse : tier => bucket.arn }
}

output "msk_serverless_cluster_arn" {
  description = "ARN of the AWS MSK Serverless cluster (aegispay-payments-stream)."
  value       = aws_msk_serverless_cluster.payments_stream.arn
}

output "glue_catalog_database_name" {
  description = "Glue Data Catalog database hosting Apache Iceberg v2 tables."
  value       = aws_glue_catalog_database.aegispay_iceberg.name
}

output "athena_workgroup_name" {
  description = "Athena engine v3 workgroup enforcing scan cutoffs and SSE-KMS query outputs."
  value       = aws_athena_workgroup.lakehouse_v3.name
}

output "stream_ingestor_role_arn" {
  description = "Least-privilege IAM role ARN for streaming MSK-to-Iceberg ingestion."
  value       = aws_iam_role.stream_ingestor.arn
}

output "dbt_analytics_runner_role_arn" {
  description = "Least-privilege IAM role ARN for dbt Gold mart builds over Athena v3."
  value       = aws_iam_role.dbt_analytics_runner.arn
}
