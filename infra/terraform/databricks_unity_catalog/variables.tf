variable "databricks_host" {
  description = "Databricks workspace URL governed by Unity Catalog."
  type        = string
  default     = "https://dbc-aegispay-prod.cloud.databricks.com"
}

variable "catalog_name" {
  description = "3-level Unity Catalog name for AegisPay production lakehouse."
  type        = string
  default     = "aegispay_prod"
}

variable "storage_root_s3_uri" {
  description = "External S3 bucket root URI backing Unity Catalog managed and external tables."
  type        = string
  default     = "s3://aegispay-iceberg-lakehouse-uc-prod"
}

variable "uc_storage_iam_role_arn" {
  description = "AWS IAM role ARN trusted by Databricks Unity Catalog Storage Credential."
  type        = string
  default     = "arn:aws:iam::123456789012:role/aegispay-unity-catalog-storage-role"
}

variable "sql_warehouse_id" {
  description = "Serverless SQL Warehouse ID executing UC governance DDLs and Liquid Clustering."
  type        = string
  default     = "0123456789abcdef"
}

variable "sql_data_source_id" {
  description = "SQL Warehouse data_source_id used by governed Databricks SQL DDL queries."
  type        = string
  default     = "00000000-1111-2222-3333-444444444444"
}

variable "streaming_script_path" {
  description = "Workspace path to the PySpark Structured Streaming adapter (spark_streaming.py)."
  type        = string
  default     = "/Workspace/Repos/aegispay/streaming-lakehouse-contracts/src/lakectl/adapters/spark_streaming.py"
}

variable "spark_version" {
  description = "Databricks Runtime LTS version with Photon and Structured Streaming watermark support."
  type        = string
  default     = "15.4.x-scala2.12"
}

variable "worker_node_type_id" {
  description = "Graviton memory-optimized instance type for Photon streaming micro-batches."
  type        = string
  default     = "r6gd.xlarge"
}

variable "pci_auditors_group" {
  description = "Unity Catalog account group authorized to unmask tokenized/masked PAN suffixes."
  type        = string
  default     = "pci-pan-auditors"
}

variable "emea_compliance_group" {
  description = "Unity Catalog account group restricted via RLS to PSD3/SEPA corridors."
  type        = string
  default     = "emea-psd3-analysts"
}

variable "finops_budget_policy_id" {
  description = "FinOps serverless/job budget policy identifier for chargeback governance."
  type        = string
  default     = "bp-aegispay-payments-prod-01"
}

variable "finops_cost_center" {
  description = "FinOps cost center code applied to Unity Catalog properties and compute clusters."
  type        = string
  default     = "CC-4410-PAYMENTS-RISK"
}

variable "finops_monthly_budget_usd" {
  description = "Monthly FinOps compute budget ceiling in USD."
  type        = number
  default     = 2500
}
