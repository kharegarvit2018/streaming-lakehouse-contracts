variable "project_name" {
  description = "Workload identifier prefix for AegisPay streaming lakehouse resources."
  type        = string
  default     = "aegispay"
}

variable "environment" {
  description = "Deployment environment tier (dev, staging, prod)."
  type        = string
  default     = "prod"

  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be one of: dev, staging, prod."
  }
}

variable "aws_region" {
  description = "AWS region hosting MSK Serverless, S3 Iceberg buckets, Glue, and Athena."
  type        = string
  default     = "eu-west-1"
}

variable "lakehouse_bucket_prefix" {
  description = "Globally unique prefix for Bronze, Silver, and Gold Iceberg S3 buckets."
  type        = string
  default     = "aegispay-iceberg-lakehouse"
}

variable "private_subnet_ids" {
  description = "Private VPC subnet IDs across >=2 AZs for AWS MSK Serverless."
  type        = list(string)
  default = [
    "subnet-0a111111111111101",
    "subnet-0a222222222222202",
    "subnet-0a333333333333303"
  ]
}

variable "msk_security_group_ids" {
  description = "Security group IDs restricting TLS 9098 IAM ingress to MSK Serverless."
  type        = list(string)
  default     = ["sg-0a999999999999901"]
}

variable "kms_deletion_window_in_days" {
  description = "Waiting period in days before KMS CMK destruction."
  type        = number
  default     = 30

  validation {
    condition     = var.kms_deletion_window_in_days >= 7 && var.kms_deletion_window_in_days <= 30
    error_message = "kms_deletion_window_in_days must be between 7 and 30 days."
  }
}

variable "athena_bytes_scanned_cutoff_per_query" {
  description = "Hard per-query FinOps scan guardrail in bytes for the Athena v3 workgroup (default 10 GiB)."
  type        = number
  default     = 10737418240

  validation {
    condition     = var.athena_bytes_scanned_cutoff_per_query >= 104857600
    error_message = "athena_bytes_scanned_cutoff_per_query must be at least 100 MiB (104857600 bytes)."
  }
}

variable "cost_center" {
  description = "FinOps cost allocation tag applied to all AWS lakehouse resources."
  type        = string
  default     = "CC-4410-PAYMENTS-RISK"
}
