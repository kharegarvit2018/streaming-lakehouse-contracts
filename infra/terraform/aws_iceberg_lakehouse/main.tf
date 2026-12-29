data "aws_caller_identity" "current" {}

data "aws_partition" "current" {}

locals {
  medallion_tiers = toset(["bronze", "silver", "gold"])

  common_tags = {
    Application        = var.project_name
    Environment        = var.environment
    CostCenter         = var.cost_center
    DataClassification = "PCI-TOKENIZED-CONFIDENTIAL"
    ManagedBy          = "terraform"
  }
}

# -----------------------------------------------------------------------------
# KMS Customer Managed Key (SSE-KMS with automatic annual rotation)
# -----------------------------------------------------------------------------

data "aws_iam_policy_document" "kms_key_policy" {
  statement {
    sid       = "EnableAccountRootAdministration"
    effect    = "Allow"
    actions   = ["kms:*"]
    resources = ["*"]

    principals {
      type        = "AWS"
      identifiers = ["arn:${data.aws_partition.current.partition}:iam::${data.aws_caller_identity.current.account_id}:root"]
    }
  }

  statement {
    sid    = "AllowAthenaAndGlueEncryptedMetadata"
    effect = "Allow"

    actions = [
      "kms:Decrypt",
      "kms:DescribeKey",
      "kms:Encrypt",
      "kms:GenerateDataKey",
      "kms:ReEncrypt*"
    ]

    resources = ["*"]

    principals {
      type = "Service"
      identifiers = [
        "athena.amazonaws.com",
        "glue.amazonaws.com"
      ]
    }

    # Confused-deputy guard: the services may use this key only on behalf of this account and only via
    # Athena/Glue in this region, never through direct or cross-account calls.
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }

    condition {
      test     = "StringEquals"
      variable = "kms:ViaService"
      values = [
        "athena.${var.aws_region}.amazonaws.com",
        "glue.${var.aws_region}.amazonaws.com"
      ]
    }
  }
}

resource "aws_kms_key" "lakehouse" {
  description             = "CMK encrypting AegisPay Iceberg S3 buckets, Glue catalog, and Athena v3 results"
  deletion_window_in_days = var.kms_deletion_window_in_days
  enable_key_rotation     = true
  policy                  = data.aws_iam_policy_document.kms_key_policy.json

  tags = local.common_tags
}

resource "aws_kms_alias" "lakehouse" {
  name          = "alias/${var.project_name}-lakehouse-${var.environment}"
  target_key_id = aws_kms_key.lakehouse.key_id
}

# -----------------------------------------------------------------------------
# S3 Medallion Lakehouse Buckets (Bronze / Silver / Gold)
# -----------------------------------------------------------------------------

resource "aws_s3_bucket" "lakehouse" {
  for_each = local.medallion_tiers

  bucket = "${var.lakehouse_bucket_prefix}-${each.key}-${var.environment}-${data.aws_caller_identity.current.account_id}"

  tags = merge(local.common_tags, {
    MedallionTier = each.key
  })
}

resource "aws_s3_bucket_versioning" "lakehouse" {
  for_each = aws_s3_bucket.lakehouse

  bucket = each.value.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lakehouse" {
  for_each = aws_s3_bucket.lakehouse

  bucket = each.value.id

  rule {
    bucket_key_enabled = true

    apply_server_side_encryption_by_default {
      kms_master_key_id = aws_kms_key.lakehouse.arn
      sse_algorithm     = "aws:kms"
    }
  }
}

resource "aws_s3_bucket_public_access_block" "lakehouse" {
  for_each = aws_s3_bucket.lakehouse

  bucket                  = each.value.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "lakehouse" {
  for_each = aws_s3_bucket.lakehouse

  bucket = each.value.id

  rule {
    id     = "${each.key}-iceberg-snapshot-finops-tiering"
    status = "Enabled"

    filter {}

    abort_incomplete_multipart_upload {
      days_after_initiation = 3
    }

    noncurrent_version_transition {
      noncurrent_days = 30
      storage_class   = "STANDARD_IA"
    }

    noncurrent_version_expiration {
      noncurrent_days = 90
    }
  }

  depends_on = [aws_s3_bucket_versioning.lakehouse]
}

# -----------------------------------------------------------------------------
# AWS MSK Serverless Cluster (Private Subnets + IAM SASL Authentication)
# -----------------------------------------------------------------------------

resource "aws_msk_serverless_cluster" "payments_stream" {
  cluster_name = "${var.project_name}-payments-stream"

  vpc_config {
    subnet_ids         = var.private_subnet_ids
    security_group_ids = var.msk_security_group_ids
  }

  client_authentication {
    sasl {
      iam {
        enabled = true
      }
    }
  }

  tags = local.common_tags
}

# -----------------------------------------------------------------------------
# AWS Glue Data Catalog Database & Apache Iceberg v2 Bronze / Silver Tables
# -----------------------------------------------------------------------------

resource "aws_glue_catalog_database" "aegispay_iceberg" {
  name         = "aegispay_iceberg"
  description  = "Apache Iceberg v2 ACID lakehouse catalog for AegisPay streaming payments"
  location_uri = "s3://${aws_s3_bucket.lakehouse["silver"].bucket}/warehouse/"

  tags = local.common_tags
}

resource "aws_glue_catalog_table" "bronze_payments_raw" {
  name          = "bronze_payments_raw"
  database_name = aws_glue_catalog_database.aegispay_iceberg.name
  table_type    = "ICEBERG"
  description   = "Immutable append-only Iceberg v2 Bronze envelope stream with HMAC-tokenized PANs"

  parameters = {
    "table_type"                      = "ICEBERG"
    "format"                          = "parquet"
    "format-version"                  = "2"
    "write.parquet.compression-codec" = "zstd"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.lakehouse["bronze"].bucket}/iceberg/bronze_payments_raw/"
    input_format  = "org.apache.iceberg.mr.hive.HiveIcebergInputFormat"
    output_format = "org.apache.iceberg.mr.hive.HiveIcebergOutputFormat"

    ser_de_info {
      name                  = "iceberg-serde"
      serialization_library = "org.apache.iceberg.mr.hive.HiveIcebergSerDe"
    }

    columns {
      name = "event_id"
      type = "string"
    }

    columns {
      name = "payment_id"
      type = "string"
    }

    columns {
      name = "merchant_id"
      type = "string"
    }

    columns {
      name = "payer_account_hash"
      type = "string"
    }

    columns {
      name = "corridor"
      type = "string"
    }

    columns {
      name = "currency"
      type = "string"
    }

    columns {
      name = "amount_minor"
      type = "bigint"
    }

    columns {
      name = "is_late_straggler"
      type = "boolean"
    }

    columns {
      name = "event_ts"
      type = "timestamp"
    }

    columns {
      name = "ingested_at"
      type = "timestamp"
    }
  }
}

resource "aws_glue_catalog_table" "silver_cleared_payments" {
  name          = "silver_cleared_payments"
  database_name = aws_glue_catalog_database.aegispay_iceberg.name
  table_type    = "ICEBERG"
  description   = "120s watermark-deduplicated Silver Iceberg v2 payment settlements supporting v1->v2 evolution"

  parameters = {
    "table_type"                      = "ICEBERG"
    "format"                          = "parquet"
    "format-version"                  = "2"
    "write.parquet.compression-codec" = "zstd"
    "write.target-file-size-bytes"    = "134217728"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.lakehouse["silver"].bucket}/iceberg/silver_cleared_payments/"
    input_format  = "org.apache.iceberg.mr.hive.HiveIcebergInputFormat"
    output_format = "org.apache.iceberg.mr.hive.HiveIcebergOutputFormat"

    ser_de_info {
      name                  = "iceberg-serde"
      serialization_library = "org.apache.iceberg.mr.hive.HiveIcebergSerDe"
    }

    columns {
      name = "payment_id"
      type = "string"
    }

    columns {
      name = "event_id"
      type = "string"
    }

    columns {
      name = "merchant_id"
      type = "string"
    }

    columns {
      name = "payer_account_hash"
      type = "string"
    }

    columns {
      name = "corridor"
      type = "string"
    }

    columns {
      name = "currency"
      type = "string"
    }

    columns {
      name = "settlement_currency"
      type = "string"
    }

    columns {
      name = "amount_minor"
      type = "bigint"
    }

    columns {
      name = "status"
      type = "string"
    }

    columns {
      name = "payment_rail"
      type = "string"
    }

    columns {
      name = "fraud_score"
      type = "double"
    }

    columns {
      name = "fx_quote_id"
      type = "string"
    }

    columns {
      name = "event_ts"
      type = "timestamp"
    }

    columns {
      name = "ingested_at"
      type = "timestamp"
    }
  }
}

# -----------------------------------------------------------------------------
# Amazon Athena Engine v3 Workgroup (SSE-KMS Enforced + Scan Cutoff FinOps Gate)
# -----------------------------------------------------------------------------

resource "aws_athena_workgroup" "lakehouse_v3" {
  name        = "${var.project_name}-iceberg-v3-${var.environment}"
  description = "Governed Athena v3 workgroup enforcing KMS encryption and per-query scan limits"
  state       = "ENABLED"

  configuration {
    bytes_scanned_cutoff_per_query     = var.athena_bytes_scanned_cutoff_per_query
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true

    engine_version {
      selected_engine_version = "Athena engine version 3"
    }

    result_configuration {
      output_location = "s3://${aws_s3_bucket.lakehouse["gold"].bucket}/athena-results/"

      encryption_configuration {
        encryption_option = "SSE_KMS"
        kms_key_arn       = aws_kms_key.lakehouse.arn
      }
    }
  }

  tags = local.common_tags
}

# -----------------------------------------------------------------------------
# Least-Privilege IAM Roles (Zero S3 Action Wildcards, Zero Hardcoded Secrets)
# -----------------------------------------------------------------------------

data "aws_iam_policy_document" "ingestor_assume_role" {
  statement {
    sid     = "AllowStreamingComputeAssumeRole"
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type = "Service"
      identifiers = [
        "ecs-tasks.amazonaws.com",
        "glue.amazonaws.com"
      ]
    }
  }
}

data "aws_iam_policy_document" "stream_ingestor_permissions" {
  statement {
    sid    = "MskIamStreamConsumerAccess"
    effect = "Allow"

    actions = [
      "kafka-cluster:AlterGroup",
      "kafka-cluster:Connect",
      "kafka-cluster:DescribeCluster",
      "kafka-cluster:DescribeGroup",
      "kafka-cluster:DescribeTopic",
      "kafka-cluster:ReadData",
      "kafka-cluster:WriteData"
    ]

    resources = [
      aws_msk_serverless_cluster.payments_stream.arn,
      "${replace(aws_msk_serverless_cluster.payments_stream.arn, ":cluster/", ":topic/")}/*",
      "${replace(aws_msk_serverless_cluster.payments_stream.arn, ":cluster/", ":group/")}/*"
    ]
  }

  statement {
    sid    = "BronzeAndSilverBucketListing"
    effect = "Allow"

    actions = [
      "s3:GetBucketLocation",
      "s3:ListBucket"
    ]

    resources = [
      aws_s3_bucket.lakehouse["bronze"].arn,
      aws_s3_bucket.lakehouse["silver"].arn
    ]
  }

  statement {
    sid    = "BronzeAndSilverIcebergObjectReadWrite"
    effect = "Allow"

    actions = [
      "s3:AbortMultipartUpload",
      "s3:DeleteObject",
      "s3:GetObject",
      "s3:PutObject"
    ]

    resources = [
      "${aws_s3_bucket.lakehouse["bronze"].arn}/iceberg/*",
      "${aws_s3_bucket.lakehouse["silver"].arn}/iceberg/*",
      "${aws_s3_bucket.lakehouse["silver"].arn}/warehouse/*"
    ]
  }

  statement {
    sid    = "GlueIcebergCatalogCommitAccess"
    effect = "Allow"

    actions = [
      "glue:CreateTable",
      "glue:GetDatabase",
      "glue:GetPartitions",
      "glue:GetTable",
      "glue:GetTables",
      "glue:UpdateTable"
    ]

    resources = [
      "arn:${data.aws_partition.current.partition}:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:catalog",
      aws_glue_catalog_database.aegispay_iceberg.arn,
      aws_glue_catalog_table.bronze_payments_raw.arn,
      aws_glue_catalog_table.silver_cleared_payments.arn
    ]
  }

  statement {
    sid    = "KmsDataKeyUsage"
    effect = "Allow"

    actions = [
      "kms:Decrypt",
      "kms:DescribeKey",
      "kms:GenerateDataKey"
    ]

    resources = [aws_kms_key.lakehouse.arn]
  }
}

resource "aws_iam_role" "stream_ingestor" {
  name               = "${var.project_name}-stream-ingestor-${var.environment}"
  assume_role_policy = data.aws_iam_policy_document.ingestor_assume_role.json

  tags = local.common_tags
}

resource "aws_iam_role_policy" "stream_ingestor" {
  name   = "${var.project_name}-stream-ingestor-least-privilege"
  role   = aws_iam_role.stream_ingestor.id
  policy = data.aws_iam_policy_document.stream_ingestor_permissions.json
}

data "aws_iam_policy_document" "dbt_athena_permissions" {
  statement {
    sid    = "AthenaWorkgroupScopedExecution"
    effect = "Allow"

    actions = [
      "athena:GetQueryExecution",
      "athena:GetQueryResults",
      "athena:GetWorkGroup",
      "athena:StartQueryExecution",
      "athena:StopQueryExecution"
    ]

    resources = [aws_athena_workgroup.lakehouse_v3.arn]
  }

  statement {
    sid    = "SilverReadAndGoldWriteBucketList"
    effect = "Allow"

    actions = [
      "s3:GetBucketLocation",
      "s3:ListBucket"
    ]

    resources = [
      aws_s3_bucket.lakehouse["bronze"].arn,
      aws_s3_bucket.lakehouse["silver"].arn,
      aws_s3_bucket.lakehouse["gold"].arn
    ]
  }

  statement {
    sid    = "SilverReadOnlyObjects"
    effect = "Allow"

    actions = ["s3:GetObject"]

    resources = [
      "${aws_s3_bucket.lakehouse["bronze"].arn}/iceberg/*",
      "${aws_s3_bucket.lakehouse["silver"].arn}/iceberg/*"
    ]
  }

  statement {
    sid    = "GoldMartsAndAthenaResultsReadWrite"
    effect = "Allow"

    actions = [
      "s3:AbortMultipartUpload",
      "s3:DeleteObject",
      "s3:GetObject",
      "s3:PutObject"
    ]

    resources = [
      "${aws_s3_bucket.lakehouse["gold"].arn}/athena-results/*",
      "${aws_s3_bucket.lakehouse["gold"].arn}/marts/*"
    ]
  }

  statement {
    sid    = "KmsDecryptAndEncryptGold"
    effect = "Allow"

    actions = [
      "kms:Decrypt",
      "kms:DescribeKey",
      "kms:GenerateDataKey"
    ]

    resources = [aws_kms_key.lakehouse.arn]
  }
}

resource "aws_iam_role" "dbt_analytics_runner" {
  name               = "${var.project_name}-dbt-runner-${var.environment}"
  assume_role_policy = data.aws_iam_policy_document.ingestor_assume_role.json

  tags = local.common_tags
}

resource "aws_iam_role_policy" "dbt_analytics_runner" {
  name   = "${var.project_name}-dbt-runner-least-privilege"
  role   = aws_iam_role.dbt_analytics_runner.id
  policy = data.aws_iam_policy_document.dbt_athena_permissions.json
}
