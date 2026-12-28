locals {
  medallion_schemas = {
    bronze = "Immutable append-only Redpanda/Kafka payment envelopes and DLQ straggler quarantine"
    silver = "120s watermark-deduplicated Liquid-Clustered settlements, SCD2 snapshots, and FX ticks"
    gold   = "Bitemporal clearing facts, 1m fraud velocity windows, and PSD3 liquidity marts"
  }

  finops_tags = {
    CostCenter       = var.finops_cost_center
    BudgetPolicyId   = var.finops_budget_policy_id
    MonthlyBudgetUSD = tostring(var.finops_monthly_budget_usd)
    ComplianceScope  = "PCI-DSS-PSD3"
    Workload         = "aegispay-streaming-lakehouse"
    ManagedBy        = "terraform"
  }
}

# -----------------------------------------------------------------------------
# Unity Catalog Storage Credential & Governed External Location
# -----------------------------------------------------------------------------

resource "databricks_storage_credential" "lakehouse_s3" {
  name    = "${var.catalog_name}_s3_storage_credential"
  comment = "Least-privilege IAM role credential backing AegisPay Unity Catalog storage"

  aws_iam_role {
    role_arn = var.uc_storage_iam_role_arn
  }
}

resource "databricks_external_location" "lakehouse_root" {
  name            = "${var.catalog_name}_external_root"
  url             = var.storage_root_s3_uri
  credential_name = databricks_storage_credential.lakehouse_s3.id
  comment         = "Governed root S3 external location for AegisPay 3-level namespace"
  skip_validation = true
}

# -----------------------------------------------------------------------------
# 3-Level Namespace: Catalog (aegispay_prod) + Bronze / Silver / Gold Schemas
# -----------------------------------------------------------------------------

resource "databricks_catalog" "aegispay_prod" {
  name           = var.catalog_name
  storage_root   = "${var.storage_root_s3_uri}/catalog"
  isolation_mode = "ISOLATED"
  comment        = "AegisPay Global Clearing governed production lakehouse catalog"

  properties = {
    cost_center        = var.finops_cost_center
    budget_policy_id   = var.finops_budget_policy_id
    monthly_budget_usd = tostring(var.finops_monthly_budget_usd)
  }

  depends_on = [databricks_external_location.lakehouse_root]
}

resource "databricks_schema" "medallion" {
  for_each = local.medallion_schemas

  catalog_name = databricks_catalog.aegispay_prod.name
  name         = each.key
  comment      = each.value

  properties = {
    medallion_tier   = each.key
    cost_center      = var.finops_cost_center
    budget_policy_id = var.finops_budget_policy_id
  }
}

resource "databricks_grants" "catalog_usage" {
  catalog = databricks_catalog.aegispay_prod.name

  grant {
    principal  = var.emea_compliance_group
    privileges = ["USE_CATALOG"]
  }

  grant {
    principal  = var.pci_auditors_group
    privileges = ["USE_CATALOG"]
  }
}

# -----------------------------------------------------------------------------
# Liquid-Clustered Silver Settlements Table: CLUSTER BY (corridor, status)
# -----------------------------------------------------------------------------

resource "databricks_sql_table" "silver_cleared_payments" {
  name               = "cleared_payments"
  catalog_name       = databricks_catalog.aegispay_prod.name
  schema_name        = databricks_schema.medallion["silver"].name
  table_type         = "MANAGED"
  data_source_format = "DELTA"
  warehouse_id       = var.sql_warehouse_id
  cluster_keys       = ["corridor", "status"]
  comment            = "Silver deduplicated payments with Liquid Clustering on (corridor, status)"

  properties = {
    "delta.enableChangeDataFeed"           = "true"
    "delta.enableDeletionVectors"          = "true"
    "delta.autoOptimize.optimizeWrite"     = "true"
    "delta.feature.liquid"                 = "supported"
    "aegispay.finops.budget_policy_id"     = var.finops_budget_policy_id
    "aegispay.governance.row_level_filter" = "rls_corridor_jurisdiction_filter"
    "aegispay.governance.pan_column_mask"  = "mask_card_pan"
  }

  column {
    name     = "payment_id"
    type     = "STRING"
    nullable = false
    comment  = "Idempotent clearing payment identifier"
  }

  column {
    name     = "event_id"
    type     = "STRING"
    nullable = false
    comment  = "Winning upstream broker envelope ID"
  }

  column {
    name     = "merchant_id"
    type     = "STRING"
    nullable = false
    comment  = "Acquiring merchant identifier"
  }

  column {
    name     = "card_pan_token"
    type     = "STRING"
    nullable = false
    comment  = "HMAC-SHA256 tokenized PAN governed by mask_card_pan column mask"
  }

  column {
    name     = "corridor"
    type     = "STRING"
    nullable = false
    comment  = "Cross-border clearing corridor governed by RLS filter (Liquid Cluster Key 1)"
  }

  column {
    name     = "currency"
    type     = "STRING"
    nullable = false
    comment  = "ISO-4217 3-letter originating currency"
  }

  column {
    name     = "amount_minor"
    type     = "BIGINT"
    nullable = false
    comment  = "Exact integer minor-unit gross settlement amount"
  }

  column {
    name     = "status"
    type     = "STRING"
    nullable = false
    comment  = "Clearing lifecycle status (Liquid Cluster Key 2)"
  }

  column {
    name     = "event_ts"
    type     = "TIMESTAMP"
    nullable = false
    comment  = "Producer event timestamp (UTC)"
  }

  column {
    name     = "ingested_at"
    type     = "TIMESTAMP"
    nullable = false
    comment  = "Lakehouse Silver commit timestamp (UTC)"
  }
}

# -----------------------------------------------------------------------------
# Unity Catalog Row-Level Security (RLS) & PCI PAN Column Mask SQL Functions
# -----------------------------------------------------------------------------

resource "databricks_sql_query" "uc_rls_and_pan_mask_ddl" {
  data_source_id = var.sql_data_source_id
  name           = "${var.catalog_name}-uc-rls-pan-mask-and-liquid-cluster"
  description    = "Registers Unity Catalog RLS corridor filter, PCI PAN column mask, and enforces CLUSTER BY (corridor, status)"

  query = join("\n", [
    "CREATE OR REPLACE FUNCTION ${databricks_catalog.aegispay_prod.name}.${databricks_schema.medallion["silver"].name}.rls_corridor_jurisdiction_filter(corridor STRING)",
    "RETURNS BOOLEAN",
    "RETURN is_account_group_member('global-clearing-auditors')",
    "  OR (is_account_group_member('${var.emea_compliance_group}') AND corridor IN ('EUR-GBP', 'GBP-EUR', 'EUR-USD', 'USD-EUR'))",
    "  OR (is_account_group_member('mena-apac-analysts') AND corridor IN ('AED-INR', 'SGD-INR', 'AED-USD'));",
    "",
    "CREATE OR REPLACE FUNCTION ${databricks_catalog.aegispay_prod.name}.${databricks_schema.medallion["silver"].name}.mask_card_pan(pan_token STRING)",
    "RETURNS STRING",
    "RETURN CASE",
    "  WHEN is_account_group_member('${var.pci_auditors_group}') THEN pan_token",
    "  ELSE CONCAT('****-****-****-', RIGHT(pan_token, 4))",
    "END;",
    "",
    "ALTER TABLE ${databricks_catalog.aegispay_prod.name}.${databricks_schema.medallion["silver"].name}.cleared_payments",
    "  CLUSTER BY (corridor, status);",
    "",
    "ALTER TABLE ${databricks_catalog.aegispay_prod.name}.${databricks_schema.medallion["silver"].name}.cleared_payments",
    "  SET ROW FILTER ${databricks_catalog.aegispay_prod.name}.${databricks_schema.medallion["silver"].name}.rls_corridor_jurisdiction_filter ON (corridor);",
    "",
    "ALTER TABLE ${databricks_catalog.aegispay_prod.name}.${databricks_schema.medallion["silver"].name}.cleared_payments",
    "  ALTER COLUMN card_pan_token SET MASK ${databricks_catalog.aegispay_prod.name}.${databricks_schema.medallion["silver"].name}.mask_card_pan;"
  ])
}

# -----------------------------------------------------------------------------
# Streaming Lakehouse Workflow Job (Serverless SQL + Photon + Spark AQE)
# -----------------------------------------------------------------------------

resource "databricks_job" "streaming_lakehouse_workflow" {
  name                = "${var.catalog_name}-streaming-settlement-pipeline"
  description         = "Applies UC RLS/PAN governance on Serverless SQL and runs spark_streaming.py with Photon + AQE"
  budget_policy_id    = var.finops_budget_policy_id
  max_concurrent_runs = 1

  tags = local.finops_tags

  environment {
    environment_key = "serverless_contracts_env"

    spec {
      environment_version = "1"
      dependencies        = ["pydantic>=2.7.0", "sqlglot>=25.0.0"]
    }
  }

  job_cluster {
    job_cluster_key = "photon_aqe_streaming_cluster"

    new_cluster {
      spark_version      = var.spark_version
      node_type_id       = var.worker_node_type_id
      runtime_engine     = "PHOTON"
      data_security_mode = "USER_ISOLATION"

      autoscale {
        min_workers = 1
        max_workers = 4
      }

      spark_conf = {
        "spark.sql.adaptive.enabled"                            = "true"
        "spark.sql.adaptive.coalescePartitions.enabled"         = "true"
        "spark.sql.adaptive.skewJoin.enabled"                   = "true"
        "spark.sql.streaming.stateStore.providerClass"          = "com.databricks.sql.streaming.state.RocksDBStateStoreProvider"
        "spark.databricks.delta.optimizeWrite.enabled"          = "true"
        "spark.databricks.delta.liquid.clustering.autoOptimize" = "true"
      }

      custom_tags = local.finops_tags
    }
  }

  task {
    task_key    = "enforce_uc_rls_pan_mask_and_liquid_cluster"
    description = "Idempotently applies RLS row filter, PAN column mask, and CLUSTER BY (corridor, status) via Serverless SQL"

    sql_task {
      warehouse_id = var.sql_warehouse_id

      query {
        query_id = databricks_sql_query.uc_rls_and_pan_mask_ddl.id
      }
    }
  }

  task {
    task_key        = "run_spark_structured_streaming"
    description     = "Executes 120s event-time watermark deduplication and foreachBatch MERGE via spark_streaming.py"
    job_cluster_key = "photon_aqe_streaming_cluster"

    depends_on {
      task_key = "enforce_uc_rls_pan_mask_and_liquid_cluster"
    }

    spark_python_task {
      python_file = var.streaming_script_path
      parameters = [
        "--catalog",
        databricks_catalog.aegispay_prod.name,
        "--silver-table",
        "${databricks_catalog.aegispay_prod.name}.silver.cleared_payments",
        "--watermark-seconds",
        "120"
      ]
    }
  }
}
