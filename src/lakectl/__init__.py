"""AegisPay Global Clearing — Contract-Gated Streaming Lakehouse (`lakectl`)."""

from lakectl.broker import BrokerRecord, LocalPartitionedBroker
from lakectl.contracts import (
    CompatibilityResult,
    ContractGate,
    DLQRecord,
    DataContract,
    FieldSpec,
    SchemaRegistry,
    ValidationResult,
    load_contract,
)
from lakectl.evals import EvalSuiteReport, execute_lakehouse_pipeline, run_golden_eval_suite
from lakectl.iceberg_store import IcebergTable
from lakectl.marts import CANONICAL_MART_MODELS, TARGET_DIALECTS, build_gold_marts, transpile_models
from lakectl.pii import is_valid_card_token, mask_ipv4_subnet, sanitize_payment_event, tokenize_pan
from lakectl.reconcile import CurrencyConservation, ReconciliationReport, reconcile_lakehouse
from lakectl.synth import DATASET_DOMAIN, SyntheticClearingDataset, generate_synthetic_dataset
from lakectl.telemetry import PipelineTelemetry
from lakectl.watermark import WatermarkEngine, WatermarkOutcome

__version__ = "0.1.0"

__all__ = [
    "BrokerRecord",
    "CANONICAL_MART_MODELS",
    "CompatibilityResult",
    "ContractGate",
    "CurrencyConservation",
    "DATASET_DOMAIN",
    "DLQRecord",
    "DataContract",
    "EvalSuiteReport",
    "FieldSpec",
    "IcebergTable",
    "LocalPartitionedBroker",
    "PipelineTelemetry",
    "ReconciliationReport",
    "SchemaRegistry",
    "SyntheticClearingDataset",
    "TARGET_DIALECTS",
    "ValidationResult",
    "WatermarkEngine",
    "WatermarkOutcome",
    "__version__",
    "build_gold_marts",
    "execute_lakehouse_pipeline",
    "generate_synthetic_dataset",
    "is_valid_card_token",
    "load_contract",
    "mask_ipv4_subnet",
    "reconcile_lakehouse",
    "run_golden_eval_suite",
    "sanitize_payment_event",
    "tokenize_pan",
    "transpile_models",
]
