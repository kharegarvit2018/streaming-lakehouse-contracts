"""Shared pytest fixtures for the AegisPay Global Clearing lakehouse test suite."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import pytest

# Deterministic, test-only tokenization key (production reads LAKECTL_PAN_KEY from a secret store)
os.environ.setdefault("LAKECTL_PAN_KEY", "test-only-pan-key-0123456789abcdef")

from lakectl.contracts import DataContract, SchemaRegistry, default_contracts_dir
from lakectl.evals import PipelineExecutionArtifacts, execute_lakehouse_pipeline
from lakectl.synth import SyntheticClearingDataset, generate_synthetic_dataset


@pytest.fixture(scope="session")
def contracts_map() -> dict[str, DataContract]:
    return SchemaRegistry.from_directory(default_contracts_dir())


@pytest.fixture(scope="session")
def dataset_500() -> SyntheticClearingDataset:
    return generate_synthetic_dataset(num_events=500, seed=42)


@pytest.fixture(scope="session")
def pipeline_artifacts_500(tmp_path_factory: pytest.TempPathFactory) -> PipelineExecutionArtifacts:
    wh_dir: Path = tmp_path_factory.mktemp("aegispay_wh_500")
    return execute_lakehouse_pipeline(warehouse_dir=wh_dir, num_events=500, seed=42, num_batches=6)


@pytest.fixture()
def sample_valid_event() -> dict[str, Any]:
    return {
        "payment_id": "PAY-900001",
        "event_ts": "2026-06-01T01:15:30Z",
        "merchant_id": "M-001",
        "card_pan": "4000001234567899",
        "amount_minor": 12500,
        "currency": "EUR",
        "corridor": "EU-SEPA",
        "status": "CLEARED",
        "client_ip": "192.168.15.204",
    }
