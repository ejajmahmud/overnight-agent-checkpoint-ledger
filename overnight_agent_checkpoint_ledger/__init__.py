"""Overnight Agent Checkpoint Ledger: crash-resilient task DAG and cursor state."""
from .core import (
    CheckpointLedger,
    LedgerError,
    RecoveryReport,
    TaskRecord,
    TaskSpec,
    compute_file_sha256,
)

__version__ = "0.1.0"
__all__ = [
    "CheckpointLedger",
    "LedgerError",
    "RecoveryReport",
    "TaskRecord",
    "TaskSpec",
    "compute_file_sha256",
]
