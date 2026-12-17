# Overnight Agent Checkpoint Ledger ⚡

<p align="center">
  <img src="assets/architecture.svg" alt="Overnight Agent Checkpoint Ledger Architecture" width="100%">
</p>

<p align="center">
  <a href="https://github.com/ejajmahmud/overnight-agent-checkpoint-ledger/releases"><img src="https://img.shields.io/github/v/release/ejajmahmud/overnight-agent-checkpoint-ledger?color=blue&label=version" alt="GitHub release"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-blue.svg" alt="License: MIT"></a>
  <a href="https://www.python.org/"><img src="https://img.shields.io/badge/python-3.9+-3776AB.svg?style=flat&logo=python&logoColor=white" alt="Python 3.9+"></a>
  <a href="https://github.com/ejajmahmud/overnight-agent-checkpoint-ledger/actions"><img src="https://img.shields.io/badge/tests-passing-brightgreen.svg" alt="Tests"></a>
</p>

**Overnight Agent Checkpoint Ledger** is a production-ready developer tool and connector: Persists crash-resilient task DAG checkpoints, artifact hashes, and resumable cursor state for long-running overnight agents.

---

## 🚀 Problem Statement

Multi-hour overnight coding and research agents frequently lose progress or re-run expensive steps after mid-run crashes because cursor offsets, dependency DAG state, and output artifact checksums are held only in volatile memory.

---

## ⚡ Architecture Flow

```mermaid
flowchart LR
    Tasks["Task DAG & Cursors"] --> Check{"Acyclic & Deps Ready?"}
    Check -- "Cycle" --> Err["Raise LedgerError"]
    Check -- "Valid" --> WAL["Append JSONL WAL Event"]
    WAL --> Hash["Hash Output Artifacts SHA-256"]
    Hash --> Snap["Atomic Snapshot Rename"]
    Crash["Process Restart / Truncated WAL"] --> Recover["Replay Valid Journal + Verify Digests"]
    Recover --> Frontier["Resume Ready Frontier"]
```

---

## 📊 Performance Benchmarks

| Metric | In-Memory State Dict | Naive JSON Overwrite | Checkpoint Ledger | Improvement |
|---|---|---|---|---|
| Mid-Write Crash Safety | 0% (total state loss) | Corrupts JSON on SIGKILL | WAL + atomic os.replace | **Zero state corruption** |
| Partial WAL Line Recovery | N/A | Crashes json.loads | Skips truncated tail line | **Seamless crash resume** |
| Stale Artifact Detection | Blindly trusts path | No digest tracking | SHA-256 integrity recheck | **Verified checkpoints** |

---

## 🛠️ Installation & Quickstart

```bash
pip install overnight_agent_checkpoint_ledger
```

### Python API

```python
import tempfile
from pathlib import Path
from overnight_agent_checkpoint_ledger import CheckpointLedger, TaskSpec

with tempfile.TemporaryDirectory() as tmp:
    ledger = CheckpointLedger(Path(tmp) / "run.wal.jsonl")
    ledger.initialize_dag([TaskSpec("fetch", ()), TaskSpec("patch", ("fetch",))])
    ledger.mark_completed("fetch", cursor={"offset": 100})
    print(ledger.ready_tasks(), ledger.get_task("fetch").status)
```

### CLI Usage

```bash
overnight-agent-checkpoint-ledger --help
```

---

## 📄 License

MIT License © 2026 Ejaj Mahmud
