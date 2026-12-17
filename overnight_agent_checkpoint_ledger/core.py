"""Core WAL-backed task DAG checkpoint ledger with artifact SHA-256 verification."""
import hashlib
import json
import os
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple


VALID_STATUSES = {"pending", "running", "completed", "failed", "stale"}


class LedgerError(ValueError):
    """Raised on DAG cycles, unknown tasks, retry exhaustion, or corrupt state."""


@dataclass(frozen=True)
class TaskSpec:
    """Static task node specification in an overnight agent DAG."""

    task_id: str
    depends_on: Tuple[str, ...] = ()
    max_retries: int = 3


@dataclass
class TaskRecord:
    """Mutable checkpoint state for a single DAG task."""

    task_id: str
    depends_on: Tuple[str, ...]
    status: str = "pending"
    attempts: int = 0
    max_retries: int = 3
    cursor: Dict[str, Any] = field(default_factory=dict)
    artifact_hashes: Dict[str, str] = field(default_factory=dict)
    last_error: str = ""
    updated_at: float = 0.0

    def to_dict(self) -> Dict[str, Any]:
        return {
            "task_id": self.task_id,
            "depends_on": list(self.depends_on),
            "status": self.status,
            "attempts": self.attempts,
            "max_retries": self.max_retries,
            "cursor": self.cursor,
            "artifact_hashes": self.artifact_hashes,
            "last_error": self.last_error,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class RecoveryReport:
    """Summary emitted when replaying WAL and verifying checkpoint artifacts."""

    replayed_events: int
    corrupt_tail_lines_ignored: int
    invalidated_tasks: Tuple[str, ...]
    ready_tasks: Tuple[str, ...]
    completed_tasks: Tuple[str, ...]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "replayed_events": self.replayed_events,
            "corrupt_tail_lines_ignored": self.corrupt_tail_lines_ignored,
            "invalidated_tasks": list(self.invalidated_tasks),
            "ready_tasks": list(self.ready_tasks),
            "completed_tasks": list(self.completed_tasks),
        }


def compute_file_sha256(path: Path) -> str:
    """Compute SHA-256 hex digest of an artifact file."""
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def _validate_acyclic(specs: Sequence[TaskSpec]) -> None:
    by_id = {s.task_id: s for s in specs}
    for s in specs:
        for dep in s.depends_on:
            if dep not in by_id:
                raise LedgerError(f"Task '{s.task_id}' depends on unknown task '{dep}'")

    visiting: Set[str] = set()
    visited: Set[str] = set()

    def dfs(tid: str) -> None:
        if tid in visited:
            return
        if tid in visiting:
            raise LedgerError(f"Cycle detected in task DAG involving '{tid}'")
        visiting.add(tid)
        for dep in by_id[tid].depends_on:
            dfs(dep)
        visiting.remove(tid)
        visited.add(tid)

    for s in specs:
        dfs(s.task_id)


class CheckpointLedger:
    """Crash-resilient WAL + atomic snapshot ledger for long-running agent DAGs."""

    def __init__(self, wal_path: Path, snapshot_path: Optional[Path] = None) -> None:
        self.wal_path = Path(wal_path)
        self.snapshot_path = Path(snapshot_path) if snapshot_path else self.wal_path.with_suffix(".snap.json")
        self._tasks: Dict[str, TaskRecord] = {}

    def initialize_dag(self, specs: Sequence[TaskSpec]) -> None:
        if not specs:
            raise LedgerError("Task DAG must contain at least one TaskSpec")
        seen = set()
        for s in specs:
            if not s.task_id or s.task_id in seen:
                raise LedgerError(f"Duplicate or empty task_id: {s.task_id!r}")
            seen.add(s.task_id)
        _validate_acyclic(specs)

        self._tasks = {
            s.task_id: TaskRecord(
                task_id=s.task_id,
                depends_on=tuple(s.depends_on),
                max_retries=s.max_retries,
                updated_at=time.time(),
            )
            for s in specs
        }
        self._append_event({"op": "init_dag", "tasks": [self._tasks[s.task_id].to_dict() for s in specs]})
        self.save_snapshot()

    def _append_event(self, event: Dict[str, Any]) -> None:
        self.wal_path.parent.mkdir(parents=True, exist_ok=True)
        payload = {"ts": time.time(), **event}
        line = json.dumps(payload, sort_keys=True) + "\n"
        with self.wal_path.open("a", encoding="utf-8") as fh:
            fh.write(line)
            fh.flush()
            os.fsync(fh.fileno())

    def save_snapshot(self) -> None:
        """Atomically persist full ledger state via temp file and os.replace."""
        self.snapshot_path.parent.mkdir(parents=True, exist_ok=True)
        data = {"tasks": [rec.to_dict() for rec in self._tasks.values()]}
        fd, tmp_name = tempfile.mkstemp(prefix=".snap_", suffix=".tmp", dir=str(self.snapshot_path.parent))
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(data, fh, indent=2, sort_keys=True)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_name, self.snapshot_path)
        except Exception:
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)
            raise

    def get_task(self, task_id: str) -> TaskRecord:
        if task_id not in self._tasks:
            raise LedgerError(f"Unknown task_id: {task_id}")
        return self._tasks[task_id]

    def ready_tasks(self) -> Tuple[str, ...]:
        """Return tasks whose dependencies are all completed and which are runnable."""
        ready: List[str] = []
        for tid, rec in self._tasks.items():
            if rec.status in ("completed", "running"):
                continue
            if rec.status == "failed" and rec.attempts >= rec.max_retries:
                continue
            if all(self._tasks[dep].status == "completed" for dep in rec.depends_on):
                ready.append(tid)
        return tuple(ready)

    def mark_running(self, task_id: str, cursor: Optional[Dict[str, Any]] = None) -> TaskRecord:
        rec = self.get_task(task_id)
        if not all(self._tasks[dep].status == "completed" for dep in rec.depends_on):
            raise LedgerError(f"Dependencies not completed for '{task_id}'")
        rec.status = "running"
        rec.attempts += 1
        if cursor is not None:
            rec.cursor = dict(cursor)
        rec.updated_at = time.time()
        self._append_event({"op": "running", "task_id": task_id, "attempts": rec.attempts, "cursor": rec.cursor})
        return rec

    def update_cursor(self, task_id: str, cursor: Dict[str, Any]) -> None:
        rec = self.get_task(task_id)
        rec.cursor = dict(cursor)
        rec.updated_at = time.time()
        self._append_event({"op": "cursor", "task_id": task_id, "cursor": rec.cursor})

    def mark_completed(
        self,
        task_id: str,
        cursor: Optional[Dict[str, Any]] = None,
        artifact_paths: Sequence[Path] = (),
    ) -> TaskRecord:
        rec = self.get_task(task_id)
        hashes: Dict[str, str] = {}
        for ap in artifact_paths:
            p = Path(ap)
            if not p.is_file():
                raise LedgerError(f"Artifact file missing for '{task_id}': {p}")
            hashes[str(p)] = compute_file_sha256(p)

        rec.status = "completed"
        if cursor is not None:
            rec.cursor = dict(cursor)
        rec.artifact_hashes = hashes
        rec.last_error = ""
        rec.updated_at = time.time()
        self._append_event(
            {
                "op": "completed",
                "task_id": task_id,
                "cursor": rec.cursor,
                "artifact_hashes": hashes,
            }
        )
        self.save_snapshot()
        return rec

    def mark_failed(self, task_id: str, error_message: str) -> TaskRecord:
        rec = self.get_task(task_id)
        rec.status = "failed"
        rec.last_error = error_message
        rec.updated_at = time.time()
        self._append_event({"op": "failed", "task_id": task_id, "error": error_message})
        self.save_snapshot()
        return rec

    def recover(self, verify_artifacts: bool = True) -> RecoveryReport:
        """Replay WAL (ignoring truncated crash-tail lines) and verify artifact SHA-256 digests."""
        if not self.wal_path.exists():
            raise LedgerError(f"WAL file not found: {self.wal_path}")

        self._tasks = {}
        lines = self.wal_path.read_text(encoding="utf-8").splitlines()
        replayed = 0
        corrupt_tail = 0

        for idx, raw_line in enumerate(lines):
            if not raw_line.strip():
                continue
            try:
                ev = json.loads(raw_line)
            except json.JSONDecodeError:
                if idx == len(lines) - 1:
                    corrupt_tail += 1
                    break
                raise LedgerError(f"Corrupt mid-journal WAL line at {idx + 1}")

            op = ev.get("op")
            if op == "init_dag":
                for td in ev["tasks"]:
                    self._tasks[td["task_id"]] = TaskRecord(
                        task_id=td["task_id"],
                        depends_on=tuple(td["depends_on"]),
                        status=td.get("status", "pending"),
                        attempts=int(td.get("attempts", 0)),
                        max_retries=int(td.get("max_retries", 3)),
                        cursor=dict(td.get("cursor", {})),
                        artifact_hashes=dict(td.get("artifact_hashes", {})),
                        last_error=str(td.get("last_error", "")),
                        updated_at=float(td.get("updated_at", 0.0)),
                    )
            elif op == "running":
                rec = self._tasks[ev["task_id"]]
                rec.status = "running"
                rec.attempts = int(ev.get("attempts", rec.attempts))
                rec.cursor = dict(ev.get("cursor", rec.cursor))
            elif op == "cursor":
                rec = self._tasks[ev["task_id"]]
                rec.cursor = dict(ev.get("cursor", {}))
            elif op == "completed":
                rec = self._tasks[ev["task_id"]]
                rec.status = "completed"
                rec.cursor = dict(ev.get("cursor", rec.cursor))
                rec.artifact_hashes = dict(ev.get("artifact_hashes", {}))
                rec.last_error = ""
            elif op == "failed":
                rec = self._tasks[ev["task_id"]]
                rec.status = "failed"
                rec.last_error = str(ev.get("error", ""))
            replayed += 1

        invalidated: List[str] = []
        if verify_artifacts:
            for tid, rec in self._tasks.items():
                if rec.status == "running":
                    # Interrupted in-flight task must resume
                    rec.status = "pending"
                if rec.status == "completed" and rec.artifact_hashes:
                    for path_str, expected_sha in rec.artifact_hashes.items():
                        p = Path(path_str)
                        if not p.is_file() or compute_file_sha256(p) != expected_sha:
                            rec.status = "stale"
                            invalidated.append(tid)
                            break

        completed = tuple(sorted(tid for tid, r in self._tasks.items() if r.status == "completed"))
        return RecoveryReport(
            replayed_events=replayed,
            corrupt_tail_lines_ignored=corrupt_tail,
            invalidated_tasks=tuple(sorted(invalidated)),
            ready_tasks=self.ready_tasks(),
            completed_tasks=completed,
        )

    def summary(self) -> Dict[str, Any]:
        return {
            "total_tasks": len(self._tasks),
            "ready_tasks": list(self.ready_tasks()),
            "tasks": {tid: rec.to_dict() for tid, rec in self._tasks.items()},
        }
