"""Unit tests for overnight-agent-checkpoint-ledger."""
import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from overnight_agent_checkpoint_ledger import (
    CheckpointLedger,
    LedgerError,
    TaskSpec,
    compute_file_sha256,
)
from overnight_agent_checkpoint_ledger.cli import main as cli_main


class TestOvernightAgentCheckpointLedger(unittest.TestCase):
    def test_dag_progression_and_ready_frontier(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ledger = CheckpointLedger(Path(tmp) / "run.wal.jsonl")
            ledger.initialize_dag([TaskSpec("a", ()), TaskSpec("b", ("a",)), TaskSpec("c", ("b",))])
            self.assertEqual(ledger.ready_tasks(), ("a",))
            ledger.mark_running("a", cursor={"page": 1})
            ledger.mark_completed("a", cursor={"page": 5})
            self.assertEqual(ledger.ready_tasks(), ("b",))

    def test_crash_recovery_ignores_truncated_tail_and_resumes_inflight(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            wal = Path(tmp) / "crash.wal.jsonl"
            art = Path(tmp) / "out.txt"
            art.write_text("verified output", encoding="utf-8")

            l1 = CheckpointLedger(wal)
            l1.initialize_dag([TaskSpec("t1", ()), TaskSpec("t2", ("t1",))])
            l1.mark_completed("t1", artifact_paths=[art])
            l1.mark_running("t2", cursor={"item": 7})
            with wal.open("a", encoding="utf-8") as fh:
                fh.write('{"op":"cursor","task_id":')

            l2 = CheckpointLedger(wal)
            rec = l2.recover()
            self.assertEqual(rec.corrupt_tail_lines_ignored, 1)
            self.assertEqual(rec.completed_tasks, ("t1",))
            self.assertEqual(rec.ready_tasks, ("t2",))
            self.assertEqual(l2.get_task("t2").cursor["item"], 7)

    def test_artifact_tampering_marks_task_stale(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            wal = Path(tmp) / "art.wal.jsonl"
            art = Path(tmp) / "model.bin"
            art.write_text("v1", encoding="utf-8")

            l1 = CheckpointLedger(wal)
            l1.initialize_dag([TaskSpec("build", ()), TaskSpec("eval", ("build",))])
            l1.mark_completed("build", artifact_paths=[art])
            art.write_text("corrupted", encoding="utf-8")

            l2 = CheckpointLedger(wal)
            rec = l2.recover(verify_artifacts=True)
            self.assertEqual(rec.invalidated_tasks, ("build",))
            self.assertEqual(l2.get_task("build").status, "stale")
            self.assertEqual(rec.ready_tasks, ("build",))

    def test_cycle_and_missing_dependency_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ledger = CheckpointLedger(Path(tmp) / "bad.wal.jsonl")
            with self.assertRaises(LedgerError):
                ledger.initialize_dag([TaskSpec("a", ("b",)), TaskSpec("b", ("a",))])
            with self.assertRaises(LedgerError):
                ledger.initialize_dag([TaskSpec("a", ("nonexistent",))])

    def test_retry_budget_exhaustion_removes_from_ready(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ledger = CheckpointLedger(Path(tmp) / "retry.wal.jsonl")
            ledger.initialize_dag([TaskSpec("x", (), max_retries=1)])
            ledger.mark_running("x")
            ledger.mark_failed("x", "oom")
            self.assertEqual(ledger.ready_tasks(), ())

    def test_cli_demo_and_input(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["--demo"])
        self.assertEqual(rc, 0)
        out = json.loads(buf.getvalue())
        self.assertEqual(out["recovery"]["corrupt_tail_lines_ignored"], 1)
        self.assertEqual(out["recovery"]["completed_tasks"], ["scan_repo"])

        with tempfile.TemporaryDirectory() as tmp:
            wal = Path(tmp) / "cli.wal.jsonl"
            l1 = CheckpointLedger(wal)
            l1.initialize_dag([TaskSpec("s1", ())])
            l1.mark_completed("s1")
            buf2 = io.StringIO()
            with redirect_stdout(buf2):
                rc2 = cli_main(["--input", str(wal)])
            self.assertEqual(rc2, 0)
            self.assertEqual(json.loads(buf2.getvalue())["recovery"]["completed_tasks"], ["s1"])
