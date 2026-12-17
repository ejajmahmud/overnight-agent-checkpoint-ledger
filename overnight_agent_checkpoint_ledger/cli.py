"""CLI entrypoint for overnight-agent-checkpoint-ledger."""
import argparse
import json
import sys
import tempfile
from pathlib import Path
from typing import Any, Dict, List, Optional

from .core import CheckpointLedger, LedgerError, TaskSpec


def _run_demo() -> Dict[str, Any]:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        wal = root / "overnight.wal.jsonl"
        art = root / "step1_output.json"
        art.write_text('{"files_indexed": 42}', encoding="utf-8")

        ledger = CheckpointLedger(wal)
        ledger.initialize_dag(
            [
                TaskSpec("scan_repo", ()),
                TaskSpec("generate_patches", ("scan_repo",)),
                TaskSpec("run_eval", ("generate_patches",)),
            ]
        )
        ledger.mark_running("scan_repo", cursor={"shard": 0})
        ledger.mark_completed("scan_repo", cursor={"shard": 4}, artifact_paths=[art])
        ledger.mark_running("generate_patches", cursor={"batch": 2})

        # Simulate crash with a truncated trailing WAL line
        with wal.open("a", encoding="utf-8") as fh:
            fh.write('{"op": "cursor", "task_id": "generate_patches"')

        resumed = CheckpointLedger(wal)
        rec = resumed.recover(verify_artifacts=True)
        return {"demo": True, "recovery": rec.to_dict(), "ledger": resumed.summary()}


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="overnight-agent-checkpoint-ledger",
        description="Recover and inspect crash-resilient overnight agent DAG checkpoints.",
    )
    parser.add_argument("--demo", action="store_true", help="Simulate overnight run, crash tail, and recovery")
    parser.add_argument("--input", type=str, help="Path to existing WAL JSONL file to recover and inspect")
    parser.add_argument("--no-verify-artifacts", action="store_true", help="Skip SHA-256 artifact checks")
    args = parser.parse_args(argv)

    try:
        if args.demo:
            out = _run_demo()
        elif args.input:
            ledger = CheckpointLedger(Path(args.input))
            rec = ledger.recover(verify_artifacts=not args.no_verify_artifacts)
            out = {"recovery": rec.to_dict(), "ledger": ledger.summary()}
        else:
            parser.error("Provide --input <wal.jsonl> or --demo")
            return 2
    except (OSError, KeyError, TypeError, ValueError, LedgerError) as exc:
        print(json.dumps({"error": str(exc)}, indent=2), file=sys.stderr)
        return 1

    print(json.dumps(out, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
