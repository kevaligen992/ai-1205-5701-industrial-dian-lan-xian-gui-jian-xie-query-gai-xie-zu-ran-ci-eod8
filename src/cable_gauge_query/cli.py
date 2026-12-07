"""Command-line interface for cable_gauge_query (works on read-only mounts)."""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
from pathlib import Path
from typing import Sequence

from .core.cable_store import CableGaugeError
from .pipeline import CableQueryPipeline
from .server import run_http_server


def _run_with_pipeline(
    state_dir: str | None,
    config_path: str | None,
    fn,
):
    if state_dir:
        pipe = CableQueryPipeline(state_dir=Path(state_dir), config_path=config_path)
        return fn(pipe)
    with tempfile.TemporaryDirectory(prefix="cable_gauge_cli_") as tmpdir:
        pipe = CableQueryPipeline(state_dir=Path(tmpdir), config_path=config_path)
        return fn(pipe)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="cable-gauge-query",
        description="Industrial cable AWG/mm2 query rewriting, downgrade gating, and dictionary governance CLI",
    )
    parser.add_argument("--state-dir", default=None, help="Writable directory for WAL SQLite & snapshots")
    parser.add_argument("--config", default=None, help="Path to defaults JSON config")

    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run sample procurement batch demo")
    sub.add_parser("degraded", help="Run dirty/degraded edge-case diagnostics")

    rw = sub.add_parser("rewrite", help="Rewrite and rank a single procurement query")
    rw.add_argument("--query", required=True, help="Raw industrial cable query string")
    rw.add_argument("--ampacity", type=float, default=0.0, help="Required ampacity in Amperes")

    batch = sub.add_parser("batch", help="Open, process, and audit a batch procurement order")
    batch.add_argument("--input", required=True, help="JSON file with {batch_id?, policy?, items[]}")
    batch.add_argument(
        "--policy",
        default=None,
        choices=["PIN_EDITION", "CUTOVER_EDITION"],
        help="Override edition policy from the input file",
    )

    sub.add_parser("batch-demo", help="Demonstrate pinned vs system-adjudicated cutover batches")

    srv = sub.add_parser("serve", help="Start standard-library HTTP API server")
    srv.add_argument("--host", default="0.0.0.0", help="Bind host")
    srv.add_argument("--port", type=int, default=8000, help="Bind port")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "demo":
            payload = _run_with_pipeline(args.state_dir, args.config, lambda p: p.run_demo())
            print(json.dumps(payload, ensure_ascii=False, indent=2))
            return 0
        if args.command == "degraded":
            payload = _run_with_pipeline(args.state_dir, args.config, lambda p: p.run_degraded_demo())
            print(json.dumps(payload, ensure_ascii=False, indent=2))
            return 0
        if args.command == "rewrite":
            payload = _run_with_pipeline(
                args.state_dir,
                args.config,
                lambda p: p.rewrite_and_rank(args.query, required_ampacity_a=args.ampacity),
            )
            print(json.dumps(payload, ensure_ascii=False, indent=2))
            return 0
        if args.command == "serve":
            run_http_server(
                host=args.host,
                port=args.port,
                state_dir=args.state_dir,
                config_path=args.config,
            )
            return 0
        if args.command == "batch":
            payload = _run_with_pipeline(
                args.state_dir,
                args.config,
                lambda p: _run_batch_file(p, args.input, args.policy),
            )
            print(json.dumps(payload, ensure_ascii=False, indent=2))
            return 0
        if args.command == "batch-demo":
            payload = _run_with_pipeline(
                args.state_dir, args.config, lambda p: p.run_batch_governance_demo()
            )
            print(json.dumps(payload, ensure_ascii=False, indent=2))
            return 0
    except CableGaugeError as exc:
        print(json.dumps(exc.to_dict(), ensure_ascii=False, indent=2), file=sys.stderr)
        return 2
    return 1


def _run_batch_file(pipe: CableQueryPipeline, input_path: str, policy: str | None) -> dict:
    from pathlib import Path as _Path

    with _Path(input_path).open("r", encoding="utf-8") as fh:
        payload = json.load(fh)
    order = pipe.open_procurement_batch(
        items=list(payload["items"]),
        policy=policy or str(payload.get("policy", "PIN_EDITION")),
        batch_id=payload.get("batch_id"),
        pinned_edition_id=payload.get("pinned_edition_id"),
    )
    processed = pipe.process_procurement_batch(order["batch_id"])
    audit = pipe.audit_procurement_batch(order["batch_id"])
    return {"order": processed, "audit": audit}


if __name__ == "__main__":
    raise SystemExit(main())
