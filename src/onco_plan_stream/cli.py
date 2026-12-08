from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path
from typing import Sequence

from onco_plan_stream.coordinator import OncoPlanReviewCoordinator
from onco_plan_stream.dose_stream_probe.service import DoseStreamProbe
from onco_plan_stream.http_api import create_http_server


def default_data_dir() -> str:
    return os.environ.get("DATA_DIR") or os.path.join(tempfile.gettempdir(), "onco_plan_stream")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="onco_plan_stream",
        description="Incremental radiotherapy plan review stream parser and OAR overdose early-interception CLI.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("demo", help="Run end-to-end clinical plan review demo workflow")
    p_demo.add_argument("--data-dir", default=default_data_dir(), help="Directory for SQLite WAL files")

    p_bench = sub.add_parser("bench", help="Run streaming throughput, P95 latency, and peak memory benchmark")
    p_bench.add_argument("--items", type=int, default=600, help="Number of clinical review frames to stream")
    p_bench.add_argument("--chunk-size", type=int, default=13, help="Chunk size in bytes")
    p_bench.add_argument("--data-dir", default=default_data_dir(), help="Directory for benchmark WAL files")

    p_fuzz = sub.add_parser("fuzz", help="Run randomized 3-way split equivalence and fault-injection verification")
    p_fuzz.add_argument("--seed", type=int, default=42, help="Deterministic PRNG seed")
    p_fuzz.add_argument("--iterations", type=int, default=40, help="Number of adversarial stream iterations")
    p_fuzz.add_argument("--data-dir", default=default_data_dir(), help="Directory for scratch WAL files")

    p_serve = sub.add_parser("serve", help="Start stdlib ThreadingHTTPServer API")
    p_serve.add_argument("--host", default="0.0.0.0", help="Bind host address")
    p_serve.add_argument("--port", type=int, default=8000, help="Bind TCP port")
    p_serve.add_argument("--data-dir", default=default_data_dir(), help="Directory for persistent SQLite WAL files")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "demo":
        coord = OncoPlanReviewCoordinator(data_dir=Path(args.data_dir))
        try:
            result = coord.run_demo()
        finally:
            coord.close()
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result.get("ok") else 1

    if args.command == "bench":
        probe = DoseStreamProbe()
        report = probe.run_benchmark(
            items=args.items,
            chunk_size=args.chunk_size,
            data_dir=Path(args.data_dir),
        )
        print(json.dumps(report.to_dict(), ensure_ascii=False, indent=2))
        return 0 if report.ok else 1

    if args.command == "fuzz":
        probe = DoseStreamProbe()
        report = probe.run_fuzz_suite(seed=args.seed, iterations=args.iterations)
        print(json.dumps(report.to_dict(), ensure_ascii=False, indent=2))
        return 0 if report.ok else 1

    if args.command == "serve":
        coord = OncoPlanReviewCoordinator(data_dir=Path(args.data_dir))
        server = create_http_server(args.host, args.port, coord)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.server_close()
            coord.close()
        return 0

    return 2


if __name__ == "__main__":
    sys.exit(main())
