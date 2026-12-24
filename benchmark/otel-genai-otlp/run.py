#!/usr/bin/env python3
"""Starts a fresh local TraceLake server and runs the OTel GenAI benchmark.

    python3 benchmark/otel-genai-otlp/run.py --traces 1000 --spans-per-trace 10

Uses TRACELAKE_SERVER_BIN when set, else `target/release/tracelake-server`.
Every run gets its own temporary data directory and a free loopback port.
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_ready(base: str, child: subprocess.Popen[bytes], timeout: float = 60.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if child.poll() is not None:
            raise SystemExit(f"server exited early with code {child.returncode}")
        try:
            with urllib.request.urlopen(base + "/health", timeout=2) as response:
                body = json.loads(response.read() or b"{}")
                if body.get("status") == "ok":
                    return
        except (urllib.error.URLError, OSError, ValueError):
            pass
        time.sleep(0.1)
    raise SystemExit("server did not become ready in time")


def main(argv: list[str]) -> int:
    server_bin = os.environ.get("TRACELAKE_SERVER_BIN")
    if not server_bin:
        target_dirs = [ROOT / "target"]
        if os.environ.get("CARGO_TARGET_DIR"):
            target_dirs.append(Path(os.environ["CARGO_TARGET_DIR"]))
        for target_dir in target_dirs:
            for profile in ("release", "debug"):
                candidate = target_dir / profile / "tracelake-server"
                if candidate.exists():
                    server_bin = str(candidate)
                    break
            if server_bin:
                break
    if not server_bin or not Path(server_bin).exists():
        raise SystemExit(
            "no server binary found; build one with "
            "`cargo build --release -p tracelake-server` or set TRACELAKE_SERVER_BIN"
        )

    workdir = Path(tempfile.mkdtemp(prefix="tracelake-genai-bench-"))
    port = free_port()
    base = f"http://127.0.0.1:{port}"
    output = Path(argv[argv.index("--output") + 1]) if "--output" in argv else (
        ROOT / "target" / "otel-genai-benchmark.json"
    )
    if "--output" not in argv:
        argv = [*argv, "--output", str(output)]
    environment = {
        **os.environ,
        "TRACELAKE_ADDR": f"127.0.0.1:{port}",
        "TRACELAKE_DATA_DIR": str(workdir / "data"),
        "TRACELAKE_COMPACT_INTERVAL_MS": "0",
    }
    log_path = workdir / "server.log"
    log = log_path.open("wb")
    child = subprocess.Popen([server_bin], env=environment, stdout=log, stderr=log)
    try:
        wait_ready(base, child)
        command = [
            sys.executable,
            str(HERE / "bench.py"),
            "--server",
            base,
            *argv,
        ]
        print("running:", " ".join(command))
        completed = subprocess.run(command, check=False)
        return completed.returncode
    finally:
        child.send_signal(signal.SIGTERM)
        try:
            child.wait(timeout=30)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()
        log.close()
        if completed_ok := (child.returncode == 0):
            shutil.rmtree(workdir, ignore_errors=True)
        else:
            print(f"server exit code {child.returncode}; logs kept at {workdir}")
        del completed_ok


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
