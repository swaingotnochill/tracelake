#!/usr/bin/env python3
"""Runs the whole OTLP check from a clean checkout and prints PASS or FAIL.

    examples/otlp-agent/run.py            # everything, then stop the servers
    examples/otlp-agent/run.py --keep     # leave one server up and print a viewer link

Steps: find or build tracelake-server; start four servers on free ports with
temporary data directories (plain; with tenant tokens; with a low OTLP rate
limit and the environment fallbacks; read-only on the plain one's data);
create a venv here and install requirements.txt; run agent.py in protobuf and
in gzipped JSON (1000 spans each) and once with a tenant token; run verify.py;
print a summary; stop the servers.

Needs python3 (3.10 or newer) and, unless TRACELAKE_SERVER_BIN names a built
server, cargo. --keep also builds the web viewer with npm when
tracelake-ui/dist is missing.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
VENV = HERE / ".venv"


def log(message: str) -> None:
    print(f"run: {message}", flush=True)


def run(cmd, **kwargs) -> subprocess.CompletedProcess:
    log("$ " + " ".join(str(c) for c in cmd))
    return subprocess.run([str(c) for c in cmd], **kwargs)


def server_binary() -> Path:
    if os.environ.get("TRACELAKE_SERVER_BIN"):
        path = Path(os.environ["TRACELAKE_SERVER_BIN"]).expanduser()
        if not path.is_file():
            sys.exit(f"run: TRACELAKE_SERVER_BIN={path} does not exist")
        return path
    env = dict(os.environ)
    cargo_bin = Path.home() / ".cargo" / "bin"
    env["PATH"] = f"{cargo_bin}{os.pathsep}{env.get('PATH', '')}"
    if shutil.which("cargo", path=env["PATH"]) is None:
        sys.exit("run: cargo not found; install Rust or set TRACELAKE_SERVER_BIN to a built tracelake-server")
    log("building tracelake-server (release; the first build takes several minutes)")
    if run(["cargo", "build", "--release", "-p", "tracelake-server"], cwd=ROOT, env=env).returncode:
        sys.exit("run: cargo build failed")
    target = Path(os.environ.get("CARGO_TARGET_DIR") or "target")
    binary = (ROOT / target if not target.is_absolute() else target) / "release" / "tracelake-server"
    if not binary.is_file():
        sys.exit(f"run: cargo built, but {binary} is missing; set TRACELAKE_SERVER_BIN to the built server")
    return binary


def venv_python() -> Path:
    python = VENV / "bin" / "python"
    requirements = (HERE / "requirements.txt").read_bytes()
    stamp = VENV / ".requirements.sha256"
    digest = hashlib.sha256(requirements).hexdigest()
    if python.exists() and stamp.exists() and stamp.read_text() == digest:
        return python
    log(f"creating {VENV} and installing requirements.txt")
    if not python.exists() and run([sys.executable, "-m", "venv", VENV]).returncode:
        sys.exit("run: python3 -m venv failed (on Debian/Ubuntu: apt install python3-venv)")
    if run([python, "-m", "pip", "install", "-q", "-r", HERE / "requirements.txt"]).returncode:
        sys.exit("run: pip install failed")
    stamp.write_text(digest)
    return python


class Ports:
    def __init__(self, spec: str | None):
        self.candidates = None
        if spec:
            low, _, high = spec.partition("-")
            self.candidates = list(range(int(low), int(high or low) + 1))

    def take(self) -> int:
        for port in self.candidates or [0]:
            with socket.socket() as sock:
                try:
                    sock.bind(("127.0.0.1", port))
                except OSError:
                    continue
                chosen = sock.getsockname()[1]
            if self.candidates:
                self.candidates.remove(port)
            return chosen
        sys.exit("run: no free port in the given range")


class Server:
    def __init__(self, name: str, binary: Path, port: int, data_dir: Path, logs: Path, env: dict, detach: bool = False):
        self.name, self.port, self.data_dir = name, port, data_dir
        self.url = f"http://127.0.0.1:{port}"
        self.log_path = logs / f"{name}.log"
        full_env = {k: v for k, v in os.environ.items() if not k.startswith("TRACELAKE_")}
        full_env.update(
            {
                "TRACELAKE_ADDR": f"127.0.0.1:{port}",
                "TRACELAKE_DATA_DIR": str(data_dir),
                "TRACELAKE_UI_DIR": str(ROOT / "tracelake-ui" / "dist"),
                **env,
            }
        )
        data_dir.mkdir(parents=True, exist_ok=True)
        self.env = env
        with open(self.log_path, "wb") as out:
            self.proc = subprocess.Popen(
                [str(binary)],
                env=full_env,
                cwd=ROOT,
                stdout=out,
                stderr=subprocess.STDOUT,
                stdin=subprocess.DEVNULL,
                start_new_session=detach,
            )
        log(
            f"started {name} server pid {self.proc.pid} on {self.url}, data {data_dir}"
            + "".join(f", {k}={v}" for k, v in env.items() if "TOKEN" not in k)
        )

    def wait_ready(self, token: str | None = None, timeout: float = 90) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                sys.exit(
                    f"run: {self.name} server exited with {self.proc.returncode}; see {self.log_path}:\n{self.log_path.read_text()[-2000:]}"
                )
            request = urllib.request.Request(
                self.url + "/v1/namespaces", headers={"Authorization": f"Bearer {token}"} if token else {}
            )
            try:
                with urllib.request.urlopen(request, timeout=2) as response:
                    if response.status == 200:
                        return
            except OSError:
                pass
            time.sleep(0.2)
        sys.exit(f"run: {self.name} server not ready after {timeout:.0f}s; see {self.log_path}")

    def stop(self) -> None:
        if self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()


def build_viewer() -> bool:
    if (ROOT / "tracelake-ui" / "dist" / "index.html").exists():
        return True
    if shutil.which("npm") is None:
        log("npm not found: the viewer is not built (cd tracelake-ui && npm ci && npm run build)")
        return False
    ui = ROOT / "tracelake-ui"
    ok = (
        run(["npm", "ci", "--no-audit", "--no-fund"], cwd=ui).returncode == 0
        and run(["npm", "run", "build"], cwd=ui).returncode == 0
    )
    if not ok:
        log("building the viewer failed; the API still works")
    return ok


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument(
        "--keep", action="store_true", help="leave the plain server running and print a viewer link to an agent trace"
    )
    parser.add_argument("--spans", type=int, default=1000, help="spans per agent run [1000]")
    parser.add_argument("--ports", help="take ports from this range, e.g. 18500-18519 [any free port]")
    parser.add_argument(
        "--workdir", type=Path, help="where data, logs and request dumps go [a new temporary directory]"
    )
    args = parser.parse_args()

    started = time.monotonic()
    work = args.workdir or Path(tempfile.mkdtemp(prefix="tracelake-otlp-"))
    work.mkdir(parents=True, exist_ok=True)
    logs = work / "logs"
    logs.mkdir(exist_ok=True)
    log(f"work directory {work}")

    binary = server_binary()
    log(f"server binary {binary}")
    python = venv_python()
    viewer = build_viewer() if args.keep else False

    ports = Ports(args.ports)
    tokens = {"acme": secrets.token_hex(8), "globex": secrets.token_hex(8), "acme-read": secrets.token_hex(8)}
    admin = secrets.token_hex(8)
    rate, burst = 20, 40
    servers: list[Server] = []
    steps: list[tuple[str, bool, str]] = []
    try:
        plain = Server(
            "plain",
            binary,
            ports.take(),
            work / "data-plain",
            logs,
            {"TRACELAKE_COMPACT_INTERVAL_MS": "0"},
            detach=args.keep,
        )
        servers.append(plain)
        token_server = Server(
            "tokens",
            binary,
            ports.take(),
            work / "data-tokens",
            logs,
            {
                "TRACELAKE_API_TOKEN": admin,
                "TRACELAKE_TENANT_TOKENS": f"acme:{tokens['acme']},globex:{tokens['globex']},acme:{tokens['acme-read']}:read",
            },
        )
        servers.append(token_server)
        rate_server = Server(
            "ratelimit",
            binary,
            ports.take(),
            work / "data-ratelimit",
            logs,
            {
                "TRACELAKE_OTLP_SPANS_PER_SECOND": str(rate),
                "TRACELAKE_OTLP_BURST_SPANS": str(burst),
                "TRACELAKE_OTLP_TENANT": "env-tenant",
                "TRACELAKE_OTLP_NAMESPACE": "env-namespace",
            },
        )
        servers.append(rate_server)
        plain.wait_ready()
        token_server.wait_ready(admin)
        rate_server.wait_ready()
        readonly = Server("readonly", binary, ports.take(), plain.data_dir, logs, {"TRACELAKE_READ_ONLY": "1"})
        servers.append(readonly)
        readonly.wait_ready()

        agent = [python, HERE / "agent.py", "--spans", args.spans]
        dumps = {}
        for fmt, extra in (("protobuf", []), ("json", ["--gzip"])):
            dumps[fmt] = work / f"dump-{fmt}"
            shutil.rmtree(dumps[fmt], ignore_errors=True)
            result = run(
                agent
                + [
                    "--format",
                    fmt,
                    *extra,
                    "--endpoint",
                    plain.url + "/otlp/v1/traces",
                    "--namespace",
                    f"support-agent-{fmt}",
                    "--dump-dir",
                    dumps[fmt],
                ]
            )
            steps.append(
                (
                    f"agent, {fmt}{' + gzip' if extra else ''}, {args.spans} spans",
                    result.returncode == 0,
                    f"exit {result.returncode}",
                )
            )
        dumps["token"] = work / "dump-token"
        shutil.rmtree(dumps["token"], ignore_errors=True)
        result = run(
            [
                python,
                HERE / "agent.py",
                "--spans",
                200,
                "--seed",
                2,
                "--gzip",
                "--tenant",
                "acme",
                "--token",
                tokens["acme"],
                "--endpoint",
                token_server.url + "/otlp/v1/traces",
                "--dump-dir",
                dumps["token"],
            ]
        )
        steps.append(("agent with a tenant token, 200 spans", result.returncode == 0, f"exit {result.returncode}"))

        result = run(
            [
                python,
                HERE / "verify.py",
                "--server",
                plain.url,
                "--spans",
                args.spans,
                "--protobuf-dump",
                dumps["protobuf"],
                "--json-dump",
                dumps["json"],
                "--token-server",
                token_server.url,
                "--admin-token",
                admin,
                "--token-dump",
                dumps["token"],
                "--tenant-tokens",
                ",".join(f"{k}={v}" for k, v in tokens.items()),
                "--rate-server",
                rate_server.url,
                "--rate",
                rate,
                "--burst",
                burst,
                "--env-tenant",
                "env-tenant",
                "--env-namespace",
                "env-namespace",
                "--readonly-server",
                readonly.url,
            ],
            stdout=subprocess.PIPE,
            text=True,
        )
        print(result.stdout, end="")
        (logs / "verify.txt").write_text(result.stdout)
        last = [line for line in result.stdout.splitlines() if line.startswith("verify:")]
        steps.append(("verify.py", result.returncode == 0, last[-1] if last else f"exit {result.returncode}"))

        link = None
        if args.keep:
            summary = json.loads((dumps["protobuf"] / "summary.json").read_text())
            pick = max(
                (t for t in summary["traces"] if not t["failed"]),
                key=lambda t: t["spans"],
                default=summary["traces"][0],
            )
            link = f"{plain.url}/ui/t/{summary['tenant']}/{summary['namespace']}/trace/{pick['trace_id']}"
    finally:
        for server in servers:
            if not (args.keep and server is servers[0]):
                server.stop()

    passed = all(ok for _, ok, _ in steps)
    print("\n==== summary ====")
    for name, ok, detail in steps:
        print(f"{'PASS' if ok else 'FAIL'}  {name}: {detail}")
    print(
        f"{'PASS' if passed else 'FAIL'}  overall ({time.monotonic() - started:.0f}s; logs and request dumps in {work})"
    )
    if args.keep:
        print(f"\nThe plain server is still running (pid {servers[0].proc.pid}, data {servers[0].data_dir}).")
        print(
            f"Open an agent trace in the viewer:\n  {link}"
            + ("" if viewer else "\n  (the viewer is not built: cd tracelake-ui && npm ci && npm run build)")
        )
        print(f"Stop the server with: kill {servers[0].proc.pid}")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
