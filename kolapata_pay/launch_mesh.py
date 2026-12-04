"""Launch all 8 distributed Kolapata Pay microservices as independent HTTP processes.

Ports:
  9100  gateway-edge
  9101  payments-api
  9102  ledger-service
  9103  kyc-service
  9104  fx-rates-service
  9105  ledger-canary
  9106  fx-rates-cache
  9107  settlement-service

Run with:
    python -m kolapata_pay.launch_mesh
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from typing import List, Tuple

SERVICES: List[Tuple[str, int]] = [
    ("settlement-service", 9107),
    ("fx-rates-cache", 9106),
    ("ledger-canary", 9105),
    ("fx-rates-service", 9104),
    ("kyc-service", 9103),
    ("ledger-service", 9102),
    ("payments-api", 9101),
    ("gateway-edge", int(os.environ.get("PORT", "9100"))),
]


def main() -> None:
    procs: List[Tuple[str, int, subprocess.Popen[bytes]]] = []

    def shutdown(*_args: object) -> None:
        print("\n[kolapata-mesh] Shutting down all 8 microservices...", flush=True)
        for name, port, p in procs:
            if p.poll() is None:
                p.terminate()
        for name, port, p in procs:
            try:
                p.wait(timeout=3)
            except subprocess.TimeoutExpired:
                p.kill()
        sys.exit(0)

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    for name, port in SERVICES:
        env = os.environ.copy()
        env["SERVICE_ROLE"] = name
        cmd = [
            sys.executable,
            "-m",
            "uvicorn",
            "kolapata_pay.services:app",
            "--host",
            "0.0.0.0",
            "--port",
            str(port),
            "--log-level",
            "warning",
        ]
        p = subprocess.Popen(cmd, env=env)
        procs.append((name, port, p))
        print(f"[kolapata-mesh] Started {name:<20} http://127.0.0.1:{port}  (PID {p.pid})", flush=True)
        time.sleep(0.15)

    print("\n[kolapata-mesh] All 8 distributed microservices LIVE! UI: http://localhost:9100\n", flush=True)
    while True:
        time.sleep(2.0)


if __name__ == "__main__":
    main()

