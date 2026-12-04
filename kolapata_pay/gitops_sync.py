"""Minimal GitOps sync controller for the Kolapata Pay mesh (Argo CD-style).

Git is the single source of truth for mesh traffic policy. Every interval the
controller fetches the configured branch, reads the mesh manifest, and applies
the desired state to the running services. With self-heal on, any change made
out of band (for example a direct /admin/config call or a chaos endpoint) is
reverted on the next pass, the way Argo CD's selfHeal does.

Run beside the mesh:
    python -m kolapata_pay.gitops_sync

State and sync history: GET http://127.0.0.1:9108/gitops/state
"""

from __future__ import annotations

import json
import os
import subprocess
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, List, Optional

import httpx
import yaml

REPO_URL = os.environ.get("GITOPS_REPO_URL", "https://github.com/rxxeron/kolapata-pay.git")
BRANCH = os.environ.get("GITOPS_BRANCH", "main")
MANIFEST_PATH = os.environ.get("GITOPS_PATH", "k8s/istio-mesh.yaml")
INTERVAL_SECONDS = float(os.environ.get("GITOPS_INTERVAL_SECONDS", "15"))
SELF_HEAL = os.environ.get("GITOPS_SELF_HEAL", "true").lower() in ("1", "true", "yes")
CACHE_DIR = Path(os.environ.get("GITOPS_CACHE_DIR", "data/gitops-cache"))
STATE_PORT = int(os.environ.get("GITOPS_STATE_PORT", "9108"))
CONTROLLER_NAME = os.environ.get("GITOPS_CONTROLLER_NAME", "kolapata-gitops")
HISTORY_LIMIT = 50

PAYMENTS_API_URL = os.environ.get("PAYMENTS_API_URL", "http://127.0.0.1:9101")
LEDGER_CANARY_URL = os.environ.get("LEDGER_CANARY_URL", "http://127.0.0.1:9105")

# Which DestinationRule / VirtualService drives which live knob.
# The connection-pool breaker is client-side: it lives in the caller's sidecar (payments-api).
POOL_RULE_NAME = os.environ.get("GITOPS_POOL_RULE", "ledger-service")
CANARY_ROUTE_NAME = os.environ.get("GITOPS_CANARY_ROUTE", "ledger-routing")
CANARY_HOST_PREFIX = os.environ.get("GITOPS_CANARY_HOST_PREFIX", "ledger-canary")


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


class GitOpsState:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.synced_revision: Optional[str] = None
        self.synced_commit: Dict[str, Any] = {}
        self.desired: Dict[str, Any] = {}
        self.last_sync_at: Optional[str] = None
        self.last_error: Optional[str] = None
        self.history: List[Dict[str, Any]] = []

    def record(self, event: Dict[str, Any]) -> None:
        with self.lock:
            self.history.insert(0, {"at": _now(), **event})
            del self.history[HISTORY_LIMIT:]
        print(f"[gitops] {json.dumps(event)}", flush=True)

    def snapshot(self) -> Dict[str, Any]:
        with self.lock:
            return {
                "controller": CONTROLLER_NAME,
                "repo": REPO_URL,
                "branch": BRANCH,
                "path": MANIFEST_PATH,
                "self_heal": SELF_HEAL,
                "interval_seconds": INTERVAL_SECONDS,
                "synced_revision": self.synced_revision,
                "synced_commit": dict(self.synced_commit),
                "desired": dict(self.desired),
                "last_sync_at": self.last_sync_at,
                "last_error": self.last_error,
                "history": list(self.history),
            }


STATE = GitOpsState()
GIT_LOCK = threading.Lock()
CHANGES_CACHE: Dict[str, Any] = {"revision": None, "changes": []}


# ---------------------------------------------------------------------------
# Git source
# ---------------------------------------------------------------------------
def _git(*args: str) -> str:
    out = subprocess.run(
        ["git", "-C", str(CACHE_DIR), *args],
        capture_output=True,
        text=True,
        timeout=60,
        check=True,
    )
    return out.stdout


def _ensure_clone() -> None:
    if (CACHE_DIR / ".git").exists():
        return
    CACHE_DIR.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(
        ["git", "clone", "--quiet", "--no-checkout", "--branch", BRANCH, REPO_URL, str(CACHE_DIR)],
        capture_output=True,
        text=True,
        timeout=120,
        check=True,
    )


def fetch_desired() -> Dict[str, Any]:
    """Fetch the branch and return {revision, commit, manifest_text}."""
    _ensure_clone()
    _git("fetch", "--quiet", "origin", BRANCH)
    ref = f"origin/{BRANCH}"
    revision = _git("rev-parse", ref).strip()
    meta = _git("log", "-1", "--format=%H%x1f%an%x1f%ae%x1f%cn%x1f%ce%x1f%cI%x1f%s", ref).strip().split("\x1f")
    manifest_text = _git("show", f"{ref}:{MANIFEST_PATH}")
    commit = {
        "sha": meta[0],
        "author_name": meta[1],
        "author_email": meta[2],
        "committer_name": meta[3],
        "committer_email": meta[4],
        "committed_at": meta[5],
        "message": meta[6],
    }
    return {"revision": revision, "commit": commit, "manifest_text": manifest_text}


def parse_manifest(text: str) -> Dict[str, Any]:
    """Translate mesh objects into the live knobs the services expose."""
    desired: Dict[str, Any] = {}
    for doc in yaml.safe_load_all(text):
        if not isinstance(doc, dict):
            continue
        kind = doc.get("kind")
        name = (doc.get("metadata") or {}).get("name")
        spec = doc.get("spec") or {}
        if kind == "DestinationRule" and name == POOL_RULE_NAME:
            pool = ((spec.get("trafficPolicy") or {}).get("connectionPool") or {})
            tcp = pool.get("tcp") or {}
            http = pool.get("http") or {}
            if "maxConnections" in tcp:
                desired["max_connections"] = int(tcp["maxConnections"])
            if "http1MaxPendingRequests" in http:
                desired["http1_max_pending_requests"] = int(http["http1MaxPendingRequests"])
        elif kind == "VirtualService" and name == CANARY_ROUTE_NAME:
            for route in spec.get("http") or []:
                for dest in route.get("route") or []:
                    host = str((dest.get("destination") or {}).get("host", ""))
                    if host.startswith(CANARY_HOST_PREFIX):
                        desired["canary_weight_pct"] = int(dest.get("weight", 0))
    return desired


def _flatten(prefix: str, node: Any, out: Dict[str, Any]) -> None:
    if isinstance(node, dict):
        for key, value in node.items():
            _flatten(f"{prefix}.{key}" if prefix else str(key), value, out)
    elif isinstance(node, list):
        for idx, value in enumerate(node):
            _flatten(f"{prefix}[{idx}]", value, out)
    else:
        out[prefix] = node


def _objects(text: str) -> Dict[tuple, Dict[str, Any]]:
    objs: Dict[tuple, Dict[str, Any]] = {}
    for doc in yaml.safe_load_all(text or ""):
        if not isinstance(doc, dict):
            continue
        key = (str(doc.get("kind", "")), str((doc.get("metadata") or {}).get("name", "")))
        leaves: Dict[str, Any] = {}
        _flatten("", doc.get("spec") or {}, leaves)
        objs[key] = leaves
    return objs


def _manifest_at(rev: str) -> str:
    try:
        return _git("show", f"{rev}:{MANIFEST_PATH}")
    except subprocess.CalledProcessError:
        return ""


CHANGE_LIMIT = int(os.environ.get("GITOPS_CHANGE_LIMIT", "20"))


def list_manifest_changes() -> List[Dict[str, Any]]:
    """Recent commits on the branch that touched the manifest, with field-level diffs."""
    _ensure_clone()
    ref = f"origin/{BRANCH}"
    log = _git(
        "log", f"-{CHANGE_LIMIT}", "--format=%H%x1f%P%x1f%an%x1f%ae%x1f%cn%x1f%ce%x1f%cI%x1f%s", ref, "--", MANIFEST_PATH
    ).strip()
    changes: List[Dict[str, Any]] = []
    for line in filter(None, log.splitlines()):
        sha, parents, an, ae, cn, ce, when, subject = line.split("")
        parent = parents.split()[0] if parents else ""
        before = _objects(_manifest_at(parent)) if parent else {}
        after = _objects(_manifest_at(sha))
        for key in sorted(set(before) | set(after)):
            old_leaves, new_leaves = before.get(key, {}), after.get(key, {})
            for field_path in sorted(set(old_leaves) | set(new_leaves)):
                if old_leaves.get(field_path) == new_leaves.get(field_path):
                    continue
                changes.append(
                    {
                        "sha": sha,
                        "author_name": an,
                        "author_email": ae,
                        "committer_name": cn,
                        "committer_email": ce,
                        "committed_at": when,
                        "message": subject,
                        "path": MANIFEST_PATH,
                        "object_kind": key[0],
                        "object_name": key[1],
                        "field": field_path,
                        "previous_value": "" if old_leaves.get(field_path) is None else str(old_leaves.get(field_path)),
                        "current_value": "" if new_leaves.get(field_path) is None else str(new_leaves.get(field_path)),
                    }
                )
    return changes


# ---------------------------------------------------------------------------
# Apply / drift detection
# ---------------------------------------------------------------------------
def _live_payments_config(client: httpx.Client) -> Dict[str, Any]:
    resp = client.get(f"{PAYMENTS_API_URL}/healthz")
    resp.raise_for_status()
    return resp.json()


def _apply(client: httpx.Client, desired: Dict[str, Any], revision: str) -> Dict[str, Any]:
    body: Dict[str, Any] = {"git_revision": revision[:7], "build_version": f"gitops@{revision[:7]}"}
    for key in ("max_connections", "canary_weight_pct"):
        if key in desired:
            body[key] = desired[key]
    resp = client.post(f"{PAYMENTS_API_URL}/admin/config", json=body)
    resp.raise_for_status()
    return body


def _drift(live: Dict[str, Any], desired: Dict[str, Any]) -> Dict[str, Any]:
    drift: Dict[str, Any] = {}
    for key in ("max_connections", "canary_weight_pct"):
        if key in desired and key in live and live[key] != desired[key]:
            drift[key] = {"live": live[key], "desired": desired[key]}
    return drift


def sync_once(client: httpx.Client) -> None:
    source = fetch_desired()
    revision = source["revision"]
    desired = parse_manifest(source["manifest_text"])
    live = _live_payments_config(client)

    with STATE.lock:
        previous_revision = STATE.synced_revision

    if revision != previous_revision:
        applied = _apply(client, desired, revision)
        STATE.record(
            {
                "event": "sync",
                "revision": revision,
                "previous_revision": previous_revision,
                "author": source["commit"]["author_email"],
                "committer": source["commit"]["committer_email"],
                "message": source["commit"]["message"],
                "applied": applied,
                "result": "Succeeded",
            }
        )
    else:
        drift = _drift(live, desired)
        if drift and SELF_HEAL:
            applied = _apply(client, desired, revision)
            STATE.record(
                {
                    "event": "self_heal",
                    "revision": revision,
                    "drift": drift,
                    "applied": applied,
                    "result": "Reverted out-of-band change",
                }
            )
        elif drift:
            STATE.record({"event": "out_of_sync", "revision": revision, "drift": drift})

    if CHANGES_CACHE["revision"] != revision:
        # Refresh the field-level history while we already hold the git lock, so
        # /gitops/changes can answer instantly from the cache.
        CHANGES_CACHE["changes"] = list_manifest_changes()
        CHANGES_CACHE["revision"] = revision

    with STATE.lock:
        STATE.synced_revision = revision
        STATE.synced_commit = source["commit"]
        STATE.desired = desired
        STATE.last_sync_at = _now()
        STATE.last_error = None


def run_loop(stop: threading.Event) -> None:
    with httpx.Client(timeout=10.0) as client:
        while not stop.is_set():
            try:
                with GIT_LOCK:
                    sync_once(client)
            except Exception as exc:  # keep the controller alive; surface the error in state
                with STATE.lock:
                    STATE.last_error = f"{type(exc).__name__}: {exc}"
                print(f"[gitops] sync error: {exc}", flush=True)
            stop.wait(INTERVAL_SECONDS)


# ---------------------------------------------------------------------------
# State endpoint
# ---------------------------------------------------------------------------
class _StateHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:  # noqa: N802
        route = self.path.rstrip("/")
        if route in ("/gitops/state", "/healthz"):
            body: Any = STATE.snapshot()
        elif route == "/gitops/changes":
            body = {
                "repo": REPO_URL,
                "branch": BRANCH,
                "path": MANIFEST_PATH,
                "revision": CHANGES_CACHE["revision"],
                "changes": list(CHANGES_CACHE["changes"]),
            }
        else:
            self.send_response(404)
            self.end_headers()
            return
        payload = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, *_args: Any) -> None:
        return


def main() -> None:
    stop = threading.Event()
    worker = threading.Thread(target=run_loop, args=(stop,), daemon=True)
    worker.start()
    server = ThreadingHTTPServer(("127.0.0.1", STATE_PORT), _StateHandler)
    print(
        f"[gitops] {CONTROLLER_NAME} watching {REPO_URL}@{BRANCH}:{MANIFEST_PATH} "
        f"every {INTERVAL_SECONDS:g}s (self_heal={SELF_HEAL}); state on :{STATE_PORT}",
        flush=True,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        server.server_close()


if __name__ == "__main__":
    main()
