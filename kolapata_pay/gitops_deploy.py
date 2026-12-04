"""Bad deploys through Git, the way they happen in real life.

"Deploy Bad Pool" no longer edits the running service. It opens a pull request on the mesh
config repository that lowers ledger-service's connection pool, waits for the repository's
required checks, and merges it through GitHub's merge API (branch protection still applies).
The GitOps controller then syncs the change to the mesh, exactly like a careless hotfix would.

Configuration (environment):
    GITHUB_TOKEN          token with contents + pull-request write on the repo (required)
    GITOPS_REPO           owner/name                      (default rxxeron/kolapata-pay)
    GITOPS_PATH           manifest path                   (default k8s/istio-mesh.yaml)
    GITOPS_BRANCH         base branch                     (default main)
    BAD_DEPLOY_TIMEOUT_S  how long to wait for checks     (default 600)
"""

from __future__ import annotations

import asyncio
import base64
import os
import re
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import httpx

API = "https://api.github.com"
REPO = os.environ.get("GITOPS_REPO", "rxxeron/kolapata-pay")
PATH = os.environ.get("GITOPS_PATH", "k8s/istio-mesh.yaml")
BASE = os.environ.get("GITOPS_BRANCH", "main")
TIMEOUT_S = float(os.environ.get("BAD_DEPLOY_TIMEOUT_S", "600"))
POLL_S = 10.0

_POOL_LINE = re.compile(r"^(\s*maxConnections:\s*)(\d+)(.*)$", re.MULTILINE)


def enabled() -> bool:
    return bool(os.environ.get("GITHUB_TOKEN")) and os.environ.get("KOLAPATA_DEPLOY_VIA_GIT", "true").lower() != "false"


class DeployState:
    def __init__(self) -> None:
        self.active = False
        self.steps: List[Dict[str, Any]] = []
        self.pr_number: Optional[int] = None
        self.pr_url: Optional[str] = None
        self.merged = False
        self.error: Optional[str] = None
        self.started_at: Optional[str] = None

    def step(self, text: str) -> None:
        self.steps.append({"at": datetime.now(timezone.utc).isoformat(), "text": text})
        print(f"[bad-deploy] {text}", flush=True)

    def snapshot(self) -> Dict[str, Any]:
        return {
            "mode": "gitops",
            "active": self.active,
            "pr_number": self.pr_number,
            "pr_url": self.pr_url,
            "merged": self.merged,
            "error": self.error,
            "started_at": self.started_at,
            "steps": list(self.steps),
        }


STATE = DeployState()


def _headers() -> Dict[str, str]:
    return {
        "Authorization": f"Bearer {os.environ.get('GITHUB_TOKEN', '')}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }


async def run_bad_deploy(new_value: int = 2) -> None:
    """Open a PR lowering the pool, wait for required checks, merge it."""
    STATE.__init__()
    STATE.active = True
    STATE.started_at = datetime.now(timezone.utc).isoformat()
    branch = f"demo/bad-pool-{int(time.time())}"
    try:
        async with httpx.AsyncClient(base_url=API, headers=_headers(), timeout=20.0) as gh:
            f = await gh.get(f"/repos/{REPO}/contents/{PATH}", params={"ref": BASE})
            f.raise_for_status()
            body = f.json()
            text = base64.b64decode(body["content"]).decode("utf-8")
            match = _POOL_LINE.search(text)
            if not match:
                raise RuntimeError(f"maxConnections not found in {PATH}")
            old_value = match.group(2)
            if old_value == str(new_value):
                STATE.step(f"{PATH} already has maxConnections: {new_value}; nothing to deploy")
                return
            patched = _POOL_LINE.sub(lambda m: f"{m.group(1)}{new_value}{m.group(3)}", text, count=1)

            ref = await gh.get(f"/repos/{REPO}/git/ref/heads/{BASE}")
            ref.raise_for_status()
            (await gh.post(f"/repos/{REPO}/git/refs", json={"ref": f"refs/heads/{branch}", "sha": ref.json()["object"]["sha"]})).raise_for_status()
            message = f"hotfix: cap ledger maxConnections {old_value} -> {new_value}"
            (
                await gh.put(
                    f"/repos/{REPO}/contents/{PATH}",
                    json={
                        "message": message,
                        "content": base64.b64encode(patched.encode()).decode(),
                        "sha": body["sha"],
                        "branch": branch,
                    },
                )
            ).raise_for_status()
            STATE.step(f"Committed '{message}' on {branch}")

            pr = await gh.post(
                f"/repos/{REPO}/pulls",
                json={"title": message, "head": branch, "base": BASE, "body": "Demo bad deploy from the Kolapata Pay console."},
            )
            pr.raise_for_status()
            STATE.pr_number = pr.json()["number"]
            STATE.pr_url = pr.json()["html_url"]
            STATE.step(f"Opened PR #{STATE.pr_number}; waiting for required checks")

            deadline = time.monotonic() + TIMEOUT_S
            while time.monotonic() < deadline:
                merge = await gh.put(
                    f"/repos/{REPO}/pulls/{STATE.pr_number}/merge",
                    json={"merge_method": "merge", "commit_title": f"Merge pull request #{STATE.pr_number}: {message}"},
                )
                if merge.status_code == 200:
                    STATE.merged = True
                    STATE.step(f"Merged PR #{STATE.pr_number} ({merge.json().get('sha', '')[:7]}); GitOps controller will sync it")
                    return
                if merge.status_code not in (405, 409, 422):
                    merge.raise_for_status()
                await asyncio.sleep(POLL_S)
            raise RuntimeError(f"checks did not pass within {int(TIMEOUT_S)} s; PR #{STATE.pr_number} left open")
    except Exception as exc:  # surface on the page, never crash the gateway
        STATE.error = f"{type(exc).__name__}: {exc}"
        STATE.step(f"Failed: {STATE.error}")
    finally:
        STATE.active = False
