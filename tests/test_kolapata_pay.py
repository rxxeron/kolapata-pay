"""Unit & API tests for Kolapata Pay distributed microservices and LedgerStore."""

from __future__ import annotations

from pathlib import Path

from fastapi.testclient import TestClient

from kolapata_pay.db import LedgerStore
from kolapata_pay.services import app


def test_ledger_store_atomic_transfer_and_audit(tmp_path: Path, monkeypatch) -> None:
    db_file = tmp_path / "test_ledger.db"
    monkeypatch.setenv("KOLAPATA_SQLITE_PATH", str(db_file))
    store = LedgerStore(database_url="")
    assert store.provider == "sqlite"

    before = {a["account_id"]: a["balance_bdt"] for a in store.get_summary()["accounts"]}
    store.apply_transfer("rahim.udd@kolapata.pay", "sylhet-tea-mart", 500.0)
    store.record_transaction(
        {
            "tx_id": "KLP-TEST001",
            "trace_id": "trace001",
            "sender": "rahim.udd@kolapata.pay",
            "merchant": "sylhet-tea-mart",
            "amount": 500.0,
            "currency": "BDT",
            "amount_bdt": 500.0,
            "status_code": 200,
            "response_flags": "-",
            "target": "ledger-service",
            "latency_ms": 14.2,
            "error": "",
            "synthetic": False,
        }
    )
    store.record_revision(
        revision="7c21e0b",
        build_version="v2.14.0-stable",
        action="rollback",
        message="Reverted to known-good build",
        max_connections=200,
        latency_ms=18,
    )

    summary = store.get_summary()
    after = {a["account_id"]: a["balance_bdt"] for a in summary["accounts"]}
    assert after["rahim.udd@kolapata.pay"] == before["rahim.udd@kolapata.pay"] - 500.0
    assert after["sylhet-tea-mart"] == before["sylhet-tea-mart"] + 500.0
    assert summary["persisted_transactions"] == 1
    assert len(summary["revisions"]) == 1


def test_service_healthz_endpoint() -> None:
    with TestClient(app) as client:
        resp = client.get("/healthz")
        assert resp.status_code == 200
        body = resp.json()
        assert body["status"] == "ok"
        assert "service" in body
        assert "pid" in body
