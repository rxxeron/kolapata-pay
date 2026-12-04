"""Tests for Database-per-Service isolated domain stores in Kolapata Pay."""

from __future__ import annotations

from pathlib import Path

from kolapata_pay.stores import (
    FxCacheStore,
    KycProfileStore,
    LedgerJournalStore,
    PaymentsIntentStore,
    SettlementOutboxStore,
)


def test_payments_intent_idempotency(tmp_path: Path) -> None:
    store = PaymentsIntentStore(database_url="", sqlite_path=str(tmp_path / "payments.db"))
    store.upsert_intent(
        {
            "idempotency_key": "idem-001",
            "tx_id": "KLP-AAA111",
            "trace_id": "t1",
            "sender": "rahim.udd@kolapata.pay",
            "merchant": "sylhet-tea-mart",
            "amount": 1000.0,
            "currency": "BDT",
            "amount_bdt": 1000.0,
            "saga_state": "COMMITTED",
            "status_code": 200,
        }
    )
    found = store.get_by_idempotency_key("idem-001")
    assert found is not None
    assert found["tx_id"] == "KLP-AAA111"
    assert found["saga_state"] == "COMMITTED"
    assert store.count() == 1


def test_ledger_double_entry_journal(tmp_path: Path) -> None:
    store = LedgerJournalStore(database_url="", sqlite_path=str(tmp_path / "ledger.db"))
    before = {a["account_id"]: a["balance_bdt"] for a in store.stats()["accounts"]}
    store.apply_double_entry_transfer("KLP-BBB222", "rahim.udd@kolapata.pay", "sylhet-tea-mart", 750.0)
    st = store.stats()
    after = {a["account_id"]: a["balance_bdt"] for a in st["accounts"]}
    assert after["rahim.udd@kolapata.pay"] == before["rahim.udd@kolapata.pay"] - 750.0
    assert after["sylhet-tea-mart"] == before["sylhet-tea-mart"] + 750.0
    assert st["journal_entries"] == 2  # 1 DEBIT + 1 CREDIT


def test_kyc_profile_lookup(tmp_path: Path) -> None:
    store = KycProfileStore(database_url="", sqlite_path=str(tmp_path / "kyc.db"))
    prof = store.verify_account("rahim.udd@kolapata.pay")
    assert prof["verified"] is True
    assert prof["tier"] == "TIER_2_FULL"
    assert prof["aml_status"] == "CLEAR"


def test_fx_cache_ttl_hit_and_miss() -> None:
    cache = FxCacheStore(redis_url="", ttl_seconds=30)
    assert cache.get_rate("USD") is None
    assert cache.misses == 1
    cache.set_rate("USD", 119.5)
    assert cache.get_rate("USD") == 119.5
    assert cache.hits == 1


def test_settlement_outbox_enqueue_and_drain(tmp_path: Path) -> None:
    store = SettlementOutboxStore(database_url="", sqlite_path=str(tmp_path / "settlement.db"))
    sid = store.enqueue("KLP-CCC333", "sylhet-tea-mart", 1200.0)
    assert sid.startswith("STL-")
    assert store.stats()["queued"] == 1
    drained = store.drain_queued()
    assert drained == 1
    assert store.stats()["queued"] == 0
    assert store.stats()["settled"] == 1
