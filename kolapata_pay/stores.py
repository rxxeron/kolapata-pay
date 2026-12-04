"""Database-per-Service storage adapters for Kolapata Pay's 8 microservices.

Each domain service owns its own isolated store (configurable via dedicated env vars
for Neon PostgreSQL, CockroachDB Serverless, Supabase, or Upstash Redis, with automatic
per-service SQLite / in-memory TTL fallbacks for zero-config local runs):

  - payments-api       -> PaymentsIntentStore   (PAYMENTS_DATABASE_URL / DATABASE_URL / data/payments.db)
  - ledger-service     -> LedgerJournalStore    (LEDGER_DATABASE_URL   / DATABASE_URL / data/ledger.db)
  - kyc-service        -> KycProfileStore       (KYC_DATABASE_URL      / DATABASE_URL / data/kyc.db)
  - fx-rates-cache     -> FxCacheStore          (FX_REDIS_URL          / in-memory TTL cache)
  - settlement-service -> SettlementOutboxStore (SETTLEMENT_DATABASE_URL / DATABASE_URL / data/settlement.db)
"""

from __future__ import annotations

import os
import secrets
import sqlite3
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

try:
    import psycopg2
    import psycopg2.extras
except ImportError:
    psycopg2 = None  # type: ignore[assignment]

try:
    import redis as redis_lib
except ImportError:
    redis_lib = None  # type: ignore[assignment]


SEED_ACCOUNTS: List[tuple[str, str, float]] = [
    ("rahim.udd@kolapata.pay", "customer", 250000.00),
    ("farhana.k@kolapata.pay", "customer", 180000.00),
    ("tanvir.h@kolapata.pay", "customer", 95000.00),
    ("sylhet-tea-mart", "merchant", 500000.00),
    ("dhaka-metro-rail", "merchant", 840000.00),
    ("chattogram-port-pay", "merchant", 620000.00),
]

SEED_KYC_PROFILES: List[tuple[str, str, bool, float, float, str]] = [
    ("rahim.udd@kolapata.pay", "TIER_2_FULL", True, 0.03, 500000.0, "CLEAR"),
    ("farhana.k@kolapata.pay", "TIER_2_FULL", True, 0.05, 500000.0, "CLEAR"),
    ("tanvir.h@kolapata.pay", "TIER_1_BASIC", True, 0.08, 150000.0, "CLEAR"),
]


class _BaseSqlStore:
    """Shared PostgreSQL (Neon / CockroachDB / Local) + isolated SQLite base."""

    def __init__(self, env_key: str, default_sqlite: str, database_url: Optional[str] = None) -> None:
        raw = (
            database_url
            if database_url is not None
            else (os.environ.get(env_key) or os.environ.get("DATABASE_URL") or "")
        ).strip()
        if raw.startswith("postgres://"):
            raw = "postgresql://" + raw[len("postgres://") :]
        self.database_url = raw
        self.is_postgres = self.database_url.startswith("postgresql://") and psycopg2 is not None
        if self.is_postgres:
            if "cockroachlabs.cloud" in self.database_url:
                self.provider = "cockroachdb"
            elif "neon.tech" in self.database_url:
                self.provider = "postgresql-neon"
            else:
                self.provider = "postgresql"
        else:
            self.provider = "sqlite"
        self.sqlite_path = Path(default_sqlite)
        self._lock = threading.Lock()
        self._cached_pg_conn: Any = None

    def _pg_connect(self) -> Any:
        # Reuse persistent TLS connection to Neon / CockroachDB (avoids 1s+ TLS handshake per query)
        if self._cached_pg_conn is not None and getattr(self._cached_pg_conn, "closed", 1) == 0:
            try:
                with self._cached_pg_conn.cursor() as cur:
                    cur.execute("SELECT 1")
                return self._cached_pg_conn
            except Exception:
                try:
                    self._cached_pg_conn.close()
                except Exception:
                    pass
                self._cached_pg_conn = None
        url = self.database_url
        if ("neon.tech" in url or "cockroachlabs.cloud" in url) and "sslmode=" not in url:
            sep = "&" if "?" in url else "?"
            url = f"{url}{sep}sslmode=require"
        self._cached_pg_conn = psycopg2.connect(url, connect_timeout=10)
        return self._cached_pg_conn

    def _sqlite_connect(self) -> sqlite3.Connection:
        self.sqlite_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(self.sqlite_path), timeout=10.0)
        conn.row_factory = sqlite3.Row
        return conn


# ---------------------------------------------------------------------------
# 1. PAYMENTS-API STORE: Idempotency Keys & Payment Saga State
# ---------------------------------------------------------------------------
class PaymentsIntentStore(_BaseSqlStore):
    def __init__(self, database_url: Optional[str] = None, sqlite_path: str = "data/payments_intents.db") -> None:
        super().__init__("PAYMENTS_DATABASE_URL", sqlite_path, database_url)
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            if self.is_postgres:
                with self._pg_connect() as conn, conn.cursor() as cur:
                    cur.execute(
                        """
                        CREATE TABLE IF NOT EXISTS payments_intents (
                            idempotency_key TEXT PRIMARY KEY,
                            tx_id TEXT NOT NULL,
                            trace_id TEXT NOT NULL,
                            sender TEXT NOT NULL,
                            merchant TEXT NOT NULL,
                            amount DOUBLE PRECISION NOT NULL,
                            currency TEXT NOT NULL,
                            amount_bdt DOUBLE PRECISION NOT NULL,
                            saga_state TEXT NOT NULL,
                            status_code INTEGER NOT NULL,
                            response_flags TEXT NOT NULL DEFAULT '-',
                            target_service TEXT NOT NULL DEFAULT 'ledger-service',
                            error_message TEXT NOT NULL DEFAULT '',
                            created_at TIMESTAMPTZ NOT NULL,
                            updated_at TIMESTAMPTZ NOT NULL
                        );
                        """
                    )
                    conn.commit()
            else:
                with self._sqlite_connect() as conn:
                    conn.execute(
                        """
                        CREATE TABLE IF NOT EXISTS payments_intents (
                            idempotency_key TEXT PRIMARY KEY,
                            tx_id TEXT NOT NULL,
                            trace_id TEXT NOT NULL,
                            sender TEXT NOT NULL,
                            merchant TEXT NOT NULL,
                            amount REAL NOT NULL,
                            currency TEXT NOT NULL,
                            amount_bdt REAL NOT NULL,
                            saga_state TEXT NOT NULL,
                            status_code INTEGER NOT NULL,
                            response_flags TEXT NOT NULL DEFAULT '-',
                            target_service TEXT NOT NULL DEFAULT 'ledger-service',
                            error_message TEXT NOT NULL DEFAULT '',
                            created_at TEXT NOT NULL,
                            updated_at TEXT NOT NULL
                        );
                        """
                    )
                    conn.commit()

    def get_by_idempotency_key(self, key: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            if self.is_postgres:
                with self._pg_connect() as conn, conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                    cur.execute("SELECT * FROM payments_intents WHERE idempotency_key = %s", (key,))
                    row = cur.fetchone()
                    return dict(row) if row else None
            with self._sqlite_connect() as conn:
                row = conn.execute("SELECT * FROM payments_intents WHERE idempotency_key = ?", (key,)).fetchone()
                return dict(row) if row else None

    def upsert_intent(self, intent: Dict[str, Any]) -> None:
        now = datetime.now(timezone.utc).isoformat()
        vals = (
            str(intent["idempotency_key"]),
            str(intent["tx_id"]),
            str(intent.get("trace_id", "")),
            str(intent.get("sender", "")),
            str(intent.get("merchant", "")),
            float(intent.get("amount", 0.0)),
            str(intent.get("currency", "BDT")),
            float(intent.get("amount_bdt", 0.0)),
            str(intent.get("saga_state", "PENDING")),
            int(intent.get("status_code", 200)),
            str(intent.get("response_flags", "-")),
            str(intent.get("target_service", "ledger-service")),
            str(intent.get("error_message", "")),
            now,
            now,
        )
        with self._lock:
            if self.is_postgres:
                with self._pg_connect() as conn, conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO payments_intents
                        (idempotency_key, tx_id, trace_id, sender, merchant, amount, currency, amount_bdt,
                         saga_state, status_code, response_flags, target_service, error_message, created_at, updated_at)
                        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                        ON CONFLICT (idempotency_key) DO UPDATE SET
                            saga_state = EXCLUDED.saga_state,
                            status_code = EXCLUDED.status_code,
                            response_flags = EXCLUDED.response_flags,
                            target_service = EXCLUDED.target_service,
                            error_message = EXCLUDED.error_message,
                            updated_at = EXCLUDED.updated_at
                        """,
                        vals,
                    )
                    conn.commit()
            else:
                with self._sqlite_connect() as conn:
                    conn.execute(
                        """
                        INSERT INTO payments_intents
                        (idempotency_key, tx_id, trace_id, sender, merchant, amount, currency, amount_bdt,
                         saga_state, status_code, response_flags, target_service, error_message, created_at, updated_at)
                        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                        ON CONFLICT(idempotency_key) DO UPDATE SET
                            saga_state = excluded.saga_state,
                            status_code = excluded.status_code,
                            response_flags = excluded.response_flags,
                            target_service = excluded.target_service,
                            error_message = excluded.error_message,
                            updated_at = excluded.updated_at
                        """,
                        vals,
                    )
                    conn.commit()

    def count(self) -> int:
        with self._lock:
            if self.is_postgres:
                with self._pg_connect() as conn, conn.cursor() as cur:
                    cur.execute("SELECT COUNT(*) FROM payments_intents")
                    return int(cur.fetchone()[0])
            with self._sqlite_connect() as conn:
                return int(conn.execute("SELECT COUNT(*) FROM payments_intents").fetchone()[0])


# ---------------------------------------------------------------------------
# 2. LEDGER-SERVICE STORE: Double-Entry ACID Journal & Account Balances
# ---------------------------------------------------------------------------
class LedgerJournalStore(_BaseSqlStore):
    def __init__(self, database_url: Optional[str] = None, sqlite_path: str = "data/ledger.db") -> None:
        super().__init__("LEDGER_DATABASE_URL", sqlite_path, database_url)
        self._init_schema()

    def _init_schema(self) -> None:
        now = datetime.now(timezone.utc).isoformat()
        with self._lock:
            if self.is_postgres:
                with self._pg_connect() as conn, conn.cursor() as cur:
                    cur.execute(
                        """
                        CREATE TABLE IF NOT EXISTS ledger_accounts (
                            account_id TEXT PRIMARY KEY,
                            account_type TEXT NOT NULL,
                            balance_bdt DOUBLE PRECISION NOT NULL,
                            updated_at TIMESTAMPTZ NOT NULL
                        );
                        CREATE TABLE IF NOT EXISTS ledger_entries (
                            entry_id TEXT PRIMARY KEY,
                            tx_id TEXT NOT NULL,
                            account_id TEXT NOT NULL,
                            direction TEXT NOT NULL,
                            amount_bdt DOUBLE PRECISION NOT NULL,
                            created_at TIMESTAMPTZ NOT NULL
                        );
                        """
                    )
                    for acct_id, acct_type, bal in SEED_ACCOUNTS:
                        cur.execute(
                            """
                            INSERT INTO ledger_accounts (account_id, account_type, balance_bdt, updated_at)
                            VALUES (%s, %s, %s, %s) ON CONFLICT (account_id) DO NOTHING
                            """,
                            (acct_id, acct_type, bal, now),
                        )
                    conn.commit()
            else:
                with self._sqlite_connect() as conn:
                    conn.executescript(
                        """
                        CREATE TABLE IF NOT EXISTS ledger_accounts (
                            account_id TEXT PRIMARY KEY,
                            account_type TEXT NOT NULL,
                            balance_bdt REAL NOT NULL,
                            updated_at TEXT NOT NULL
                        );
                        CREATE TABLE IF NOT EXISTS ledger_entries (
                            entry_id TEXT PRIMARY KEY,
                            tx_id TEXT NOT NULL,
                            account_id TEXT NOT NULL,
                            direction TEXT NOT NULL,
                            amount_bdt REAL NOT NULL,
                            created_at TEXT NOT NULL
                        );
                        """
                    )
                    for acct_id, acct_type, bal in SEED_ACCOUNTS:
                        conn.execute(
                            "INSERT OR IGNORE INTO ledger_accounts VALUES (?, ?, ?, ?)",
                            (acct_id, acct_type, bal, now),
                        )
                    conn.commit()

    def apply_double_entry_transfer(self, tx_id: str, sender: str, merchant: str, amount_bdt: float) -> None:
        """Atomically write debit + credit journal entries and update both account balances."""
        now = datetime.now(timezone.utc).isoformat()
        debit_id = f"ENT-{secrets.token_hex(4).upper()}-DR"
        credit_id = f"ENT-{secrets.token_hex(4).upper()}-CR"
        with self._lock:
            if self.is_postgres:
                with self._pg_connect() as conn, conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO ledger_accounts (account_id, account_type, balance_bdt, updated_at)
                        VALUES (%s, 'customer', 100000.0, %s)
                        ON CONFLICT (account_id) DO UPDATE
                        SET balance_bdt = ROUND((ledger_accounts.balance_bdt - %s)::numeric, 2), updated_at = %s
                        """,
                        (sender, now, amount_bdt, now),
                    )
                    cur.execute(
                        """
                        INSERT INTO ledger_accounts (account_id, account_type, balance_bdt, updated_at)
                        VALUES (%s, 'merchant', %s, %s)
                        ON CONFLICT (account_id) DO UPDATE
                        SET balance_bdt = ROUND((ledger_accounts.balance_bdt + %s)::numeric, 2), updated_at = %s
                        """,
                        (merchant, amount_bdt, now, amount_bdt, now),
                    )
                    cur.execute(
                        "INSERT INTO ledger_entries VALUES (%s, %s, %s, 'DEBIT', %s, %s)",
                        (debit_id, tx_id, sender, amount_bdt, now),
                    )
                    cur.execute(
                        "INSERT INTO ledger_entries VALUES (%s, %s, %s, 'CREDIT', %s, %s)",
                        (credit_id, tx_id, merchant, amount_bdt, now),
                    )
                    conn.commit()
            else:
                with self._sqlite_connect() as conn:
                    conn.execute("INSERT OR IGNORE INTO ledger_accounts VALUES (?, 'customer', 100000.0, ?)", (sender, now))
                    conn.execute("INSERT OR IGNORE INTO ledger_accounts VALUES (?, 'merchant', 0.0, ?)", (merchant, now))
                    conn.execute(
                        "UPDATE ledger_accounts SET balance_bdt = ROUND(balance_bdt - ?, 2), updated_at = ? WHERE account_id = ?",
                        (amount_bdt, now, sender),
                    )
                    conn.execute(
                        "UPDATE ledger_accounts SET balance_bdt = ROUND(balance_bdt + ?, 2), updated_at = ? WHERE account_id = ?",
                        (amount_bdt, now, merchant),
                    )
                    conn.execute(
                        "INSERT INTO ledger_entries VALUES (?, ?, ?, 'DEBIT', ?, ?)",
                        (debit_id, tx_id, sender, amount_bdt, now),
                    )
                    conn.execute(
                        "INSERT INTO ledger_entries VALUES (?, ?, ?, 'CREDIT', ?, ?)",
                        (credit_id, tx_id, merchant, amount_bdt, now),
                    )
                    conn.commit()

    def stats(self) -> Dict[str, Any]:
        with self._lock:
            if self.is_postgres:
                with self._pg_connect() as conn, conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                    cur.execute("SELECT account_id, account_type, balance_bdt FROM ledger_accounts ORDER BY account_type, account_id")
                    accounts = [dict(r) for r in cur.fetchall()]
                    cur.execute("SELECT COUNT(*) AS cnt FROM ledger_entries")
                    entries = int(cur.fetchone()["cnt"])
            else:
                with self._sqlite_connect() as conn:
                    accounts = [
                        dict(r)
                        for r in conn.execute(
                            "SELECT account_id, account_type, balance_bdt FROM ledger_accounts ORDER BY account_type, account_id"
                        ).fetchall()
                    ]
                    entries = int(conn.execute("SELECT COUNT(*) FROM ledger_entries").fetchone()[0])
        return {"provider": self.provider, "accounts": accounts, "journal_entries": entries}


# ---------------------------------------------------------------------------
# 3. KYC-SERVICE STORE: Customer Verification & AML Risk Profiles
# ---------------------------------------------------------------------------
class KycProfileStore(_BaseSqlStore):
    def __init__(self, database_url: Optional[str] = None, sqlite_path: str = "data/kyc.db") -> None:
        super().__init__("KYC_DATABASE_URL", sqlite_path, database_url)
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            if self.is_postgres:
                with self._pg_connect() as conn, conn.cursor() as cur:
                    cur.execute(
                        """
                        CREATE TABLE IF NOT EXISTS kyc_profiles (
                            account_id TEXT PRIMARY KEY,
                            tier TEXT NOT NULL,
                            verified BOOLEAN NOT NULL,
                            risk_score DOUBLE PRECISION NOT NULL,
                            daily_limit_bdt DOUBLE PRECISION NOT NULL,
                            aml_status TEXT NOT NULL
                        );
                        """
                    )
                    for row in SEED_KYC_PROFILES:
                        cur.execute(
                            "INSERT INTO kyc_profiles VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (account_id) DO NOTHING",
                            row,
                        )
                    conn.commit()
            else:
                with self._sqlite_connect() as conn:
                    conn.execute(
                        """
                        CREATE TABLE IF NOT EXISTS kyc_profiles (
                            account_id TEXT PRIMARY KEY,
                            tier TEXT NOT NULL,
                            verified INTEGER NOT NULL,
                            risk_score REAL NOT NULL,
                            daily_limit_bdt REAL NOT NULL,
                            aml_status TEXT NOT NULL
                        );
                        """
                    )
                    for acct_id, tier, verified, risk, lim, aml in SEED_KYC_PROFILES:
                        conn.execute(
                            "INSERT OR IGNORE INTO kyc_profiles VALUES (?,?,?,?,?,?)",
                            (acct_id, tier, 1 if verified else 0, risk, lim, aml),
                        )
                    conn.commit()

    def verify_account(self, account_id: str) -> Dict[str, Any]:
        with self._lock:
            if self.is_postgres:
                with self._pg_connect() as conn, conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                    cur.execute("SELECT * FROM kyc_profiles WHERE account_id = %s", (account_id,))
                    row = cur.fetchone()
            else:
                with self._sqlite_connect() as conn:
                    r = conn.execute("SELECT * FROM kyc_profiles WHERE account_id = ?", (account_id,)).fetchone()
                    row = dict(r) if r else None
        if not row:
            return {
                "account_id": account_id,
                "tier": "TIER_1_GUEST",
                "verified": True,
                "risk_score": 0.12,
                "daily_limit_bdt": 50000.0,
                "aml_status": "CLEAR",
                "provider": self.provider,
            }
        return {
            "account_id": row["account_id"],
            "tier": row["tier"],
            "verified": bool(row["verified"]),
            "risk_score": float(row["risk_score"]),
            "daily_limit_bdt": float(row["daily_limit_bdt"]),
            "aml_status": row["aml_status"],
            "provider": self.provider,
        }


# ---------------------------------------------------------------------------
# 4. FX-RATES-CACHE STORE: Upstash REST / Redis TCP + In-Memory TTL Fallback
# ---------------------------------------------------------------------------
class FxCacheStore:
    def __init__(
        self,
        redis_url: Optional[str] = None,
        rest_url: Optional[str] = None,
        rest_token: Optional[str] = None,
        ttl_seconds: int = 30,
    ) -> None:
        import json as _json
        import urllib.request as _urlreq

        self._json = _json
        self._urlreq = _urlreq
        url = (redis_url if redis_url is not None else os.environ.get("FX_REDIS_URL", "")).strip()
        self._rest_url = (
            rest_url if rest_url is not None else os.environ.get("UPSTASH_REDIS_REST_URL", "")
        ).strip().rstrip("/")
        self._rest_token = (
            rest_token if rest_token is not None else os.environ.get("UPSTASH_REDIS_REST_TOKEN", "")
        ).strip()
        self.ttl_seconds = ttl_seconds
        self._mem: Dict[str, tuple[float, float]] = {}
        self._lock = threading.Lock()
        self.hits = 0
        self.misses = 0
        self._redis = None
        self.provider = "memory-ttl"

        if self._rest_url and self._rest_token:
            self.provider = "upstash-redis-rest"
        elif url and redis_lib is not None:
            try:
                client = redis_lib.from_url(url, decode_responses=True, socket_connect_timeout=2)
                client.ping()
                self._redis = client
                self.provider = "redis-upstash" if "upstash.io" in url else "redis"
            except Exception:
                self._redis = None

    def _upstash_cmd(self, cmd: List[Any]) -> Any:
        req = self._urlreq.Request(
            self._rest_url,
            data=self._json.dumps(cmd).encode("utf-8"),
            headers={
                "Authorization": f"Bearer {self._rest_token}",
                "Content-Type": "application/json",
            },
            method="POST",
        )
        with self._urlreq.urlopen(req, timeout=3) as resp:
            return self._json.loads(resp.read().decode("utf-8")).get("result")

    def get_rate(self, currency: str) -> Optional[float]:
        key = f"kolapata:fx:{currency.upper()}"
        if self.provider == "upstash-redis-rest":
            try:
                val = self._upstash_cmd(["GET", key])
                if val is not None:
                    self.hits += 1
                    return float(val)
                self.misses += 1
                return None
            except Exception:
                pass
        if self._redis is not None:
            try:
                val = self._redis.get(key)
                if val is not None:
                    self.hits += 1
                    return float(val)
                self.misses += 1
                return None
            except Exception:
                pass
        with self._lock:
            item = self._mem.get(key)
            if item and item[1] > time.time():
                self.hits += 1
                return item[0]
            self.misses += 1
            return None

    def set_rate(self, currency: str, rate: float) -> None:
        key = f"kolapata:fx:{currency.upper()}"
        if self.provider == "upstash-redis-rest":
            try:
                self._upstash_cmd(["SET", key, str(rate), "EX", self.ttl_seconds])
                return
            except Exception:
                pass
        if self._redis is not None:
            try:
                self._redis.setex(key, self.ttl_seconds, str(rate))
                return
            except Exception:
                pass
        with self._lock:
            self._mem[key] = (float(rate), time.time() + self.ttl_seconds)


# ---------------------------------------------------------------------------
# 5. SETTLEMENT-SERVICE STORE: Async Transactional Outbox Queue
# ---------------------------------------------------------------------------
class SettlementOutboxStore(_BaseSqlStore):
    def __init__(self, database_url: Optional[str] = None, sqlite_path: str = "data/settlement_outbox.db") -> None:
        super().__init__("SETTLEMENT_DATABASE_URL", sqlite_path, database_url)
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            if self.is_postgres:
                with self._pg_connect() as conn, conn.cursor() as cur:
                    cur.execute(
                        """
                        CREATE TABLE IF NOT EXISTS settlement_outbox (
                            settlement_id TEXT PRIMARY KEY,
                            tx_id TEXT NOT NULL,
                            merchant TEXT NOT NULL,
                            amount_bdt DOUBLE PRECISION NOT NULL,
                            status TEXT NOT NULL,
                            enqueued_at TIMESTAMPTZ NOT NULL,
                            settled_at TIMESTAMPTZ
                        );
                        """
                    )
                    conn.commit()
            else:
                with self._sqlite_connect() as conn:
                    conn.execute(
                        """
                        CREATE TABLE IF NOT EXISTS settlement_outbox (
                            settlement_id TEXT PRIMARY KEY,
                            tx_id TEXT NOT NULL,
                            merchant TEXT NOT NULL,
                            amount_bdt REAL NOT NULL,
                            status TEXT NOT NULL,
                            enqueued_at TEXT NOT NULL,
                            settled_at TEXT
                        );
                        """
                    )
                    conn.commit()

    def enqueue(self, tx_id: str, merchant: str, amount_bdt: float) -> str:
        sid = f"STL-{secrets.token_hex(4).upper()}"
        now = datetime.now(timezone.utc).isoformat()
        with self._lock:
            if self.is_postgres:
                with self._pg_connect() as conn, conn.cursor() as cur:
                    cur.execute(
                        "INSERT INTO settlement_outbox VALUES (%s,%s,%s,%s,'QUEUED',%s,NULL)",
                        (sid, tx_id, merchant, amount_bdt, now),
                    )
                    conn.commit()
            else:
                with self._sqlite_connect() as conn:
                    conn.execute(
                        "INSERT INTO settlement_outbox VALUES (?,?,?,?,'QUEUED',?,NULL)",
                        (sid, tx_id, merchant, amount_bdt, now),
                    )
                    conn.commit()
        return sid

    def drain_queued(self, limit: int = 25) -> int:
        """Process queued interbank settlements asynchronously."""
        now = datetime.now(timezone.utc).isoformat()
        with self._lock:
            if self.is_postgres:
                with self._pg_connect() as conn, conn.cursor() as cur:
                    cur.execute(
                        """
                        UPDATE settlement_outbox
                        SET status = 'SETTLED', settled_at = %s
                        WHERE settlement_id IN (
                            SELECT settlement_id FROM settlement_outbox WHERE status = 'QUEUED' LIMIT %s
                        )
                        """,
                        (now, limit),
                    )
                    changed = cur.rowcount
                    conn.commit()
                    return int(changed)
            with self._sqlite_connect() as conn:
                cur = conn.execute(
                    """
                    UPDATE settlement_outbox
                    SET status = 'SETTLED', settled_at = ?
                    WHERE settlement_id IN (
                        SELECT settlement_id FROM settlement_outbox WHERE status = 'QUEUED' LIMIT ?
                    )
                    """,
                    (now, limit),
                )
                conn.commit()
                return int(cur.rowcount)

    def stats(self) -> Dict[str, Any]:
        with self._lock:
            if self.is_postgres:
                with self._pg_connect() as conn, conn.cursor() as cur:
                    cur.execute("SELECT COUNT(*) FROM settlement_outbox WHERE status = 'QUEUED'")
                    queued = int(cur.fetchone()[0])
                    cur.execute("SELECT COUNT(*) FROM settlement_outbox WHERE status = 'SETTLED'")
                    settled = int(cur.fetchone()[0])
            else:
                with self._sqlite_connect() as conn:
                    queued = int(conn.execute("SELECT COUNT(*) FROM settlement_outbox WHERE status = 'QUEUED'").fetchone()[0])
                    settled = int(conn.execute("SELECT COUNT(*) FROM settlement_outbox WHERE status = 'SETTLED'").fetchone()[0])
        return {"provider": self.provider, "queued": queued, "settled": settled}
