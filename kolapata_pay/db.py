"""Durable PostgreSQL (Neon / Local) + SQLite fallback ledger store for Kolapata Pay.

Set `DATABASE_URL` to a Neon Postgres connection string, e.g.:
    DATABASE_URL=postgresql://user:pass@ep-xxxx.us-east-2.aws.neon.tech/neondb?sslmode=require

If `DATABASE_URL` is unset, falls back cleanly to local SQLite (`data/kolapata_ledger.db`).
"""

from __future__ import annotations

import os
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

try:
    import psycopg2
    import psycopg2.extras
except ImportError:
    psycopg2 = None  # type: ignore[assignment]


SEED_ACCOUNTS: List[tuple[str, str, float]] = [
    ("rahim.udd@kolapata.pay", "customer", 250000.00),
    ("farhana.k@kolapata.pay", "customer", 180000.00),
    ("tanvir.h@kolapata.pay", "customer", 95000.00),
    ("sylhet-tea-mart", "merchant", 500000.00),
    ("dhaka-metro-rail", "merchant", 840000.00),
    ("chattogram-port-pay", "merchant", 620000.00),
]


class LedgerStore:
    """Thread-safe PostgreSQL (Neon-ready) / SQLite ledger & audit store."""

    def __init__(self, database_url: Optional[str] = None) -> None:
        raw_url = (database_url if database_url is not None else os.environ.get("DATABASE_URL", "")).strip()
        if raw_url.startswith("postgres://"):
            raw_url = "postgresql://" + raw_url[len("postgres://") :]
        self.database_url = raw_url
        self.is_postgres = self.database_url.startswith("postgresql://") and psycopg2 is not None
        self.provider = (
            "postgresql-neon"
            if self.is_postgres and "neon.tech" in self.database_url
            else "postgresql"
            if self.is_postgres
            else "sqlite"
        )
        self.sqlite_path = Path(os.environ.get("KOLAPATA_SQLITE_PATH", "data/kolapata_ledger.db"))
        self._lock = threading.Lock()
        self._cached_pg_conn: Any = None
        self._init_schema()

    def _pg_connect(self) -> Any:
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
        if "neon.tech" in url and "sslmode=" not in url:
            sep = "&" if "?" in url else "?"
            url = f"{url}{sep}sslmode=require"
        self._cached_pg_conn = psycopg2.connect(url, connect_timeout=10)
        return self._cached_pg_conn

    def _sqlite_connect(self) -> sqlite3.Connection:
        self.sqlite_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(self.sqlite_path), timeout=10.0)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_schema(self) -> None:
        now = datetime.now(timezone.utc).isoformat()
        with self._lock:
            if self.is_postgres:
                with self._pg_connect() as conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            """
                            CREATE TABLE IF NOT EXISTS kolapata_accounts (
                                account_id TEXT PRIMARY KEY,
                                account_type TEXT NOT NULL,
                                balance_bdt DOUBLE PRECISION NOT NULL,
                                updated_at TIMESTAMPTZ NOT NULL
                            );
                            CREATE TABLE IF NOT EXISTS kolapata_transactions (
                                tx_id TEXT PRIMARY KEY,
                                trace_id TEXT NOT NULL,
                                sender TEXT NOT NULL,
                                merchant TEXT NOT NULL,
                                amount DOUBLE PRECISION NOT NULL,
                                currency TEXT NOT NULL,
                                amount_bdt DOUBLE PRECISION NOT NULL,
                                status_code INTEGER NOT NULL,
                                response_flags TEXT NOT NULL,
                                target_service TEXT NOT NULL,
                                latency_ms DOUBLE PRECISION NOT NULL,
                                error_message TEXT NOT NULL DEFAULT '',
                                synthetic BOOLEAN NOT NULL DEFAULT FALSE,
                                created_at TIMESTAMPTZ NOT NULL
                            );
                            CREATE TABLE IF NOT EXISTS kolapata_revisions (
                                id BIGSERIAL PRIMARY KEY,
                                revision TEXT NOT NULL,
                                build_version TEXT NOT NULL,
                                action TEXT NOT NULL,
                                message TEXT NOT NULL,
                                max_connections INTEGER NOT NULL,
                                latency_ms INTEGER NOT NULL,
                                created_at TIMESTAMPTZ NOT NULL
                            );
                            """
                        )
                        for acct_id, acct_type, bal in SEED_ACCOUNTS:
                            cur.execute(
                                """
                                INSERT INTO kolapata_accounts (account_id, account_type, balance_bdt, updated_at)
                                VALUES (%s, %s, %s, %s)
                                ON CONFLICT (account_id) DO NOTHING
                                """,
                                (acct_id, acct_type, bal, now),
                            )
                    conn.commit()
            else:
                with self._sqlite_connect() as conn:
                    conn.executescript(
                        """
                        CREATE TABLE IF NOT EXISTS kolapata_accounts (
                            account_id TEXT PRIMARY KEY,
                            account_type TEXT NOT NULL,
                            balance_bdt REAL NOT NULL,
                            updated_at TEXT NOT NULL
                        );
                        CREATE TABLE IF NOT EXISTS kolapata_transactions (
                            tx_id TEXT PRIMARY KEY,
                            trace_id TEXT NOT NULL,
                            sender TEXT NOT NULL,
                            merchant TEXT NOT NULL,
                            amount REAL NOT NULL,
                            currency TEXT NOT NULL,
                            amount_bdt REAL NOT NULL,
                            status_code INTEGER NOT NULL,
                            response_flags TEXT NOT NULL,
                            target_service TEXT NOT NULL,
                            latency_ms REAL NOT NULL,
                            error_message TEXT NOT NULL DEFAULT '',
                            synthetic INTEGER NOT NULL DEFAULT 0,
                            created_at TEXT NOT NULL
                        );
                        CREATE TABLE IF NOT EXISTS kolapata_revisions (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            revision TEXT NOT NULL,
                            build_version TEXT NOT NULL,
                            action TEXT NOT NULL,
                            message TEXT NOT NULL,
                            max_connections INTEGER NOT NULL,
                            latency_ms INTEGER NOT NULL,
                            created_at TEXT NOT NULL
                        );
                        """
                    )
                    for acct_id, acct_type, bal in SEED_ACCOUNTS:
                        conn.execute(
                            """
                            INSERT OR IGNORE INTO kolapata_accounts (account_id, account_type, balance_bdt, updated_at)
                            VALUES (?, ?, ?, ?)
                            """,
                            (acct_id, acct_type, bal, now),
                        )
                    conn.commit()

    def apply_transfer(self, sender: str, merchant: str, amount_bdt: float) -> None:
        """Atomically debit sender and credit merchant in DB."""
        now = datetime.now(timezone.utc).isoformat()
        with self._lock:
            if self.is_postgres:
                with self._pg_connect() as conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            """
                            INSERT INTO kolapata_accounts (account_id, account_type, balance_bdt, updated_at)
                            VALUES (%s, 'customer', 100000.0, %s)
                            ON CONFLICT (account_id) DO UPDATE
                            SET balance_bdt = ROUND((kolapata_accounts.balance_bdt - %s)::numeric, 2),
                                updated_at = %s
                            """,
                            (sender, now, amount_bdt, now),
                        )
                        cur.execute(
                            """
                            INSERT INTO kolapata_accounts (account_id, account_type, balance_bdt, updated_at)
                            VALUES (%s, 'merchant', %s, %s)
                            ON CONFLICT (account_id) DO UPDATE
                            SET balance_bdt = ROUND((kolapata_accounts.balance_bdt + %s)::numeric, 2),
                                updated_at = %s
                            """,
                            (merchant, amount_bdt, now, amount_bdt, now),
                        )
                    conn.commit()
            else:
                with self._sqlite_connect() as conn:
                    conn.execute(
                        "INSERT OR IGNORE INTO kolapata_accounts VALUES (?, 'customer', 100000.0, ?)",
                        (sender, now),
                    )
                    conn.execute(
                        "INSERT OR IGNORE INTO kolapata_accounts VALUES (?, 'merchant', 0.0, ?)",
                        (merchant, now),
                    )
                    conn.execute(
                        "UPDATE kolapata_accounts SET balance_bdt = ROUND(balance_bdt - ?, 2), updated_at = ? WHERE account_id = ?",
                        (amount_bdt, now, sender),
                    )
                    conn.execute(
                        "UPDATE kolapata_accounts SET balance_bdt = ROUND(balance_bdt + ?, 2), updated_at = ? WHERE account_id = ?",
                        (amount_bdt, now, merchant),
                    )
                    conn.commit()

    def record_transaction(self, tx: Dict[str, Any]) -> None:
        now = tx.get("timestamp") or datetime.now(timezone.utc).isoformat()
        vals = (
            str(tx["tx_id"]),
            str(tx.get("trace_id", "")),
            str(tx.get("sender", "")),
            str(tx.get("merchant", "")),
            float(tx.get("amount", 0.0)),
            str(tx.get("currency", "BDT")),
            float(tx.get("amount_bdt", 0.0)),
            int(tx.get("status_code", 200)),
            str(tx.get("response_flags", "-")),
            str(tx.get("target", "ledger-service")),
            float(tx.get("latency_ms", 0.0)),
            str(tx.get("error", "")),
            bool(tx.get("synthetic", False)),
            now,
        )
        with self._lock:
            if self.is_postgres:
                with self._pg_connect() as conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            """
                            INSERT INTO kolapata_transactions
                            (tx_id, trace_id, sender, merchant, amount, currency, amount_bdt,
                             status_code, response_flags, target_service, latency_ms, error_message, synthetic, created_at)
                            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                            ON CONFLICT (tx_id) DO NOTHING
                            """,
                            vals,
                        )
                    conn.commit()
            else:
                with self._sqlite_connect() as conn:
                    conn.execute(
                        """
                        INSERT OR IGNORE INTO kolapata_transactions
                        (tx_id, trace_id, sender, merchant, amount, currency, amount_bdt,
                         status_code, response_flags, target_service, latency_ms, error_message, synthetic, created_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (*vals[:12], 1 if vals[12] else 0, vals[13]),
                    )
                    conn.commit()

    def record_revision(
        self, *, revision: str, build_version: str, action: str, message: str, max_connections: int, latency_ms: int
    ) -> None:
        now = datetime.now(timezone.utc).isoformat()
        with self._lock:
            if self.is_postgres:
                with self._pg_connect() as conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            """
                            INSERT INTO kolapata_revisions
                            (revision, build_version, action, message, max_connections, latency_ms, created_at)
                            VALUES (%s, %s, %s, %s, %s, %s, %s)
                            """,
                            (revision, build_version, action, message, max_connections, latency_ms, now),
                        )
                    conn.commit()
            else:
                with self._sqlite_connect() as conn:
                    conn.execute(
                        """
                        INSERT INTO kolapata_revisions
                        (revision, build_version, action, message, max_connections, latency_ms, created_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (revision, build_version, action, message, max_connections, latency_ms, now),
                    )
                    conn.commit()

    def get_summary(self, tx_limit: int = 20) -> Dict[str, Any]:
        with self._lock:
            if self.is_postgres:
                with self._pg_connect() as conn:
                    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                        cur.execute("SELECT account_id, account_type, balance_bdt FROM kolapata_accounts ORDER BY account_type, account_id")
                        accounts = [dict(r) for r in cur.fetchall()]
                        cur.execute("SELECT COUNT(*) AS cnt FROM kolapata_transactions")
                        tx_total = int(cur.fetchone()["cnt"])
                        cur.execute(
                            """
                            SELECT tx_id, trace_id, sender, merchant, amount, currency, amount_bdt,
                                   status_code, response_flags, target_service AS target, latency_ms,
                                   error_message AS error, synthetic, created_at::text AS timestamp
                            FROM kolapata_transactions
                            ORDER BY created_at DESC
                            LIMIT %s
                            """,
                            (tx_limit,),
                        )
                        txs = [dict(r) for r in cur.fetchall()]
                        cur.execute(
                            """
                            SELECT revision, build_version, action, message, max_connections, latency_ms, created_at::text AS timestamp
                            FROM kolapata_revisions
                            ORDER BY id DESC
                            LIMIT 10
                            """
                        )
                        revs = [dict(r) for r in cur.fetchall()]
            else:
                with self._sqlite_connect() as conn:
                    accounts = [
                        dict(r)
                        for r in conn.execute(
                            "SELECT account_id, account_type, balance_bdt FROM kolapata_accounts ORDER BY account_type, account_id"
                        ).fetchall()
                    ]
                    tx_total = int(conn.execute("SELECT COUNT(*) FROM kolapata_transactions").fetchone()[0])
                    txs = [
                        dict(r)
                        for r in conn.execute(
                            """
                            SELECT tx_id, trace_id, sender, merchant, amount, currency, amount_bdt,
                                   status_code, response_flags, target_service AS target, latency_ms,
                                   error_message AS error, synthetic, created_at AS timestamp
                            FROM kolapata_transactions
                            ORDER BY created_at DESC
                            LIMIT ?
                            """,
                            (tx_limit,),
                        ).fetchall()
                    ]
                    revs = [
                        dict(r)
                        for r in conn.execute(
                            """
                            SELECT revision, build_version, action, message, max_connections, latency_ms, created_at AS timestamp
                            FROM kolapata_revisions
                            ORDER BY id DESC
                            LIMIT 10
                            """
                        ).fetchall()
                    ]
        return {
            "provider": self.provider,
            "persisted_transactions": tx_total,
            "accounts": accounts,
            "recent_transactions": txs,
            "revisions": revs,
        }
