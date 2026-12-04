"""Distributed Kolapata Pay Microservice Factory (8 independent HTTP services).

Each microservice runs as its own independent FastAPI/Uvicorn process on its own port:
  9100  gateway-edge        Edge ingress, live Kolapata Pay UI, traffic generator & chaos control
  9101  payments-api        Payment orchestrator + Envoy outbound connection-pool limiter
  9102  ledger-service      Core double-entry ledger (balances + transfer execution)
  9103  kyc-service         Customer KYC & risk verification
  9104  fx-rates-service    FX rate engine (calls fx-rates-cache over HTTP)
  9105  ledger-canary       Independent canary ledger deployment (excluded from edge SLI)
  9106  fx-rates-cache      Off-edge FX rate cache
  9107  settlement-service  Async off-edge settlement processor

Run any service standalone:
    SERVICE_ROLE=ledger-service uvicorn kolapata_pay.services:app --port 9102
Or launch the entire 8-service distributed cluster with:
    python -m kolapata_pay.launch_mesh
"""

from __future__ import annotations

import asyncio
import os
import random
import secrets
import time
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any, Deque, Dict, Optional

import httpx
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, Field

from kolapata_pay import gitops_deploy
from kolapata_pay.traffic_model import TrafficModel
from kolapata_pay.db import LedgerStore
from kolapata_pay.otlp import LiveOtlpEmitter, new_span_id, new_trace_id
from kolapata_pay.stores import (
    FxCacheStore,
    KycProfileStore,
    LedgerJournalStore,
    PaymentsIntentStore,
    SettlementOutboxStore,
)

SERVICE_ROLE = os.environ.get("SERVICE_ROLE", "gateway-edge")
SERVICE_URLS: Dict[str, str] = {
    "gateway-edge": os.environ.get("GATEWAY_EDGE_URL", "http://127.0.0.1:9100"),
    "payments-api": os.environ.get("PAYMENTS_API_URL", "http://127.0.0.1:9101"),
    "ledger-service": os.environ.get("LEDGER_SERVICE_URL", "http://127.0.0.1:9102"),
    "kyc-service": os.environ.get("KYC_SERVICE_URL", "http://127.0.0.1:9103"),
    "fx-rates-service": os.environ.get("FX_RATES_SERVICE_URL", "http://127.0.0.1:9104"),
    "ledger-canary": os.environ.get("LEDGER_CANARY_URL", "http://127.0.0.1:9105"),
    "fx-rates-cache": os.environ.get("FX_RATES_CACHE_URL", "http://127.0.0.1:9106"),
    "settlement-service": os.environ.get("SETTLEMENT_SERVICE_URL", "http://127.0.0.1:9107"),
}

FX_RATES_TO_BDT: Dict[str, float] = {
    "BDT": 1.0,
    "USD": 119.50,
    "EUR": 129.80,
    "GBP": 151.40,
}


class PaymentRequest(BaseModel):
    sender: str = Field(default="rahim.udd@kolapata.pay")
    merchant: str = Field(default="sylhet-tea-mart")
    amount: float = Field(default=1250.0, gt=0)
    currency: str = Field(default="BDT")
    synthetic: bool = Field(default=False)


class ServiceRuntime:
    def __init__(self, role: str) -> None:
        self.role = role
        self.pid = os.getpid()
        self.edge_path = role in {
            "gateway-edge",
            "payments-api",
            "ledger-service",
            "kyc-service",
            "fx-rates-service",
        }
        self.emitter = LiveOtlpEmitter()
        # Database-per-Service: each microservice initializes ONLY its own domain store
        self.db: Optional[LedgerStore] = LedgerStore() if role == "gateway-edge" else None
        self.payments_store: Optional[PaymentsIntentStore] = (
            PaymentsIntentStore() if role == "payments-api" else None
        )
        self.ledger_store: Optional[LedgerJournalStore] = (
            LedgerJournalStore() if role == "ledger-service" else None
        )
        self.kyc_store: Optional[KycProfileStore] = (
            KycProfileStore() if role == "kyc-service" else None
        )
        self.fx_cache_store: Optional[FxCacheStore] = (
            FxCacheStore() if role == "fx-rates-cache" else None
        )
        self.settlement_store: Optional[SettlementOutboxStore] = (
            SettlementOutboxStore() if role == "settlement-service" else None
        )
        self._settlement_worker: Optional[asyncio.Task[None]] = None
        self.requests = 0
        self.errors = 0
        self.overflows = 0
        self.last_latency_ms = 0.0

        # Dynamic config (tunable via /admin/config or chaos endpoints)
        self.build_version = "v2.14.0-stable"
        self.git_revision = "7c21e0b"
        self.max_connections = 200
        self.latency_ms = 18 if role == "ledger-service" else 8
        self.fail_rate = 0.0
        self.canary_weight_pct = 5
        self.traffic_enabled = True
        self.traffic_rps = 5

        # Connection pool state (used by payments-api outbound to ledger-service)
        self.active_conns = 0
        self.conn_lock = asyncio.Lock()

        # Ledger balances (owned by ledger-service)
        self.accounts: Dict[str, float] = {
            "rahim.udd@kolapata.pay": 250000.0,
            "farhana.k@kolapata.pay": 180000.0,
            "tanvir.h@kolapata.pay": 95000.0,
            "sylhet-tea-mart": 500000.0,
            "dhaka-metro-rail": 840000.0,
            "chattogram-port-pay": 620000.0,
        }
        self.recent_txs: Deque[Dict[str, Any]] = deque(maxlen=40)
        self.recent_window: Deque[tuple[float, bool, bool]] = deque(maxlen=600)
        self.client: Optional[httpx.AsyncClient] = None
        self._traffic_task: Optional[asyncio.Task[None]] = None

    def record(
        self,
        latency_ms: float,
        is_error: bool,
        is_overflow: bool = False,
        status_code: Optional[int] = None,
    ) -> None:
        self.requests += 1
        # Standard Istio telemetry, as the destination sidecar would report it.
        code = status_code if status_code is not None else (503 if is_error else 200)
        self.emitter.inc_counter(
            "istio_requests_total",
            {
                "reporter": "destination",
                "destination_service": self.role,
                "response_code": str(code),
                "response_flags": "-",
            },
        )
        self.last_latency_ms = round(latency_ms, 2)
        if is_error:
            self.errors += 1
        if is_overflow:
            self.overflows += 1
        self.emitter.inc_counter(
            "kolapata_http_requests_total",
            {"service": self.role, "status_class": "5xx" if is_error else "2xx"},
        )
        if is_error:
            self.emitter.inc_counter(
                "kolapata_http_errors_total",
                {"service": self.role, "edge_path": str(self.edge_path).lower()},
            )
        if is_overflow:
            self.emitter.inc_counter(
                "kolapata_envoy_cx_overflow_total",
                {"service": self.role, "upstream": "ledger-service", "response_flags": "UO"},
            )
        self.emitter.set_gauge("kolapata_service_latency_ms", {"service": self.role}, latency_ms)

    def current_sli_pct(self) -> float:
        cutoff = time.time() - 60.0
        recent = [x for x in self.recent_window if x[0] >= cutoff]
        if not recent:
            return 100.0
        uv_err = sum(1 for x in recent if x[1])
        return round(100.0 * (1.0 - uv_err / len(recent)), 2)

    def current_canary_error_pct(self) -> float:
        cutoff = time.time() - 60.0
        recent = [x for x in self.recent_window if x[0] >= cutoff]
        if not recent:
            return 0.0
        c_err = sum(1 for x in recent if x[2])
        return round(100.0 * c_err / len(recent), 2)

    async def start(self) -> None:
        self.emitter.start()
        self.client = httpx.AsyncClient(timeout=12.0)
        if self.role == "gateway-edge":
            self._traffic_task = asyncio.create_task(self._gateway_traffic_loop())
        if self.role == "settlement-service" and self.settlement_store is not None:
            self._settlement_worker = asyncio.create_task(self._settlement_drain_loop())

    async def stop(self) -> None:
        if self._traffic_task and not self._traffic_task.done():
            self._traffic_task.cancel()
        if self._settlement_worker and not self._settlement_worker.done():
            self._settlement_worker.cancel()
        if self.client:
            await self.client.aclose()
        self.emitter.stop()

    async def _settlement_drain_loop(self) -> None:
        while True:
            await asyncio.sleep(3.0)
            if self.settlement_store is not None:
                try:
                    await asyncio.to_thread(self.settlement_store.drain_queued, 25)
                except Exception:
                    pass

    async def _gateway_traffic_loop(self) -> None:
        """Synthetic customers paying merchants, shaped like a real Dhaka payments day (see traffic_model)."""
        await asyncio.sleep(1.5)
        while True:
            if not self.traffic_enabled or self.client is None:
                await asyncio.sleep(0.5)
                continue
            rps = traffic_model.rate(float(self.traffic_rps))
            self.current_rps = round(rps, 2)
            wave = max(1, min(5, int(round(rps))))
            tasks = []
            for _ in range(wave):
                sender, merchant, amount, currency = traffic_model.payment()
                tasks.append(
                    _gateway_forward_payment(
                        PaymentRequest(sender=sender, merchant=merchant, amount=amount, currency=currency, synthetic=True)
                    )
                )
            await asyncio.gather(*tasks, return_exceptions=True)
            await asyncio.sleep(max(0.2, wave / rps))


traffic_model = TrafficModel()
rt = ServiceRuntime(SERVICE_ROLE)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await rt.start()
    try:
        yield
    finally:
        await rt.stop()


app = FastAPI(title=f"Kolapata Pay — {SERVICE_ROLE}", version="2.14.0", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


def _trace_headers(request: Request) -> tuple[str, str]:
    trace_id = request.headers.get("x-trace-id") or new_trace_id()
    parent_span = request.headers.get("x-parent-span-id") or ""
    return trace_id, parent_span


@app.get("/healthz")
async def healthz() -> Dict[str, Any]:
    store_provider = "stateless"
    if rt.payments_store is not None:
        store_provider = f"payments:{rt.payments_store.provider}"
    elif rt.ledger_store is not None:
        store_provider = f"ledger:{rt.ledger_store.provider}"
    elif rt.kyc_store is not None:
        store_provider = f"kyc:{rt.kyc_store.provider}"
    elif rt.fx_cache_store is not None:
        store_provider = f"cache:{rt.fx_cache_store.provider}"
    elif rt.settlement_store is not None:
        store_provider = f"outbox:{rt.settlement_store.provider}"
    elif rt.db is not None:
        store_provider = f"edge-audit:{rt.db.provider}"
    return {
        "service": rt.role,
        "pid": rt.pid,
        "status": "ok",
        "store": store_provider,
        "build_version": rt.build_version,
        "git_revision": rt.git_revision,
        "edge_path": rt.edge_path,
        "requests": rt.requests,
        "errors": rt.errors,
        "overflows": rt.overflows,
        "last_latency_ms": rt.last_latency_ms,
        "max_connections": rt.max_connections,
        "canary_weight_pct": rt.canary_weight_pct,
        "latency_ms": rt.latency_ms,
        "fail_rate": rt.fail_rate,
        "otlp_flushes": rt.emitter.flushes_sent,
        "otlp_ok": rt.emitter.last_flush_ok,
    }


@app.post("/admin/config")
async def update_config(request: Request) -> Dict[str, Any]:
    body = await request.json()
    for field_name in (
        "build_version",
        "git_revision",
        "max_connections",
        "latency_ms",
        "fail_rate",
        "canary_weight_pct",
        "traffic_enabled",
        "traffic_rps",
    ):
        if field_name in body:
            setattr(rt, field_name, body[field_name])
    return await healthz()


# ---------------------------------------------------------------------------
# 1. KYC-SERVICE (:9103)
# ---------------------------------------------------------------------------
@app.post("/kyc/verify")
async def kyc_verify(request: Request) -> JSONResponse:
    trace_id, parent_span = _trace_headers(request)
    span_id = new_span_id()
    t0_ns = time.time_ns()
    t0 = time.perf_counter()
    body = await request.json()
    sender = str(body.get("sender", ""))
    profile: Dict[str, Any] = {"verified": True, "risk_score": 0.04, "tier": "TIER_2_FULL", "aml_status": "CLEAR"}
    if rt.kyc_store is not None and sender:
        cache = getattr(rt, "_kyc_cache", None)
        if cache is None:
            cache = {}
            setattr(rt, "_kyc_cache", cache)
        cached = cache.get(sender)
        if cached and cached[1] > time.time():
            profile = cached[0]
        else:
            try:
                profile = await asyncio.to_thread(rt.kyc_store.verify_account, sender)
                cache[sender] = (profile, time.time() + 30.0)
            except Exception:
                pass
    ms = max(3.0, random.gauss(rt.latency_ms, 2.0))
    await asyncio.sleep(ms / 1000.0)
    elapsed = (time.perf_counter() - t0) * 1000.0
    rt.record(elapsed, False)
    rt.emitter.emit_span(
        service=rt.role,
        name="POST /kyc/verify",
        trace_id=trace_id,
        span_id=span_id,
        parent_span_id=parent_span,
        start_ns=t0_ns,
        end_ns=time.time_ns(),
        status_code=200,
    )
    return JSONResponse({**profile, "service": rt.role, "pid": rt.pid})


# ---------------------------------------------------------------------------
# 2. FX-RATES-CACHE (:9106)
# ---------------------------------------------------------------------------
@app.get("/cache/{currency}")
async def fx_cache_get(currency: str, request: Request) -> JSONResponse:
    trace_id, parent_span = _trace_headers(request)
    span_id = new_span_id()
    t0_ns = time.time_ns()
    t0 = time.perf_counter()
    cur = currency.upper()
    cached = rt.fx_cache_store.get_rate(cur) if rt.fx_cache_store is not None else None
    forced_miss = rt.fail_rate > 0 and (secrets.randbelow(1000) / 1000.0) < rt.fail_rate
    miss = cached is None or forced_miss
    if miss and not forced_miss and cur in FX_RATES_TO_BDT and rt.fx_cache_store is not None:
        # Warm cache on first lookup so subsequent reads hit Redis/TTL
        rt.fx_cache_store.set_rate(cur, FX_RATES_TO_BDT[cur])
    status = 404 if miss else 200
    elapsed = (time.perf_counter() - t0) * 1000.0
    rt.record(elapsed, miss, status_code=status)
    rt.emitter.emit_span(
        service=rt.role,
        name=f"GET /cache/{cur}",
        trace_id=trace_id,
        span_id=span_id,
        parent_span_id=parent_span,
        start_ns=t0_ns,
        end_ns=time.time_ns(),
        status_code=status,
    )
    if miss:
        return JSONResponse(status_code=404, content={"hit": False, "currency": cur})
    return JSONResponse({"hit": True, "currency": cur, "rate": cached})


# ---------------------------------------------------------------------------
# 3. FX-RATES-SERVICE (:9104) -> calls FX-RATES-CACHE (:9106) over HTTP
# ---------------------------------------------------------------------------
@app.get("/fx/quote/{currency}")
async def fx_quote(currency: str, request: Request) -> JSONResponse:
    trace_id, parent_span = _trace_headers(request)
    span_id = new_span_id()
    t0_ns = time.time_ns()
    t0 = time.perf_counter()
    cur = currency.upper()
    rate = FX_RATES_TO_BDT.get(cur, 1.0)
    cache_hit = False
    if rt.client is not None:
        try:
            r = await rt.client.get(
                f"{SERVICE_URLS['fx-rates-cache']}/cache/{cur}",
                headers={"x-trace-id": trace_id, "x-parent-span-id": span_id},
            )
            if r.status_code == 200:
                cache_hit = True
                rate = float(r.json().get("rate", rate))
        except Exception:
            cache_hit = False
    if not cache_hit:
        await asyncio.sleep(0.008)
    elapsed = (time.perf_counter() - t0) * 1000.0
    rt.record(elapsed, False)
    rt.emitter.emit_span(
        service=rt.role,
        name=f"GET /fx/quote/{cur}",
        trace_id=trace_id,
        span_id=span_id,
        parent_span_id=parent_span,
        start_ns=t0_ns,
        end_ns=time.time_ns(),
        status_code=200,
    )
    return JSONResponse({"currency": cur, "rate": rate, "cache_hit": cache_hit, "pid": rt.pid})


# ---------------------------------------------------------------------------
# 4. LEDGER-SERVICE (:9102) & LEDGER-CANARY (:9105)
# ---------------------------------------------------------------------------
@app.post("/ledger/transfer")
async def ledger_transfer(request: Request) -> JSONResponse:
    trace_id, parent_span = _trace_headers(request)
    span_id = new_span_id()
    t0_ns = time.time_ns()
    t0 = time.perf_counter()
    body = await request.json()

    # Canary or fault failure injection
    if rt.fail_rate > 0 and (secrets.randbelow(1000) / 1000.0) < rt.fail_rate:
        await asyncio.sleep(0.012)
        elapsed = (time.perf_counter() - t0) * 1000.0
        rt.record(elapsed, True)
        rt.emitter.emit_log(
            service=rt.role,
            severity="ERROR",
            body=f'status=500 response_flags=UPE service={rt.role} msg="canary_pod_null_pointer_exception"',
            trace_id=trace_id,
            span_id=span_id,
            attributes={"response_flags": "UPE", "canary": rt.role == "ledger-canary"},
        )
        rt.emitter.emit_span(
            service=rt.role,
            name="POST /ledger/transfer",
            trace_id=trace_id,
            span_id=span_id,
            parent_span_id=parent_span,
            start_ns=t0_ns,
            end_ns=time.time_ns(),
            status_code=500,
        )
        return JSONResponse(
            status_code=500,
            content={"error": "canary_pod_null_pointer_exception", "response_flags": "UPE", "service": rt.role},
        )

    hold_ms = max(6.0, random.gauss(rt.latency_ms, 4.0))
    await asyncio.sleep(hold_ms / 1000.0)
    if not body.get("synthetic", False):
        tx_id = str(body.get("tx_id") or f"KLP-{secrets.token_hex(4).upper()}")
        sender = str(body.get("sender", ""))
        merchant = str(body.get("merchant", ""))
        amt = float(body.get("amount_bdt", 0.0))
        rt.accounts[sender] = round(rt.accounts.get(sender, 100000.0) - amt, 2)
        rt.accounts[merchant] = round(rt.accounts.get(merchant, 0.0) + amt, 2)
        if rt.ledger_store is not None:
            try:
                await asyncio.to_thread(rt.ledger_store.apply_double_entry_transfer, tx_id, sender, merchant, amt)
            except Exception as exc:
                elapsed = (time.perf_counter() - t0) * 1000.0
                rt.record(elapsed, True)
                return JSONResponse(
                    status_code=503,
                    content={"committed": False, "error": f"ledger_persistence_failed: {exc}", "service": rt.role},
                )

    elapsed = (time.perf_counter() - t0) * 1000.0
    rt.record(elapsed, False)
    rt.emitter.emit_span(
        service=rt.role,
        name="POST /ledger/transfer",
        trace_id=trace_id,
        span_id=span_id,
        parent_span_id=parent_span,
        start_ns=t0_ns,
        end_ns=time.time_ns(),
        status_code=200,
    )
    return JSONResponse({"committed": True, "service": rt.role, "pid": rt.pid, "latency_ms": round(elapsed, 1)})


# ---------------------------------------------------------------------------
# 5. SETTLEMENT-SERVICE (:9107)
# ---------------------------------------------------------------------------
@app.post("/settlement/enqueue")
async def settlement_enqueue(request: Request) -> JSONResponse:
    trace_id, parent_span = _trace_headers(request)
    span_id = new_span_id()
    t0_ns = time.time_ns()
    t0 = time.perf_counter()
    body = await request.json()
    settlement_id = f"STL-{secrets.token_hex(4).upper()}"
    if rt.settlement_store is not None and not body.get("synthetic", False):
        try:
            settlement_id = await asyncio.to_thread(
                rt.settlement_store.enqueue,
                str(body.get("tx_id", "")),
                str(body.get("merchant", "")),
                float(body.get("amount_bdt", 0.0)),
            )
        except Exception as exc:
            elapsed = (time.perf_counter() - t0) * 1000.0
            rt.record(elapsed, True)
            return JSONResponse(
                status_code=503,
                content={"queued": False, "error": f"settlement_enqueue_failed: {exc}", "service": rt.role},
            )
    await asyncio.sleep(0.005)
    elapsed = (time.perf_counter() - t0) * 1000.0
    rt.record(elapsed, False)
    rt.emitter.emit_span(
        service=rt.role,
        name="POST /settlement/enqueue",
        trace_id=trace_id,
        span_id=span_id,
        parent_span_id=parent_span,
        start_ns=t0_ns,
        end_ns=time.time_ns(),
        status_code=200,
    )
    return JSONResponse({"queued": True, "settlement_id": settlement_id, "service": rt.role, "pid": rt.pid})


# ---------------------------------------------------------------------------
# 6. PAYMENTS-API (:9101) — Distributed Orchestrator + Envoy Pool Limiter
# ---------------------------------------------------------------------------
@app.post("/pay")
async def payments_api_pay(req: PaymentRequest, request: Request) -> JSONResponse:
    trace_id, parent_span = _trace_headers(request)
    span_id = new_span_id()
    t0_ns = time.time_ns()
    t0 = time.perf_counter()
    hdrs = {"x-trace-id": trace_id, "x-parent-span-id": span_id}
    assert rt.client is not None

    idem_key = (request.headers.get("x-idempotency-key") or "").strip()
    if idem_key and rt.payments_store is not None and not req.synthetic:
        existing = await asyncio.to_thread(rt.payments_store.get_by_idempotency_key, idem_key)
        if existing is not None:
            if (
                existing["sender"] != req.sender
                or existing["merchant"] != req.merchant
                or existing["currency"] != req.currency.upper()
                or abs(float(existing["amount"]) - float(req.amount)) > 1e-6
            ):
                return JSONResponse(
                    status_code=409,
                    content={"error": "idempotency_key_payload_mismatch", "idempotency_key": idem_key},
                )
            return JSONResponse(
                status_code=int(existing["status_code"]),
                content={
                    "tx_id": existing["tx_id"],
                    "trace_id": existing["trace_id"],
                    "sender": existing["sender"],
                    "merchant": existing["merchant"],
                    "amount": existing["amount"],
                    "currency": existing["currency"],
                    "amount_bdt": existing["amount_bdt"],
                    "status_code": int(existing["status_code"]),
                    "response_flags": existing["response_flags"],
                    "target": existing["target_service"],
                    "idempotent_replay": True,
                    "saga_state": existing["saga_state"],
                    "error": existing["error_message"],
                    "payments_pid": rt.pid,
                },
            )

    tx_id = f"KLP-{secrets.token_hex(4).upper()}"
    # Reserve PENDING intent before calling ledger-service to prevent concurrent double-debit
    if idem_key and rt.payments_store is not None and not req.synthetic:
        await asyncio.to_thread(
            rt.payments_store.upsert_intent,
            {
                "idempotency_key": idem_key,
                "tx_id": tx_id,
                "trace_id": trace_id[:16],
                "sender": req.sender,
                "merchant": req.merchant,
                "amount": req.amount,
                "currency": req.currency.upper(),
                "amount_bdt": req.amount,
                "saga_state": "PENDING",
                "status_code": 202,
                "response_flags": "-",
                "target_service": "ledger-service",
                "error_message": "",
            },
        )

    # Fan-out real HTTP calls to kyc-service & fx-rates-service in parallel
    kyc_coro = rt.client.post(f"{SERVICE_URLS['kyc-service']}/kyc/verify", json={"sender": req.sender}, headers=hdrs)
    fx_coro = rt.client.get(f"{SERVICE_URLS['fx-rates-service']}/fx/quote/{req.currency.upper()}", headers=hdrs)
    kyc_res, fx_res = await asyncio.gather(kyc_coro, fx_coro, return_exceptions=True)

    rate = FX_RATES_TO_BDT.get(req.currency.upper(), 1.0)
    if isinstance(fx_res, httpx.Response) and fx_res.status_code == 200:
        rate = float(fx_res.json().get("rate", rate))
    amount_bdt = round(req.amount * rate, 2)

    # Route to ledger-canary vs ledger-service
    is_canary = random.random() < (rt.canary_weight_pct / 100.0)
    target_svc = "ledger-canary" if is_canary else "ledger-service"
    status_code = 200
    response_flags = "-"
    error_reason = ""

    if is_canary:
        try:
            lr = await rt.client.post(
                f"{SERVICE_URLS['ledger-canary']}/ledger/transfer",
                json={"sender": req.sender, "merchant": req.merchant, "amount_bdt": amount_bdt, "synthetic": req.synthetic},
                headers=hdrs,
            )
            status_code = lr.status_code
            if status_code >= 500:
                response_flags = "UPE"
                error_reason = lr.json().get("error", "canary_error")
        except Exception as exc:
            status_code = 503
            response_flags = "UH"
            error_reason = f"ledger-canary unreachable: {exc}"
    else:
        # REAL Envoy DestinationRule connection pool enforcement!
        acquired = False
        async with rt.conn_lock:
            if rt.active_conns < rt.max_connections:
                rt.active_conns += 1
                acquired = True
        if not acquired:
            status_code = 503
            response_flags = "UO"
            error_reason = f"upstream connect error or disconnect/reset before headers. reset reason: overflow (maxConnections={rt.max_connections})"
            rt.emitter.emit_log(
                service="payments-api",
                severity="ERROR",
                body=(
                    f'upstream_cluster="outbound|8080||ledger-service.payments.svc.cluster.local" '
                    f'status=503 response_flags=UO reporter=source msg="{error_reason}"'
                ),
                trace_id=trace_id,
                span_id=span_id,
                attributes={"response_flags": "UO", "reporter": "source", "upstream": "ledger-service"},
            )
        else:
            try:
                if rt.max_connections <= 5:
                    await asyncio.sleep(0.18)
                lr = await rt.client.post(
                    f"{SERVICE_URLS['ledger-service']}/ledger/transfer",
                    json={
                        "tx_id": tx_id,
                        "sender": req.sender,
                        "merchant": req.merchant,
                        "amount_bdt": amount_bdt,
                        "synthetic": req.synthetic,
                    },
                    headers=hdrs,
                )
                status_code = lr.status_code
                if status_code >= 500:
                    response_flags = "UPE"
                    error_reason = "ledger_internal_error"
            except Exception as exc:
                status_code = 503
                response_flags = "UH"
                error_reason = f"no healthy upstream (ledger-service down): {exc}"
                rt.emitter.emit_log(
                    service="payments-api",
                    severity="ERROR",
                    body=f'status=503 response_flags=UH upstream=ledger-service msg="{error_reason}"',
                    trace_id=trace_id,
                    span_id=span_id,
                    attributes={"response_flags": "UH", "upstream": "ledger-service"},
                )
            finally:
                async with rt.conn_lock:
                    rt.active_conns = max(0, rt.active_conns - 1)

    if status_code == 200:
        # Fire-and-forget async settlement call over HTTP (off critical checkout path)
        asyncio.create_task(
            rt.client.post(
                f"{SERVICE_URLS['settlement-service']}/settlement/enqueue",
                json={"tx_id": tx_id, "merchant": req.merchant, "amount_bdt": amount_bdt, "synthetic": req.synthetic},
                headers=hdrs,
            )
        )

    saga_state = "COMMITTED" if status_code == 200 else "FAILED"
    if rt.payments_store is not None and not req.synthetic:
        try:
            await asyncio.to_thread(
                rt.payments_store.upsert_intent,
                {
                    "idempotency_key": idem_key or tx_id,
                    "tx_id": tx_id,
                    "trace_id": trace_id[:16],
                    "sender": req.sender,
                    "merchant": req.merchant,
                    "amount": req.amount,
                    "currency": req.currency.upper(),
                    "amount_bdt": amount_bdt,
                    "saga_state": saga_state,
                    "status_code": status_code,
                    "response_flags": response_flags,
                    "target_service": target_svc,
                    "error_message": error_reason,
                },
            )
        except Exception:
            pass

    elapsed = (time.perf_counter() - t0) * 1000.0
    # Standard Istio/Envoy telemetry, as payments-api's client-side sidecar would report it.
    rt.emitter.inc_counter(
        "istio_requests_total",
        {
            "reporter": "source",
            "source_workload": "payments-api",
            "destination_service": target_svc,
            "response_code": str(status_code),
            "response_flags": response_flags or "-",
        },
    )
    if response_flags == "UO":
        cluster = f"outbound|8080||{target_svc}.kolapata-pay.svc.cluster.local"
        for envoy_metric in ("envoy_cluster_upstream_cx_overflow", "envoy_cluster_upstream_rq_pending_overflow"):
            rt.emitter.inc_counter(envoy_metric, {"cluster": cluster, "workload": "payments-api"})
    rt.record(elapsed, status_code >= 500, is_overflow=(response_flags == "UO"), status_code=status_code)
    rt.emitter.emit_span(
        service="payments-api",
        name="POST /pay",
        trace_id=trace_id,
        span_id=span_id,
        parent_span_id=parent_span,
        start_ns=t0_ns,
        end_ns=time.time_ns(),
        status_code=status_code,
        attributes={"response_flags": response_flags, "target": target_svc},
    )
    return JSONResponse(
        status_code=status_code,
        content={
            "tx_id": tx_id,
            "trace_id": trace_id[:16],
            "sender": req.sender,
            "merchant": req.merchant,
            "amount": req.amount,
            "currency": req.currency.upper(),
            "amount_bdt": amount_bdt,
            "status_code": status_code,
            "response_flags": response_flags,
            "target": target_svc,
            "is_canary": is_canary,
            "saga_state": saga_state,
            "latency_ms": round(elapsed, 1),
            "error": error_reason,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "payments_pid": rt.pid,
        },
    )


# ---------------------------------------------------------------------------
# 7. GATEWAY-EDGE (:9100) — Public Payment API + Distributed Cluster Control
# ---------------------------------------------------------------------------
async def _gateway_forward_payment(req: PaymentRequest, idempotency_key: str = "") -> Dict[str, Any]:
    trace_id = new_trace_id()
    span_id = new_span_id()
    t0_ns = time.time_ns()
    t0 = time.perf_counter()
    assert rt.client is not None

    fwd_headers = {"x-trace-id": trace_id, "x-parent-span-id": span_id}
    if idempotency_key:
        fwd_headers["x-idempotency-key"] = idempotency_key

    try:
        r = await rt.client.post(
            f"{SERVICE_URLS['payments-api']}/pay",
            json=req.model_dump(),
            headers=fwd_headers,
        )
        data = r.json()
        status_code = r.status_code
    except Exception as exc:
        status_code = 503
        data = {
            "tx_id": f"KLP-{secrets.token_hex(4).upper()}",
            "trace_id": trace_id[:16],
            "sender": req.sender,
            "merchant": req.merchant,
            "amount": req.amount,
            "currency": req.currency.upper(),
            "amount_bdt": req.amount,
            "status_code": 503,
            "response_flags": "UH",
            "target": "payments-api",
            "is_canary": False,
            "latency_ms": round((time.perf_counter() - t0) * 1000.0, 1),
            "error": f"payments-api unreachable: {exc}",
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    elapsed = (time.perf_counter() - t0) * 1000.0
    is_canary = bool(data.get("is_canary", False))
    rt.record(elapsed, status_code >= 500)
    rt.emitter.emit_span(
        service="gateway-edge",
        name="POST /api/v1/payments",
        trace_id=trace_id,
        span_id=span_id,
        start_ns=t0_ns,
        end_ns=time.time_ns(),
        status_code=status_code,
    )
    rt.recent_window.append((time.time(), status_code >= 500 and not is_canary, status_code >= 500 and is_canary))
    rt.emitter.set_gauge("kolapata_edge_sli_pct", {"service": "payments-api"}, rt.current_sli_pct())

    if not req.synthetic or len(rt.recent_txs) < 12 or status_code >= 500:
        rt.recent_txs.appendleft(data)
    # Persist all real user payments and any 5xx failure to PostgreSQL (Neon) / SQLite
    if rt.db is not None and (not req.synthetic or status_code >= 500):
        try:
            data["synthetic"] = req.synthetic
            await asyncio.to_thread(rt.db.record_transaction, data)
        except Exception:
            pass
    return data


@app.post("/api/v1/payments")
async def gateway_payment(req: PaymentRequest, request: Request) -> JSONResponse:
    req.synthetic = False
    idem_key = (request.headers.get("x-idempotency-key") or "").strip()
    tx = await _gateway_forward_payment(req, idempotency_key=idem_key)
    return JSONResponse(status_code=int(tx.get("status_code", 200 if "tx_id" in tx else 409)), content=tx)


@app.get("/mesh/state")
async def gateway_mesh_state() -> Dict[str, Any]:
    assert rt.client is not None

    async def probe(name: str, url: str) -> Dict[str, Any]:
        if name == rt.role:
            return {**(await healthz()), "url": url, "online": True}
        try:
            r = await rt.client.get(f"{url}/healthz", timeout=1.5)
            d = r.json()
            d["url"] = url
            d["online"] = r.status_code == 200
            return d
        except Exception as exc:
            return {
                "service": name,
                "url": url,
                "online": False,
                "pid": None,
                "status": "DOWN",
                "requests": 0,
                "errors": 0,
                "last_latency_ms": 0,
                "error": str(exc),
            }

    probes = await asyncio.gather(*(probe(n, u) for n, u in SERVICE_URLS.items()))
    sli = rt.current_sli_pct()
    pay_node = next((p for p in probes if p["service"] == "payments-api"), {})
    ledger_node = next((p for p in probes if p["service"] == "ledger-service"), {})
    db_summary: Dict[str, Any] = {"provider": "in-memory", "persisted_transactions": 0, "accounts": [], "revisions": []}
    if rt.db is not None:
        try:
            db_summary = await asyncio.to_thread(rt.db.get_summary, 20)
        except Exception as exc:
            db_summary["error"] = str(exc)

    return {
        "architecture": "distributed-8-microservices",
        "status": "HEALTHY" if sli >= 99.5 else "DEGRADED" if sli >= 95.0 else "CRITICAL_503_OUTAGE",
        "edge_sli_pct": sli,
        "canary_error_share_pct": rt.current_canary_error_pct(),
        "online_services": sum(1 for p in probes if p.get("online")),
        "total_services": len(probes),
        "database": db_summary,
        "config": {
            "build_version": pay_node.get("build_version", rt.build_version),
            "git_revision": pay_node.get("git_revision", rt.git_revision),
            "ledger_max_connections": pay_node.get("max_connections", 200),
            "traffic": {**traffic_model.describe(), "current_rps": getattr(rt, "current_rps", None), "base_rps": rt.traffic_rps},
            "ledger_latency_ms": ledger_node.get("latency_ms", 18),
            "traffic_enabled": rt.traffic_enabled,
            "traffic_rps": rt.traffic_rps,
        },
        "services": probes,
        "recent_transactions": list(rt.recent_txs)[:16],
        "otlp": {
            "endpoint": rt.emitter.endpoint,
            "healthy": rt.emitter.last_flush_ok,
            "flushes_sent": rt.emitter.flushes_sent,
        },
    }


@app.get("/mesh/deploy/status")
async def gateway_deploy_status() -> Dict[str, Any]:
    return gitops_deploy.STATE.snapshot() if gitops_deploy.enabled() else {"mode": "direct", "steps": []}


@app.post("/mesh/chaos/connection-pool")
async def gateway_chaos_pool() -> Dict[str, Any]:
    assert rt.client is not None
    if gitops_deploy.enabled():
        # Real bad deploy: PR -> required checks -> merge; the GitOps controller syncs it.
        if not gitops_deploy.STATE.active:
            rt.traffic_rps = 12
            asyncio.create_task(gitops_deploy.run_bad_deploy(2))
        return gitops_deploy.STATE.snapshot()
    rt.traffic_rps = 12
    r = await rt.client.post(
        f"{SERVICE_URLS['payments-api']}/admin/config",
        json={"max_connections": 2, "build_version": "v2.14.1-bad-pool", "git_revision": "a41f9c2"},
    )
    if rt.db is not None:
        await asyncio.to_thread(
            rt.db.record_revision,
            revision="a41f9c2",
            build_version="v2.14.1-bad-pool",
            action="chaos_deploy",
            message="hotfix: cap ledger maxConnections 200 -> 2",
            max_connections=2,
            latency_ms=18,
        )
    return r.json()


@app.post("/mesh/chaos/canary-fail")
async def gateway_chaos_canary() -> Dict[str, Any]:
    assert rt.client is not None
    await rt.client.post(
        f"{SERVICE_URLS['payments-api']}/admin/config",
        json={"canary_weight_pct": 15, "build_version": "v2.14.2-canary-bug", "git_revision": "b93e11c"},
    )
    r = await rt.client.post(
        f"{SERVICE_URLS['ledger-canary']}/admin/config",
        json={"fail_rate": 1.0, "build_version": "v2.14.2-canary-bug", "git_revision": "b93e11c"},
    )
    return r.json()


@app.post("/mesh/chaos/latency")
async def gateway_chaos_latency() -> Dict[str, Any]:
    assert rt.client is not None
    r = await rt.client.post(
        f"{SERVICE_URLS['ledger-service']}/admin/config",
        json={"latency_ms": 380, "build_version": "v2.14.3-slow-db", "git_revision": "c88d42a"},
    )
    return r.json()


@app.post("/mesh/rollback")
async def gateway_rollback() -> Dict[str, Any]:
    assert rt.client is not None
    rt.traffic_rps = 5
    await asyncio.gather(
        rt.client.post(
            f"{SERVICE_URLS['payments-api']}/admin/config",
            json={"max_connections": 200, "canary_weight_pct": 5, "build_version": "v2.14.0-stable", "git_revision": "7c21e0b"},
        ),
        rt.client.post(
            f"{SERVICE_URLS['ledger-service']}/admin/config",
            json={"latency_ms": 18, "fail_rate": 0.0, "build_version": "v2.14.0-stable", "git_revision": "7c21e0b"},
        ),
        rt.client.post(
            f"{SERVICE_URLS['ledger-canary']}/admin/config",
            json={"fail_rate": 0.0, "build_version": "v2.14.0-stable", "git_revision": "7c21e0b"},
        ),
    )
    if rt.db is not None:
        await asyncio.to_thread(
            rt.db.record_revision,
            revision="7c21e0b",
            build_version="v2.14.0-stable",
            action="rollback",
            message="LIVE ROLLBACK: reverted to previous known-good build (maxConnections=200)",
            max_connections=200,
            latency_ms=18,
        )
    return {"rolled_back": True, "build_version": "v2.14.0-stable", "git_revision": "7c21e0b"}


@app.get("/", response_class=HTMLResponse)
async def gateway_ui() -> str:
    return """<!doctype html>
<html lang="en" class="dark">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Kolapata Pay — 8 Distributed Microservices</title>
  <script src="https://cdn.tailwindcss.com"></script>
</head>
<body class="min-h-screen bg-[#070b09] text-stone-100 font-sans">
  <div class="mx-auto max-w-6xl p-5 space-y-5">
    <header class="flex flex-wrap items-center justify-between gap-4 rounded-2xl border border-emerald-400/20 bg-[#0d1512] p-5">
      <div>
        <div class="flex items-center gap-2">
          <span class="h-2.5 w-2.5 rounded-full bg-emerald-400 animate-pulse"></span>
          <span class="font-mono text-xs uppercase tracking-wider text-emerald-300">Kolapata Pay Ltd. · 8 Distributed Microservices (:9100–:9107)</span>
        </div>
        <h1 class="mt-1 text-2xl font-bold text-white">Kolapata Pay — Distributed Service Mesh</h1>
        <p class="text-xs text-stone-400">8 independent HTTP processes with W3C distributed trace propagation, live OTLP telemetry → Prometheus, Loki, Tempo &amp; Grafana.</p>
      </div>
      <div class="flex flex-wrap items-center gap-2">
        <a href="http://localhost:8000/ui/services" target="_blank" class="rounded-xl border border-emerald-400/40 bg-emerald-400/10 px-3 py-2 font-mono text-xs font-bold text-emerald-300 hover:bg-emerald-400/20">CHA-BAGAN OPS AI (:8000) ↗</a>
        <a href="http://localhost:3000" target="_blank" class="rounded-xl border border-sky-400/40 bg-sky-400/10 px-3 py-2 font-mono text-xs font-bold text-sky-300 hover:bg-sky-400/20">Grafana Live (:3000) ↗</a>
      </div>
    </header>

    <div class="grid grid-cols-2 gap-3 lg:grid-cols-4">
      <div class="rounded-xl border border-white/10 bg-[#0d1512] p-4">
        <div class="font-mono text-[10px] uppercase text-stone-400">Live Edge SLI (60s)</div>
        <div id="kpi-sli" class="mt-1 text-3xl font-bold text-emerald-300">100.00%</div>
        <div id="kpi-status" class="mt-1 font-mono text-[11px] text-emerald-400">HEALTHY</div>
      </div>
      <div class="rounded-xl border border-white/10 bg-[#0d1512] p-4">
        <div class="font-mono text-[10px] uppercase text-stone-400">Microservices Online</div>
        <div id="kpi-online" class="mt-1 text-3xl font-bold text-emerald-300">8 / 8</div>
        <div class="mt-1 font-mono text-[11px] text-stone-400">Independent HTTP PIDs</div>
      </div>
      <div class="rounded-xl border border-white/10 bg-[#0d1512] p-4">
        <div class="font-mono text-[10px] uppercase text-stone-400">Active Build &amp; Pool</div>
        <div id="kpi-build" class="mt-1 font-mono text-sm font-bold text-white">v2.14.0-stable</div>
        <div id="kpi-pool" class="mt-1 font-mono text-[11px] text-stone-400">maxConnections: 200</div>
      </div>
      <div class="rounded-xl border border-white/10 bg-[#0d1512] p-4">
        <div class="font-mono text-[10px] uppercase text-stone-400">Ledger Database</div>
        <div id="kpi-db" class="mt-1 font-mono text-lg font-bold text-sky-300">POSTGRESQL</div>
        <div id="kpi-db-tx" class="mt-1 font-mono text-[11px] text-stone-400">0 persisted txs</div>
      </div>
    </div>

    <div class="grid grid-cols-1 gap-5 lg:grid-cols-12">
      <section class="rounded-2xl border border-white/10 bg-[#0d1512] p-5 lg:col-span-5 space-y-4">
        <h2 class="text-sm font-bold text-white">Send Live Distributed Payment</h2>
        <div class="space-y-3 text-xs">
          <div>
            <label class="block font-mono text-[10px] text-stone-400 mb-1">SENDER</label>
            <select id="sender" class="w-full rounded-lg border border-white/15 bg-black/50 px-3 py-2 text-white">
              <option value="rahim.udd@kolapata.pay">rahim.udd@kolapata.pay</option>
              <option value="farhana.k@kolapata.pay">farhana.k@kolapata.pay</option>
              <option value="tanvir.h@kolapata.pay">tanvir.h@kolapata.pay</option>
            </select>
          </div>
          <div>
            <label class="block font-mono text-[10px] text-stone-400 mb-1">MERCHANT</label>
            <select id="merchant" class="w-full rounded-lg border border-white/15 bg-black/50 px-3 py-2 text-white">
              <option value="sylhet-tea-mart">sylhet-tea-mart</option>
              <option value="dhaka-metro-rail">dhaka-metro-rail</option>
              <option value="chattogram-port-pay">chattogram-port-pay</option>
            </select>
          </div>
          <div class="grid grid-cols-2 gap-2">
            <div>
              <label class="block font-mono text-[10px] text-stone-400 mb-1">AMOUNT</label>
              <input id="amount" type="number" value="1250" class="w-full rounded-lg border border-white/15 bg-black/50 px-3 py-2 text-white" />
            </div>
            <div>
              <label class="block font-mono text-[10px] text-stone-400 mb-1">CURRENCY</label>
              <select id="currency" class="w-full rounded-lg border border-white/15 bg-black/50 px-3 py-2 text-white">
                <option value="BDT">BDT (৳)</option>
                <option value="USD">USD ($)</option>
                <option value="EUR">EUR (€)</option>
                <option value="GBP">GBP (£)</option>
              </select>
            </div>
          </div>
          <button onclick="sendPayment()" class="w-full rounded-xl bg-emerald-400 py-2.5 font-bold text-stone-950 hover:bg-emerald-300">
            Pay Now (6-Hop Distributed HTTP Call)
          </button>
          <div id="pay-result" class="hidden rounded-xl border p-3 font-mono text-[11px]"></div>
        </div>

        <div class="border-t border-white/10 pt-4 space-y-2">
          <h3 class="font-mono text-[11px] font-bold uppercase text-amber-300">Live Distributed Faults &amp; Build Rollback</h3>
          <div class="grid grid-cols-1 gap-2 sm:grid-cols-2">
            <button onclick="callChaos('/mesh/chaos/connection-pool')" class="rounded-lg border border-red-500/45 bg-red-500/15 px-3 py-2 font-mono text-[11px] font-bold text-red-200 hover:bg-red-500/25">
              💥 Deploy Bad Pool (200→2)
            </button>
            <button onclick="callChaos('/mesh/chaos/canary-fail')" class="rounded-lg border border-amber-400/45 bg-amber-400/15 px-3 py-2 font-mono text-[11px] font-bold text-amber-200 hover:bg-amber-400/25">
              🐤 Break Canary (:9105)
            </button>
            <button onclick="callChaos('/mesh/chaos/latency')" class="rounded-lg border border-violet-400/45 bg-violet-400/15 px-3 py-2 font-mono text-[11px] font-bold text-violet-200 hover:bg-violet-400/25">
              🐢 Slow Ledger (:9102)
            </button>
            <button onclick="callChaos('/mesh/rollback')" class="rounded-lg border border-emerald-400/50 bg-emerald-500/20 px-3 py-2 font-mono text-[11px] font-bold text-emerald-200 hover:bg-emerald-500/30">
              ↩ Rollback to Previous Build
            </button>
          </div>
          <div id="deploy-status" hidden class="mt-3 rounded-lg border border-sky-400/30 bg-sky-400/10 p-3 font-mono text-[11px] leading-relaxed text-sky-100"></div>
        </div>
      </section>

      <section class="rounded-2xl border border-white/10 bg-[#0d1512] p-5 lg:col-span-7 space-y-4">
        <div class="flex items-center justify-between">
          <h2 class="text-sm font-bold text-white">8 Distributed Microservices (Live Port &amp; PID Probe)</h2>
          <span class="font-mono text-[10px] text-stone-400">Probes :9100–:9107 every 1.5s</span>
        </div>
        <div id="services-grid" class="grid grid-cols-2 gap-2.5 sm:grid-cols-4"></div>

        <div class="border-t border-white/10 pt-3">
          <h3 class="mb-2 text-xs font-bold text-white">Live Distributed Transactions &amp; Envoy Flags</h3>
          <div id="tx-list" class="max-h-56 space-y-1.5 overflow-y-auto font-mono text-[11px]"></div>
        </div>
      </section>
    </div>
  </div>

  <script>
    async function refresh() {
      const res = await fetch('/mesh/state');
      const d = await res.json();
      const sliEl = document.getElementById('kpi-sli');
      sliEl.textContent = d.edge_sli_pct.toFixed(2) + '%';
      sliEl.className = 'mt-1 text-3xl font-bold ' + (d.edge_sli_pct < 95 ? 'text-red-400' : d.edge_sli_pct < 99.5 ? 'text-amber-300' : 'text-emerald-300');
      document.getElementById('kpi-status').textContent = d.status;
      document.getElementById('kpi-online').textContent = d.online_services + ' / ' + d.total_services;
      document.getElementById('kpi-build').textContent = d.config.build_version + ' (' + d.config.git_revision + ')';
      document.getElementById('kpi-pool').textContent = 'maxConnections: ' + d.config.ledger_max_connections + ' · ' + d.config.ledger_latency_ms + 'ms';
      const db = d.database || {};
      document.getElementById('kpi-db').textContent = (db.provider || 'sqlite').toUpperCase();
      document.getElementById('kpi-db-tx').textContent = (db.persisted_transactions || 0) + ' persisted txs · OTLP ' + d.otlp.flushes_sent;

      document.getElementById('services-grid').innerHTML = d.services.map(s => {
        const port = (s.url || '').split(':').pop();
        const errRate = s.requests ? ((s.errors / s.requests) * 100).toFixed(1) : '0.0';
        const bad = !s.online || (s.errors > 0 && parseFloat(errRate) > 1.0);
        return `<div class="rounded-xl border ${!s.online ? 'border-red-500 bg-red-950/40' : bad ? 'border-red-500/45 bg-red-950/20' : 'border-white/10 bg-black/30'} p-2.5 font-mono text-[10px]">
          <div class="flex items-center justify-between gap-1">
            <span class="truncate font-bold text-white">${s.service}</span>
            <span class="${s.online ? 'text-emerald-300' : 'text-red-400'}">:${port}</span>
          </div>
          <div class="mt-0.5 text-[9px] text-stone-500">${s.online ? 'PID ' + s.pid : 'OFFLINE / DOWN'}</div>
          <div class="mt-1 flex justify-between text-stone-400"><span>Req:</span><strong class="text-stone-200">${s.requests}</strong></div>
          <div class="flex justify-between text-stone-400"><span>Err:</span><strong class="${s.errors > 0 ? 'text-red-300' : 'text-emerald-300'}">${s.errors} (${errRate}%)</strong></div>
          <div class="flex justify-between text-stone-400"><span>Lat:</span><strong class="text-sky-300">${s.last_latency_ms}ms</strong></div>
        </div>`;
      }).join('');

      document.getElementById('tx-list').innerHTML = d.recent_transactions.map(t => {
        const ok = t.status_code < 500;
        return `<div class="flex flex-wrap items-center justify-between gap-2 rounded-lg border ${ok ? 'border-white/5 bg-black/25' : 'border-red-500/35 bg-red-950/25'} px-2.5 py-1.5">
          <span class="${ok ? 'text-emerald-300' : 'text-red-300'} font-bold">${t.status_code} ${t.response_flags !== '-' ? t.response_flags : 'OK'}</span>
          <span class="text-stone-200">${t.tx_id} · ${t.amount} ${t.currency} → ${t.merchant}</span>
          <span class="text-stone-400">${t.target} · ${t.latency_ms}ms</span>
        </div>`;
      }).join('');
    }

    async function sendPayment() {
      const box = document.getElementById('pay-result');
      box.classList.remove('hidden');
      const res = await fetch('/api/v1/payments', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          sender: document.getElementById('sender').value,
          merchant: document.getElementById('merchant').value,
          amount: parseFloat(document.getElementById('amount').value || '100'),
          currency: document.getElementById('currency').value,
        }),
      });
      const data = await res.json();
      box.className = 'rounded-xl border p-3 font-mono text-[11px] ' + (res.ok ? 'border-emerald-400/40 bg-emerald-950/30 text-emerald-200' : 'border-red-500/50 bg-red-950/40 text-red-200');
      box.textContent = res.ok
        ? `✓ ${data.tx_id} APPROVED (${data.amount_bdt} BDT) via ${data.target} in ${data.latency_ms}ms · trace=${data.trace_id}`
        : `✕ HTTP ${data.status_code} (${data.response_flags}) — ${data.error} · trace=${data.trace_id}`;
      refresh();
    }

    let deployTimer = null;
    async function pollDeploy() {
      const box = document.getElementById('deploy-status');
      try {
        const s = await (await fetch('/mesh/deploy/status')).json();
        if (s.mode !== 'gitops') return;
        box.hidden = false;
        const link = s.pr_url ? ` <a class="underline text-sky-300" href="${s.pr_url}" target="_blank" rel="noopener">PR #${s.pr_number}</a>` : '';
        const lines = (s.steps || []).map(x => `<div>${x.at.slice(11,19)} UTC · ${x.text}</div>`).join('');
        const head = s.error ? 'Bad deploy failed' : s.merged ? 'Bad deploy merged' : s.active ? 'Bad deploy in progress…' : 'Bad deploy';
        box.innerHTML = `<div class="font-bold">${head}${link}</div>${lines}`;
        if (!s.active && deployTimer) { clearInterval(deployTimer); deployTimer = null; }
      } catch (e) { /* gateway restarting */ }
    }
    async function callChaos(url) {
      const r = await fetch(url, { method: 'POST' });
      try {
        const body = await r.json();
        if (body && body.mode === 'gitops') {
          await pollDeploy();
          if (!deployTimer) deployTimer = setInterval(pollDeploy, 3000);
        }
      } catch (e) { /* non-JSON response */ }
      refresh();
    }

    refresh();
    setInterval(refresh, 1500);
  </script>
</body>
</html>"""

