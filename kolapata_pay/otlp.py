"""Lightweight OTLP/HTTP JSON emitter for Kolapata Pay live telemetry.

Pushes real traces, Envoy-format logs, and Prometheus-exported metrics to the
local OpenTelemetry Collector (`http://localhost:4318/v1/{traces,logs,metrics}`)
using stdlib `urllib.request` in a non-blocking background thread.
"""

from __future__ import annotations

import json
import os
import secrets
import threading
import time
import urllib.request
from typing import Any, Dict, List, Optional


OTLP_ENDPOINT = os.environ.get("KOLAPATA_OTLP_ENDPOINT", "http://localhost:4318").rstrip("/")


def _attr(key: str, value: Any) -> Dict[str, Any]:
    if isinstance(value, bool):
        return {"key": key, "value": {"boolValue": value}}
    if isinstance(value, int):
        return {"key": key, "value": {"intValue": str(value)}}
    if isinstance(value, float):
        return {"key": key, "value": {"doubleValue": value}}
    return {"key": key, "value": {"stringValue": str(value)}}


def new_trace_id() -> str:
    return secrets.token_hex(16)


def new_span_id() -> str:
    return secrets.token_hex(8)


class LiveOtlpEmitter:
    """Thread-safe buffered OTLP/HTTP emitter (flushes every ~2 seconds)."""

    def __init__(self, endpoint: str = OTLP_ENDPOINT) -> None:
        self.endpoint = endpoint.rstrip("/")
        self._lock = threading.Lock()
        self._start_ns = str(time.time_ns())
        self._traces_buf: List[Dict[str, Any]] = []
        self._logs_buf: List[Dict[str, Any]] = []
        # Cumulative counters keyed by (metric_name, tuple(sorted(labels.items())))
        self._counters: Dict[tuple[str, tuple[tuple[str, str], ...]], int] = {}
        self._gauges: Dict[tuple[str, tuple[tuple[str, str], ...]], float] = {}
        self.last_flush_ok: bool = True
        self.last_flush_error: str = ""
        self.flushes_sent: int = 0
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._loop, daemon=True, name="kolapata-otlp-flusher")
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()

    def inc_counter(self, name: str, labels: Dict[str, str], value: int = 1) -> None:
        key = (name, tuple(sorted((str(k), str(v)) for k, v in labels.items())))
        with self._lock:
            self._counters[key] = self._counters.get(key, 0) + value

    def set_gauge(self, name: str, labels: Dict[str, str], value: float) -> None:
        key = (name, tuple(sorted((str(k), str(v)) for k, v in labels.items())))
        with self._lock:
            self._gauges[key] = float(value)

    def emit_span(
        self,
        *,
        service: str,
        name: str,
        trace_id: str,
        span_id: str,
        parent_span_id: str = "",
        start_ns: int,
        end_ns: int,
        status_code: int,
        kind: int = 2,
        attributes: Optional[Dict[str, Any]] = None,
    ) -> None:
        attrs = [_attr("http.response.status_code", status_code), _attr("http.status_code", status_code)]
        for k, v in (attributes or {}).items():
            attrs.append(_attr(k, v))
        span: Dict[str, Any] = {
            "traceId": trace_id,
            "spanId": span_id,
            "name": name,
            "kind": kind,
            "startTimeUnixNano": str(start_ns),
            "endTimeUnixNano": str(end_ns),
            "attributes": attrs,
            "status": {"code": 2 if status_code >= 500 else 1},
        }
        if parent_span_id:
            span["parentSpanId"] = parent_span_id
        with self._lock:
            if len(self._traces_buf) < 400:
                self._traces_buf.append({"service": service, "span": span})

    def emit_log(
        self,
        *,
        service: str,
        severity: str,
        body: str,
        trace_id: str = "",
        span_id: str = "",
        attributes: Optional[Dict[str, Any]] = None,
    ) -> None:
        sev_num = 17 if severity == "ERROR" else 13 if severity == "WARN" else 9
        record: Dict[str, Any] = {
            "timeUnixNano": str(time.time_ns()),
            "severityNumber": sev_num,
            "severityText": severity,
            "body": {"stringValue": body},
            "attributes": [_attr(k, v) for k, v in (attributes or {}).items()],
        }
        if trace_id:
            record["traceId"] = trace_id
        if span_id:
            record["spanId"] = span_id
        with self._lock:
            if len(self._logs_buf) < 400:
                self._logs_buf.append({"service": service, "record": record})

    def _post(self, path: str, payload: Dict[str, Any]) -> None:
        req = urllib.request.Request(
            f"{self.endpoint}{path}",
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=3) as resp:
            resp.read()

    def flush_once(self) -> None:
        with self._lock:
            traces = list(self._traces_buf)
            self._traces_buf.clear()
            logs = list(self._logs_buf)
            self._logs_buf.clear()
            counters = dict(self._counters)
            gauges = dict(self._gauges)

        now_ns = str(time.time_ns())
        ok = True
        err_msg = ""

        # 1. Traces
        if traces:
            by_svc: Dict[str, List[Dict[str, Any]]] = {}
            for item in traces:
                by_svc.setdefault(item["service"], []).append(item["span"])
            payload = {
                "resourceSpans": [
                    {
                        "resource": {
                            "attributes": [
                                _attr("service.name", svc),
                                _attr("service.namespace", "kolapata-pay"),
                            ]
                        },
                        "scopeSpans": [{"scope": {"name": "kolapata-mesh"}, "spans": spans}],
                    }
                    for svc, spans in by_svc.items()
                ]
            }
            try:
                self._post("/v1/traces", payload)
            except Exception as exc:
                ok = False
                err_msg = f"traces: {exc}"

        # 2. Logs
        if logs:
            by_svc_l: Dict[str, List[Dict[str, Any]]] = {}
            for item in logs:
                by_svc_l.setdefault(item["service"], []).append(item["record"])
            payload = {
                "resourceLogs": [
                    {
                        "resource": {
                            "attributes": [
                                _attr("service.name", svc),
                                _attr("service.namespace", "kolapata-pay"),
                            ]
                        },
                        "scopeLogs": [{"scope": {"name": "kolapata-mesh"}, "logRecords": recs}],
                    }
                    for svc, recs in by_svc_l.items()
                ]
            }
            try:
                self._post("/v1/logs", payload)
            except Exception as exc:
                ok = False
                err_msg = f"logs: {exc}"

        # 3. Metrics (cumulative monotonic sums + gauges -> Prometheus)
        if counters or gauges:
            metrics_by_name: Dict[str, Dict[str, Any]] = {}
            for (name, labels), val in counters.items():
                m = metrics_by_name.setdefault(
                    name,
                    {
                        "name": name,
                        "sum": {
                            "aggregationTemporality": 2,  # CUMULATIVE
                            "isMonotonic": True,
                            "dataPoints": [],
                        },
                    },
                )
                m["sum"]["dataPoints"].append(
                    {
                        "startTimeUnixNano": self._start_ns,
                        "timeUnixNano": now_ns,
                        "asInt": str(val),
                        "attributes": [_attr(k, v) for k, v in labels],
                    }
                )
            for (name, labels), val in gauges.items():
                m = metrics_by_name.setdefault(
                    name,
                    {"name": name, "gauge": {"dataPoints": []}},
                )
                m["gauge"]["dataPoints"].append(
                    {
                        "timeUnixNano": now_ns,
                        "asDouble": float(val),
                        "attributes": [_attr(k, v) for k, v in labels],
                    }
                )
            payload = {
                "resourceMetrics": [
                    {
                        "resource": {
                            "attributes": [
                                _attr("service.name", "kolapata-pay-mesh"),
                                _attr("service.namespace", "kolapata-pay"),
                            ]
                        },
                        "scopeMetrics": [
                            {
                                "scope": {"name": "kolapata-mesh"},
                                "metrics": list(metrics_by_name.values()),
                            }
                        ],
                    }
                ]
            }
            try:
                self._post("/v1/metrics", payload)
            except Exception as exc:
                ok = False
                err_msg = f"metrics: {exc}"

        self.last_flush_ok = ok
        self.last_flush_error = err_msg
        if ok:
            self.flushes_sent += 1

    def _loop(self) -> None:
        while not self._stop.is_set():
            self._stop.wait(2.0)
            try:
                self.flush_once()
            except Exception as exc:
                self.last_flush_ok = False
                self.last_flush_error = str(exc)
