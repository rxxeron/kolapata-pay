# Kolapata Pay — Distributed 8-Microservice Payment System

Real, distributed 8-microservice payment mesh for **Kolapata Pay Ltd.**, built to emit live OpenTelemetry (OTLP/HTTP) metrics, logs, and distributed traces for **CHA-BAGAN OPS AI**.

## Distributed Microservices Architecture

| Port | Service | Path | Role |
|---:|---|---|---|
| `9100` (`$PORT`) | `gateway-edge` | Edge | Public Payment API (`POST /api/v1/payments`), Live UI & Chaos/Rollback Control |
| `9101` | `payments-api` | Edge | Payment Orchestrator + real Envoy `DestinationRule` connection-pool limiter |
| `9102` | `ledger-service` | Edge | Core double-entry ledger & account balances |
| `9103` | `kyc-service` | Edge | Customer KYC & risk scoring |
| `9104` | `fx-rates-service` | Edge | FX rate quote engine (calls `fx-rates-cache` over HTTP) |
| `9105` | `ledger-canary` | Off-Edge | Excluded 5%–15% canary deployment |
| `9106` | `fx-rates-cache` | Off-Edge | Off-edge FX cache |
| `9107` | `settlement-service` | Off-Edge | Async settlement queue |

Every payment propagates `x-trace-id` and `x-parent-span-id` across real HTTP hops and flushes OTLP traces, logs, and metrics to `KOLAPATA_OTLP_ENDPOINT` (default `http://localhost:4318`).

## Quick Start (Local — 8 Separate Processes)

```bash
pip install -r requirements.txt
python -m kolapata_pay.launch_mesh
```

Open **`http://localhost:9100`**.

## Distributed Docker Compose (8 Containers)

```bash
docker compose up --build -d
```

## Free Cloud Deployment

1. **Render.com (Free Tier — 1-Click Blueprint):**
   - Connect this repo on [Render](https://render.com) → **New + → Blueprint** (uses `render.yaml` + `Dockerfile`).
   - Optionally point `KOLAPATA_OTLP_ENDPOINT` at a free **Grafana Cloud OTLP** endpoint to stream live cloud metrics/logs/traces!
2. **Fly.io / Railway / Koyeb:**
   - Deploy directly from `Dockerfile` (`$PORT` is automatically bound by `gateway-edge`).
