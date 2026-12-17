# NovaCart Checkout Test Target (`test/`)

Standalone target web application physically separate from RecallOps for testing live HTTP monitoring, repo linking, fault injection, and automated Hindsight remediation.

- **Default URL:** `http://localhost:9001`
- **Endpoints:**
  - `GET /` — Interactive Storefront & SRE Fault Simulator UI
  - `GET /health` — Health probe (`200` when Redis pool healthy, `504` when degraded)
  - `GET /metrics` — Live JSON metrics (error rate, p95 latency, Redis connections, HPA replicas)
  - `GET /logs` — Recent structured application logs
  - `POST /api/checkout` — Simulated checkout call driven live by `config/redis-pool.yaml`
  - `POST /api/fault/deploy-441` — Drifts `config/redis-pool.yaml` (`max_connections: 50`, `stabilization_window_seconds: 30`) to trigger a 504 cascade
  - `POST /api/fault/reset` — Restores healthy config (`max_connections: 200`, `stabilization_window_seconds: 300`)

## Run

```powershell
python server.py
```

# testsite
