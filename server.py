"""Standalone NovaCart Storefront & Checkout Test Website (port 9001).

Runs independently from RecallOps in the separate `test/` repository folder.
Dynamically reads `config/redis-pool.yaml` on every request so RecallOps repo
patches immediately restore HTTP 200 health and p95 latency live.
"""

from __future__ import annotations

import asyncio
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import uvicorn
import yaml
from fastapi import FastAPI, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse

BASE_DIR = Path(__file__).resolve().parent
CONFIG_FILE = BASE_DIR / "config" / "redis-pool.yaml"

HEALTHY_CONFIG_YAML = """apiVersion: v1
kind: ConfigMap
metadata:
  name: novacart-checkout-redis-pool
  service: novacart-checkout
  deploy-ref: deploy-440-stable
data:
  redis:
    max_connections: 200
    retry_backoff_ms: 50
    backoff_jitter_max_ms: 1200
    socket_timeout_ms: 2000
  hpa:
    stabilization_window_seconds: 300
    min_replicas: 4
    max_replicas: 12
"""

DRIFTED_CONFIG_YAML = """apiVersion: v1
kind: ConfigMap
metadata:
  name: novacart-checkout-redis-pool
  service: novacart-checkout
  deploy-ref: deploy-441
data:
  redis:
    max_connections: 50
    retry_backoff_ms: 0
    backoff_jitter_max_ms: 0
    socket_timeout_ms: 2000
  hpa:
    stabilization_window_seconds: 30
    min_replicas: 4
    max_replicas: 12
"""


def _read_pool_config() -> dict[str, Any]:
    if not CONFIG_FILE.exists():
        CONFIG_FILE.parent.mkdir(parents=True, exist_ok=True)
        CONFIG_FILE.write_text(HEALTHY_CONFIG_YAML, encoding="utf-8")
    parsed = yaml.safe_load(CONFIG_FILE.read_text(encoding="utf-8")) or {}
    meta = parsed.get("metadata", {})
    data = parsed.get("data", {})
    redis_cfg = data.get("redis", {})
    hpa_cfg = data.get("hpa", {})
    return {
        "deploy_ref": str(meta.get("deploy-ref", "deploy-440")),
        "max_connections": int(redis_cfg.get("max_connections", 200)),
        "retry_backoff_ms": int(redis_cfg.get("retry_backoff_ms", 50)),
        "backoff_jitter_max_ms": int(redis_cfg.get("backoff_jitter_max_ms", 1200)),
        "stabilization_window_seconds": int(hpa_cfg.get("stabilization_window_seconds", 300)),
    }


class TestAppTelemetry:
    def __init__(self) -> None:
        self.http_200_count: int = 128
        self.http_504_count: int = 0
        self.recent_latencies: deque[int] = deque([24, 29, 31, 26, 28, 34, 27, 25], maxlen=30)
        self.logs: deque[dict[str, Any]] = deque(maxlen=60)
        self.record_log("INFO", 200, "NovaCart storefront booted cleanly (redis.max_connections=200)")

    def record_log(
        self,
        level: str,
        http_status: int,
        message: str,
        error_signature: str | None = None,
    ) -> None:
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
        self.logs.appendleft(
            {
                "id": f"test-log-{len(self.logs) + int(datetime.now().timestamp() * 100) % 10000}",
                "timestamp": ts,
                "service": "novacart-checkout",
                "level": level,
                "httpStatus": http_status,
                "errorSignature": error_signature,
                "message": message,
            }
        )

    def current_metrics(self) -> dict[str, Any]:
        cfg = _read_pool_config()
        is_drifted = cfg["max_connections"] <= 50 or cfg["stabilization_window_seconds"] < 120
        total = max(1, self.http_200_count + self.http_504_count)
        error_rate = round((self.http_504_count / total) * 100.0, 1)
        if is_drifted and error_rate < 31.4:
            error_rate = 31.4

        sorted_lat = sorted(self.recent_latencies)
        p95 = sorted_lat[int(0.95 * (len(sorted_lat) - 1))] if sorted_lat else (1480 if is_drifted else 32)
        if is_drifted and p95 < 400:
            p95 = 1480

        return {
            "service": "novacart-checkout",
            "status": "DEGRADED" if is_drifted else "HEALTHY",
            "httpStatus": 504 if is_drifted else 200,
            "deployRef": cfg["deploy_ref"],
            "http200Count": self.http_200_count,
            "http504Count": self.http_504_count,
            "errorRatePct": error_rate if is_drifted else round((self.http_504_count / total) * 100.0, 1),
            "p95LatencyMs": p95,
            "redisActiveConnections": 50 if is_drifted else 22,
            "redisMaxConnections": cfg["max_connections"],
            "retryBackoffMs": cfg["retry_backoff_ms"],
            "backoffJitterMaxMs": cfg["backoff_jitter_max_ms"],
            "stabilizationWindowSeconds": cfg["stabilization_window_seconds"],
            "hpaReplicas": 12 if is_drifted else 4,
            "configFile": "config/redis-pool.yaml",
            "recentLogs": list(self.logs)[:15],
        }


telemetry = TestAppTelemetry()

app = FastAPI(title="NovaCart Test Storefront (RecallOps Target)", version="1.0.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


STOREFRONT_HTML = """<!doctype html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>NovaCart Checkout · Target App for RecallOps</title>
  <link rel="preconnect" href="https://fonts.googleapis.com" />
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin />
  <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=JetBrains+Mono:wght@400;500;600&display=swap" rel="stylesheet" />
  <style>
    :root { color-scheme: dark; }
    * { box-sizing: border-box; }
    body {
      margin: 0; font-family: 'Inter', system-ui, sans-serif;
      background: #0F111A; color: #F3F5F8;
      -webkit-font-smoothing: antialiased;
    }
    .mono { font-family: 'JetBrains Mono', monospace; }
    .wrap { max-width: 1060px; margin: 0 auto; padding: 28px 20px 56px; }
    .topbar {
      display: flex; align-items: center; justify-content: space-between;
      border-bottom: 1px solid rgba(255,255,255,0.08); padding-bottom: 16px; margin-bottom: 24px;
    }
    .badge {
      display: inline-flex; align-items: center; gap: 6px; padding: 4px 10px;
      border-radius: 999px; font-size: 12px; font-weight: 500;
      border: 1px solid rgba(255,255,255,0.1); background: #181B28;
    }
    .dot { width: 8px; height: 8px; border-radius: 50%; background: #10B981; }
    .dot.degraded { background: #EF4444; box-shadow: 0 0 8px rgba(239,68,68,0.8); }
    .grid { display: grid; grid-template-columns: repeat(4, minmax(0,1fr)); gap: 14px; margin-bottom: 20px; }
    .card {
      background: #171A26; border: 1px solid rgba(255,255,255,0.08);
      border-radius: 12px; padding: 16px;
    }
    .label { font-size: 11px; color: #8A94A6; text-transform: uppercase; letter-spacing: 0.05em; }
    .val { margin-top: 8px; font-size: 24px; font-weight: 600; font-family: 'JetBrains Mono', monospace; }
    .two-col { display: grid; grid-template-columns: 1.1fr 0.9fr; gap: 16px; }
    .btn {
      cursor: pointer; border-radius: 8px; padding: 10px 14px; font-size: 13px;
      font-weight: 500; border: 1px solid rgba(255,255,255,0.1);
      background: #23273A; color: #F3F5F8; transition: 150ms ease;
    }
    .btn:hover { background: #2D324A; }
    .btn-primary { background: #5E6AD2; border-color: #6E7AE2; }
    .btn-primary:hover { background: #6E7AE2; }
    .btn-danger { background: rgba(239,68,68,0.16); border-color: rgba(239,68,68,0.45); color: #FCA5A5; }
    .btn-danger:hover { background: rgba(239,68,68,0.26); }
    .btn-green { background: rgba(16,185,129,0.16); border-color: rgba(16,185,129,0.45); color: #6EE7B7; }
    .log-box {
      background: #10121B; border: 1px solid rgba(255,255,255,0.07);
      border-radius: 10px; padding: 12px; max-height: 290px; overflow-y: auto;
      font-family: 'JetBrains Mono', monospace; font-size: 11.5px; line-height: 1.6;
    }
    .log-row { padding: 4px 6px; border-bottom: 1px solid rgba(255,255,255,0.04); }
    .err { color: #FCA5A5; }
    .ok { color: #6EE7B7; }
    @media (max-width: 820px) { .grid, .two-col { grid-template-columns: 1fr; } }
  </style>
</head>
<body>
  <div class="wrap">
    <div class="topbar">
      <div>
        <div style="font-size:18px;font-weight:600;">NovaCart Storefront <span class="mono" style="font-size:13px;color:#818CF8;">(novacart-checkout)</span></div>
        <div style="font-size:12.5px;color:#8A94A6;margin-top:4px;">Standalone target website in <span class="mono">/test</span> · Link this URL &amp; repo inside RecallOps</div>
      </div>
      <div id="statusBadge" class="badge"><span id="statusDot" class="dot"></span><span id="statusText">HEALTHY · 200 OK</span></div>
    </div>

    <div class="grid">
      <div class="card"><div class="label">HTTP Health</div><div id="mStatus" class="val ok">200 OK</div></div>
      <div class="card"><div class="label">p95 Latency</div><div id="mLat" class="val">28ms</div></div>
      <div class="card"><div class="label">Error Rate</div><div id="mErr" class="val">0.0%</div></div>
      <div class="card"><div class="label">Redis Pool</div><div id="mPool" class="val">22 / 200</div></div>
    </div>

    <div class="two-col">
      <div class="card">
        <div style="font-size:14px;font-weight:600;margin-bottom:6px;">Storefront &amp; Fault Controls</div>
        <div style="font-size:12.5px;color:#8A94A6;margin-bottom:16px;">
          Simulate real customer checkouts or inject <span class="mono">deploy-441</span> ConfigMap drift
          (<span class="mono">max_connections: 50</span>) to trigger live HTTP 504 errors observed by RecallOps.
        </div>
        <div style="display:flex;flex-wrap:wrap;gap:10px;margin-bottom:18px;">
          <button class="btn btn-primary" onclick="runCheckout()">Send Real Checkout (POST /api/checkout)</button>
          <button class="btn btn-danger" onclick="triggerFault()">Inject deploy-441 Drift (504 Cascade)</button>
          <button class="btn btn-green" onclick="resetHealthy()">Reset Healthy Config</button>
        </div>

        <div class="card" style="background:#12141F;">
          <div class="label">Live Repo Config (<span class="mono">test/config/redis-pool.yaml</span>)</div>
          <div id="cfgView" class="mono" style="margin-top:10px;font-size:12px;color:#CBD5E1;line-height:1.7;">Loading...</div>
        </div>
      </div>

      <div class="card">
        <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:10px;">
          <span style="font-size:14px;font-weight:600;">Live Request &amp; Error Stream</span>
          <span class="mono" style="font-size:11px;color:#8A94A6;">GET /metrics</span>
        </div>
        <div id="logBox" class="log-box"></div>
      </div>
    </div>
  </div>

  <script>
    async function refresh() {
      const res = await fetch('/metrics');
      const m = await res.json();
      const degraded = m.status !== 'HEALTHY';
      document.getElementById('statusDot').className = 'dot' + (degraded ? ' degraded' : '');
      document.getElementById('statusText').textContent = m.status + ' · ' + m.httpStatus;
      document.getElementById('mStatus').textContent = degraded ? '504 Timeout' : '200 OK';
      document.getElementById('mStatus').className = 'val ' + (degraded ? 'err' : 'ok');
      document.getElementById('mLat').textContent = m.p95LatencyMs + 'ms';
      document.getElementById('mErr').textContent = m.errorRatePct + '%';
      document.getElementById('mPool').textContent = m.redisActiveConnections + ' / ' + m.redisMaxConnections;
      document.getElementById('cfgView').innerHTML =
        'deploy_ref: ' + m.deployRef + '<br>' +
        'redis.max_connections: <b>' + m.redisMaxConnections + '</b><br>' +
        'redis.retry_backoff_ms: ' + m.retryBackoffMs + '<br>' +
        'redis.backoff_jitter_max_ms: ' + m.backoffJitterMaxMs + '<br>' +
        'hpa.stabilization_window_seconds: <b>' + m.stabilizationWindowSeconds + '</b>';

      document.getElementById('logBox').innerHTML = m.recentLogs.map(l =>
        '<div class="log-row ' + (l.httpStatus >= 500 ? 'err' : 'ok') + '">' +
        '[' + l.level + ' ' + l.httpStatus + '] ' + l.message + '</div>'
      ).join('');
    }
    async function runCheckout() { await fetch('/api/checkout', { method: 'POST' }); refresh(); }
    async function triggerFault() { await fetch('/api/fault/deploy-441', { method: 'POST' }); refresh(); }
    async function resetHealthy() { await fetch('/api/fault/reset', { method: 'POST' }); refresh(); }
    refresh();
    setInterval(refresh, 2000);
  </script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
async def storefront_home() -> HTMLResponse:
    return HTMLResponse(STOREFRONT_HTML)


@app.get("/health")
async def health_check(response: Response) -> dict[str, Any]:
    metrics = telemetry.current_metrics()
    if metrics["status"] != "HEALTHY":
        response.status_code = 504
        return {
            "status": "degraded",
            "httpStatus": 504,
            "error": "Envoy 504 Gateway Timeout · RedisPoolExhausted (max_connections=50)",
            "deployRef": metrics["deployRef"],
        }
    return {
        "status": "healthy",
        "httpStatus": 200,
        "deployRef": metrics["deployRef"],
        "redisMaxConnections": metrics["redisMaxConnections"],
    }


@app.get("/metrics")
async def get_metrics() -> dict[str, Any]:
    return telemetry.current_metrics()


@app.get("/logs")
async def get_logs() -> list[dict[str, Any]]:
    return list(telemetry.logs)


@app.post("/api/checkout")
async def simulate_checkout(response: Response) -> dict[str, Any]:
    cfg = _read_pool_config()
    is_drifted = cfg["max_connections"] <= 50 or cfg["stabilization_window_seconds"] < 120
    if is_drifted:
        await asyncio.sleep(0.28)
        telemetry.http_504_count += 1
        telemetry.recent_latencies.append(1420)
        telemetry.record_log(
            "ERROR",
            504,
            "POST /api/checkout -> 504 Gateway Timeout (RedisPoolExhausted: 50/50 sockets busy)",
            error_signature="RedisPoolExhausted: max_connections=50 reached",
        )
        response.status_code = 504
        return {
            "ok": False,
            "httpStatus": 504,
            "error": "RedisPoolExhausted: max_connections=50 reached",
        }

    await asyncio.sleep(0.02)
    telemetry.http_200_count += 1
    telemetry.recent_latencies.append(27)
    telemetry.record_log(
        "INFO",
        200,
        f"POST /api/checkout succeeded in 27ms (redis_pool=22/{cfg['max_connections']})",
    )
    return {"ok": True, "httpStatus": 200, "latencyMs": 27}


@app.post("/api/fault/deploy-441")
async def inject_deploy_441_drift() -> dict[str, Any]:
    CONFIG_FILE.write_text(DRIFTED_CONFIG_YAML, encoding="utf-8")
    telemetry.http_504_count += 14
    telemetry.recent_latencies.append(1580)
    telemetry.record_log(
        "FATAL",
        504,
        "deploy-441 applied: config/redis-pool.yaml drifted (max_connections=50, HPA window=30s) -> Envoy 504 burst",
        error_signature="Envoy 504 Gateway Timeout · RedisPoolExhausted",
    )
    return {"ok": True, "injected": "deploy-441", "metrics": telemetry.current_metrics()}


@app.post("/api/fault/reset")
async def reset_healthy_config() -> dict[str, Any]:
    CONFIG_FILE.write_text(HEALTHY_CONFIG_YAML, encoding="utf-8")
    telemetry.http_504_count = 0
    telemetry.http_200_count += 10
    telemetry.recent_latencies.append(26)
    telemetry.record_log(
        "INFO",
        200,
        "Restored config/redis-pool.yaml baseline (max_connections=200, HPA stabilization_window_seconds=300)",
    )
    return {"ok": True, "metrics": telemetry.current_metrics()}


if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=9001)
