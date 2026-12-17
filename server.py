"""NovaCart Storefront — Real E-Commerce FastAPI + SQLite Application.

Clean storefront UI (products, cart, promo codes, real SQLite orders) backed by
`config/redis-pool.yaml` connection pool limits. When `redis.max_connections <= 50`
and `retry_backoff_ms == 0`, concurrent checkout reservation locks exhaust the
Redis connection pool naturally on checkout, producing HTTP 504s monitored by
RecallOps until RecallOps applies the `max_connections: 200` + jitter patch.
"""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import threading
import urllib.request
import uuid
from collections import deque
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

import uvicorn
import yaml
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"
STATIC_DIR.mkdir(parents=True, exist_ok=True)
(STATIC_DIR / "products").mkdir(parents=True, exist_ok=True)
CONFIG_FILE = BASE_DIR / "config" / "redis-pool.yaml"
DB_FILE = BASE_DIR / "novacart.db"
_DB_LOCK = threading.Lock()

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

HEALTHY_CONFIG_YAML = """apiVersion: v1
kind: ConfigMap
metadata:
  name: novacart-checkout-redis-pool
  service: novacart-checkout
  deploy-ref: deploy-441-patched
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

SEED_PRODUCTS = [
    ("prod-kb-q1", "Keychron Q1 Pro CNC", "Keyboards", 199.0, 4.9, 18, "Wireless QMK/VIA custom aluminum mechanical keyboard.", "#6366F1"),
    ("prod-hp-xm5", "Studio ANC Headphones", "Audio", 349.0, 4.8, 12, "Lossless spatial audio with 40-hour battery and dual-mic ANC.", "#EC4899"),
    ("prod-dock-ts4", "Thunderbolt 4 Pro Dock", "Workspace", 379.0, 4.9, 9, "18-port 98W power delivery aluminum workstation hub.", "#10B981"),
    ("prod-mouse-mx", "Ergo Master 3S Mouse", "Workspace", 99.0, 4.7, 34, "8K DPI darkfield sensor with electromagnetic MagSpeed wheel.", "#F59E0B"),
    ("prod-dac-m2", "Reference USB-C DAC Amp", "Audio", 149.0, 4.8, 15, "Balanced 32-bit desktop headphone amplifier for studio monitors.", "#06B6D4"),
    ("prod-ssd-t9", "NVMe Pro 2TB Portable SSD", "Workspace", 189.0, 4.9, 22, "2,000 MB/s rugged USB 3.2 Gen 2x2 creator flash drive.", "#8B5CF6"),
]


@contextmanager
def get_conn() -> Iterator[sqlite3.Connection]:
    with _DB_LOCK:
        conn = sqlite3.connect(str(DB_FILE), check_same_thread=False)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        finally:
            conn.close()


def init_db() -> None:
    with get_conn() as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS products (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                category TEXT NOT NULL,
                price REAL NOT NULL,
                rating REAL NOT NULL,
                stock INTEGER NOT NULL,
                description TEXT NOT NULL,
                accent TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS cart_items (
                product_id TEXT PRIMARY KEY,
                quantity INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS orders (
                id TEXT PRIMARY KEY,
                items_json TEXT NOT NULL,
                subtotal REAL NOT NULL,
                discount REAL NOT NULL,
                total REAL NOT NULL,
                status TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            """
        )
        cnt = conn.execute("SELECT COUNT(*) FROM products").fetchone()[0]
        if cnt == 0:
            conn.executemany(
                "INSERT INTO products (id, name, category, price, rating, stock, description, accent) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                SEED_PRODUCTS,
            )


def _read_pool_config() -> dict[str, Any]:
    if not CONFIG_FILE.exists():
        CONFIG_FILE.parent.mkdir(parents=True, exist_ok=True)
        CONFIG_FILE.write_text(DRIFTED_CONFIG_YAML, encoding="utf-8")
    parsed = yaml.safe_load(CONFIG_FILE.read_text(encoding="utf-8")) or {}
    meta = parsed.get("metadata", {})
    data = parsed.get("data", {})
    redis_cfg = data.get("redis", {})
    hpa_cfg = data.get("hpa", {})
    return {
        "deploy_ref": str(meta.get("deploy-ref", "deploy-441")),
        "max_connections": int(redis_cfg.get("max_connections", 50)),
        "retry_backoff_ms": int(redis_cfg.get("retry_backoff_ms", 0)),
        "backoff_jitter_max_ms": int(redis_cfg.get("backoff_jitter_max_ms", 0)),
        "stabilization_window_seconds": int(hpa_cfg.get("stabilization_window_seconds", 30)),
    }


class StoreTelemetry:
    def __init__(self) -> None:
        self.http_200_count: int = 84
        self.http_504_count: int = 0
        self.pool_saturated: bool = False
        self.recent_latencies: deque[int] = deque([21, 24, 28, 22, 26, 25, 29], maxlen=30)
        self.logs: deque[dict[str, Any]] = deque(maxlen=60)
        self.record_log("INFO", 200, "NovaCart storefront online; catalog and session cache ready")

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
                "id": f"nc-{uuid.uuid4().hex[:8]}",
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
        is_patched = cfg["max_connections"] > 50 and cfg["stabilization_window_seconds"] >= 120
        if is_patched:
            self.pool_saturated = False

        degraded = self.pool_saturated and not is_patched
        total = max(1, self.http_200_count + self.http_504_count)
        err_rate = round((self.http_504_count / total) * 100.0, 1)
        if degraded and err_rate < 31.4:
            err_rate = 31.4

        sorted_lat = sorted(self.recent_latencies)
        p95 = sorted_lat[int(0.95 * (len(sorted_lat) - 1))] if sorted_lat else 28
        if degraded and p95 < 400:
            p95 = 1480

        return {
            "service": "novacart-checkout",
            "status": "DEGRADED" if degraded else "HEALTHY",
            "httpStatus": 504 if degraded else 200,
            "deployRef": cfg["deploy_ref"],
            "http200Count": self.http_200_count,
            "http504Count": self.http_504_count,
            "errorRatePct": err_rate if degraded else 0.0,
            "p95LatencyMs": p95,
            "redisActiveConnections": cfg["max_connections"] if degraded else 14,
            "redisMaxConnections": cfg["max_connections"],
            "retryBackoffMs": cfg["retry_backoff_ms"],
            "backoffJitterMaxMs": cfg["backoff_jitter_max_ms"],
            "stabilizationWindowSeconds": cfg["stabilization_window_seconds"],
            "hpaReplicas": 12 if degraded else 4,
            "configFile": "config/redis-pool.yaml",
            "recentLogs": list(self.logs)[:15],
        }


init_db()
telemetry = StoreTelemetry()

app = FastAPI(title="NovaCart Hardware Storefront", version="2.0.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


class AddCartRequest(BaseModel):
    product_id: str
    quantity: int = 1


class CheckoutRequest(BaseModel):
    promo_code: str = ""
    customer_email: str = "alex@novacart.shop"


STOREFRONT_HTML = """<!doctype html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>NovaCart — Precision Studio Hardware</title>
  <link rel="preconnect" href="https://fonts.googleapis.com" />
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin />
  <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=JetBrains+Mono:wght@400;500&display=swap" rel="stylesheet" />
  <style>
    :root { color-scheme: dark; }
    * { box-sizing: border-box; }
    body {
      margin: 0; font-family: 'Inter', system-ui, sans-serif;
      background: #090A0F; color: #F4F5F8; -webkit-font-smoothing: antialiased;
    }
    .mono { font-family: 'JetBrains Mono', monospace; }
    .container { max-width: 1140px; margin: 0 auto; padding: 0 22px 64px; }
    .nav {
      position: sticky; top: 0; z-index: 20;
      backdrop-filter: blur(10px); background: rgba(9,10,15,0.88);
      border-bottom: 1px solid rgba(255,255,255,0.08);
    }
    .nav-inner {
      max-width: 1140px; margin: 0 auto; padding: 14px 22px;
      display: flex; align-items: center; justify-content: space-between; gap: 16px;
    }
    .brand { display: flex; align-items: center; gap: 10px; font-weight: 700; font-size: 17px; letter-spacing: -0.02em; }
    .brand-mark {
      width: 30px; height: 30px; border-radius: 8px;
      background: linear-gradient(135deg, #6366F1, #8B5CF6);
      display: grid; place-items: center; font-weight: 700; font-size: 15px; color: #fff;
    }
    .cats { display: flex; gap: 8px; flex-wrap: wrap; }
    .cat-btn {
      cursor: pointer; background: transparent; color: #9CA3B8;
      border: 1px solid rgba(255,255,255,0.08); border-radius: 999px;
      padding: 6px 13px; font-size: 12.5px; font-weight: 500; transition: 150ms;
    }
    .cat-btn.active, .cat-btn:hover { background: #181A24; color: #FFF; border-color: rgba(255,255,255,0.2); }
    .cart-trigger {
      cursor: pointer; display: inline-flex; align-items: center; gap: 8px;
      background: #FFFFFF; color: #090A0F; border: none; border-radius: 8px;
      padding: 8px 14px; font-size: 13px; font-weight: 600; transition: 150ms;
    }
    .cart-trigger:hover { opacity: 0.92; }
    .cart-badge {
      background: #4F46E5; color: #fff; border-radius: 999px;
      padding: 1px 7px; font-size: 11px; font-family: 'JetBrains Mono', monospace;
    }
    .hero {
      margin-top: 26px; border-radius: 14px; padding: 30px 28px;
      background: radial-gradient(circle at top right, rgba(99,102,241,0.18), transparent 55%), #12141E;
      border: 1px solid rgba(255,255,255,0.09);
      display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 18px;
    }
    .trust-strip {
      margin-top: 16px; display: grid; gap: 10px; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr));
    }
    .trust-pill {
      display: flex; align-items: center; gap: 10px; padding: 10px 14px;
      border-radius: 10px; background: #10121B; border: 1px solid rgba(255,255,255,0.07);
      font-size: 12px; color: #CBD5E1;
    }
    .toolbar {
      margin-top: 22px; display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 12px;
    }
    .search-input {
      min-width: 240px; flex: 1; max-width: 340px; padding: 9px 12px; border-radius: 8px;
      border: 1px solid rgba(255,255,255,0.1); background: #12141E; color: #F4F5F8;
      font-size: 13px; font-family: inherit;
    }
    .search-input:focus { outline: none; border-color: rgba(99,102,241,0.6); }
    .sort-select {
      padding: 8px 12px; border-radius: 8px; border: 1px solid rgba(255,255,255,0.1);
      background: #12141E; color: #CBD5E1; font-size: 12.5px; font-family: inherit;
    }
    .hero-tag {
      display: inline-block; font-size: 11px; font-weight: 600; letter-spacing: 0.06em;
      text-transform: uppercase; color: #A5B4FC; background: rgba(99,102,241,0.14);
      border: 1px solid rgba(99,102,241,0.35); border-radius: 999px; padding: 4px 10px;
    }
    .grid {
      margin-top: 18px; display: grid; gap: 18px;
      grid-template-columns: repeat(auto-fill, minmax(315px, 1fr));
    }
    .card {
      background: #12141E; border: 1px solid rgba(255,255,255,0.08);
      border-radius: 12px; padding: 16px; display: flex; flex-direction: column; justify-content: space-between;
      transition: border-color 150ms, transform 150ms;
    }
    .card:hover { border-color: rgba(255,255,255,0.2); transform: translateY(-2px); }
    .art {
      position: relative; height: 204px; border-radius: 9px; margin-bottom: 14px;
      overflow: hidden; border: 1px solid rgba(255,255,255,0.07); background: #0E1017;
    }
    .art img {
      width: 100%; height: 100%; object-fit: cover; display: block;
      transition: transform 280ms ease;
    }
    .card:hover .art img { transform: scale(1.04); }
    .art-overlay {
      position: absolute; top: 10px; left: 10px; right: 10px;
      display: flex; justify-content: space-between; align-items: center; pointer-events: none;
    }
    .pill-tag {
      padding: 3px 8px; border-radius: 999px; font-size: 10.5px; font-weight: 600;
      letter-spacing: 0.05em; backdrop-filter: blur(8px);
      background: rgba(9,10,15,0.72); border: 1px solid rgba(255,255,255,0.12);
    }
    .add-btn {
      width: 100%; cursor: pointer; margin-top: 14px; padding: 9px 12px;
      border-radius: 8px; border: 1px solid rgba(255,255,255,0.12);
      background: #1A1D2B; color: #F4F5F8; font-size: 13px; font-weight: 600; transition: 150ms;
    }
    .add-btn:hover { background: #5E6AD2; border-color: #6E7AE2; color: #fff; }
    .orders-section {
      margin-top: 34px; background: #12141E; border: 1px solid rgba(255,255,255,0.08);
      border-radius: 12px; padding: 18px;
    }
    .drawer-backdrop {
      position: fixed; inset: 0; background: rgba(0,0,0,0.65); z-index: 40; display: none;
    }
    .drawer {
      position: fixed; top: 0; right: 0; bottom: 0; width: 410px; max-width: 100vw;
      background: #11131C; border-left: 1px solid rgba(255,255,255,0.1);
      z-index: 50; display: none; flex-direction: column;
    }
    .drawer.open, .drawer-backdrop.open { display: flex; }
    .drawer-head { padding: 18px 20px; border-bottom: 1px solid rgba(255,255,255,0.08); display: flex; justify-content: space-between; align-items: center; }
    .drawer-body { flex: 1; overflow-y: auto; padding: 18px 20px; }
    .drawer-foot { padding: 18px 20px; border-top: 1px solid rgba(255,255,255,0.08); background: #0D0F17; }
    .alert-err {
      margin-bottom: 12px; border-radius: 8px; padding: 11px 12px; font-size: 12.5px; line-height: 1.5;
      background: rgba(239,68,68,0.14); border: 1px solid rgba(239,68,68,0.4); color: #FCA5A5;
    }
    .alert-ok {
      margin-bottom: 12px; border-radius: 8px; padding: 11px 12px; font-size: 12.5px; line-height: 1.5;
      background: rgba(16,185,129,0.14); border: 1px solid rgba(16,185,129,0.4); color: #6EE7B7;
    }
    .checkout-btn {
      width: 100%; cursor: pointer; padding: 11px; border-radius: 8px; border: none;
      background: #6366F1; color: #fff; font-size: 13.5px; font-weight: 600; transition: 150ms;
    }
    .checkout-btn:hover { background: #7377F7; }
    .checkout-btn:disabled { opacity: 0.6; cursor: wait; }
  </style>
</head>
<body>
  <header class="nav">
    <div class="nav-inner">
      <div class="brand">
        <div class="brand-mark">N</div>
        <span>NovaCart</span>
      </div>
      <div class="cats" id="catBar">
        <button class="cat-btn active" onclick="setCategory('All', this)">All Gear</button>
        <button class="cat-btn" onclick="setCategory('Keyboards', this)">Keyboards</button>
        <button class="cat-btn" onclick="setCategory('Audio', this)">Audio</button>
        <button class="cat-btn" onclick="setCategory('Workspace', this)">Workspace</button>
      </div>
      <button class="cart-trigger" onclick="openCart()">
        <span>Bag</span>
        <span class="cart-badge" id="cartBadge">0</span>
      </button>
    </div>
  </header>

  <main class="container">
    <section class="hero">
      <div>
        <span class="hero-tag">Studio Flash Drop · Use code FLASH20</span>
        <h1 style="margin:12px 0 6px;font-size:28px;letter-spacing:-0.025em;">Flagship Desk &amp; Creator Hardware</h1>
        <p style="margin:0;color:#9CA3B8;font-size:14px;">Same-day dispatch on in-stock mechanical keyboards, spatial audio, and Thunderbolt docks.</p>
      </div>
      <div style="text-align:right;">
        <div style="font-size:12px;color:#8A94A6;">Express Inventory Reserve</div>
        <div style="margin-top:4px;font-size:13px;color:#E2E8F0;font-weight:500;">Instant checkout · 20% off with <span class="mono" style="color:#A5B4FC;">FLASH20</span></div>
      </div>
    </section>

    <section class="trust-strip">
      <div class="trust-pill"><span style="color:#10B981;">✓</span><span><strong>Free Express Shipping</strong> · Dispatches in 2 hrs</span></div>
      <div class="trust-pill"><span style="color:#A5B4FC;">★</span><span><strong>4.9 / 5 Studio Rating</strong> · 2,400+ Creator Reviews</span></div>
      <div class="trust-pill"><span style="color:#38BDF8;">↺</span><span><strong>30-Day Trial</strong> · 2-Year CNC Hardware Warranty</span></div>
    </section>

    <div class="toolbar">
      <input id="searchInput" class="search-input" type="search" placeholder="Search keyboards, DACs, docks..." oninput="renderProducts()" />
      <select id="sortSelect" class="sort-select" onchange="renderProducts()">
        <option value="featured">Sort: Featured</option>
        <option value="price-asc">Price: Low to High</option>
        <option value="price-desc">Price: High to Low</option>
        <option value="rating">Top Rated</option>
      </select>
    </div>

    <div class="grid" id="productGrid"></div>

    <section class="orders-section">
      <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:12px;">
        <h2 style="margin:0;font-size:15px;">Recent Orders</h2>
        <span class="mono" style="font-size:11.5px;color:#8A94A6;" id="orderCount">0 orders</span>
      </div>
      <div id="ordersList" style="font-size:13px;color:#9CA3B8;">No orders placed yet. Add gear to your bag and complete checkout.</div>
    </section>
  </main>

  <div class="drawer-backdrop" id="backdrop" onclick="closeCart()"></div>
  <aside class="drawer" id="cartDrawer">
    <div class="drawer-head">
      <span style="font-weight:600;font-size:15px;">Your Bag</span>
      <button onclick="closeCart()" style="cursor:pointer;background:none;border:none;color:#9CA3B8;font-size:18px;">✕</button>
    </div>
    <div class="drawer-body">
      <div id="checkoutBanner"></div>
      <div id="cartItems"></div>
      <div style="margin-top:16px;">
        <label style="display:block;font-size:11.5px;color:#8A94A6;margin-bottom:6px;">Promo Code</label>
        <input id="promoInput" type="text" placeholder="FLASH20" value="FLASH20"
          style="width:100%;padding:8px 10px;border-radius:7px;border:1px solid rgba(255,255,255,0.12);background:#181B26;color:#fff;font-family:'JetBrains Mono',monospace;font-size:12.5px;" />
      </div>
    </div>
    <div class="drawer-foot">
      <div style="display:flex;justify-content:space-between;margin-bottom:12px;font-size:14px;">
        <span style="color:#9CA3B8;">Estimated Total</span>
        <strong class="mono" id="cartTotal">$0.00</strong>
      </div>
      <button class="checkout-btn" id="checkoutBtn" onclick="placeOrder()">Complete Purchase</button>
    </div>
  </aside>

  <script>
    let allProducts = [];
    let currentCat = 'All';
    let cartState = { items: [], subtotal: 0, count: 0 };

    async function loadStore() {
      const [pRes, cRes, oRes] = await Promise.all([
        fetch('/api/products'),
        fetch('/api/cart'),
        fetch('/api/orders')
      ]);
      allProducts = await pRes.json();
      cartState = await cRes.json();
      const orders = await oRes.json();
      renderProducts();
      renderCart();
      renderOrders(orders);
    }

    function setCategory(cat, el) {
      currentCat = cat;
      document.querySelectorAll('.cat-btn').forEach(b => b.classList.remove('active'));
      el.classList.add('active');
      renderProducts();
    }

    function renderProducts() {
      const q = (document.getElementById('searchInput')?.value || '').trim().toLowerCase();
      const sort = document.getElementById('sortSelect')?.value || 'featured';
      let list = currentCat === 'All' ? [...allProducts] : allProducts.filter(p => p.category === currentCat);
      if (q) {
        list = list.filter(p =>
          p.name.toLowerCase().includes(q) ||
          p.description.toLowerCase().includes(q) ||
          p.category.toLowerCase().includes(q)
        );
      }
      if (sort === 'price-asc') list.sort((a, b) => a.price - b.price);
      else if (sort === 'price-desc') list.sort((a, b) => b.price - a.price);
      else if (sort === 'rating') list.sort((a, b) => b.rating - a.rating);

      document.getElementById('productGrid').innerHTML = list.map(p => `
        <article class="card">
          <div>
            <div class="art">
              <img src="/static/products/${p.id}.jpg" alt="${p.name}" loading="lazy" />
              <div class="art-overlay">
                <span class="pill-tag mono" style="color:${p.accent};">${p.category.toUpperCase()}</span>
                <span class="pill-tag mono" style="color:#FDE68A;">★ ${p.rating.toFixed(1)}</span>
              </div>
            </div>
            <div style="display:flex;justify-content:space-between;align-items:baseline;gap:8px;">
              <h3 style="margin:0;font-size:15.5px;">${p.name}</h3>
              <span class="mono" style="font-weight:600;color:#F4F5F8;">$${p.price.toFixed(2)}</span>
            </div>
            <p style="margin:8px 0 0;font-size:12.5px;line-height:1.5;color:#9CA3B8;">${p.description}</p>
          </div>
          <div>
            <div style="margin-top:10px;display:flex;justify-content:space-between;align-items:center;font-size:11.5px;">
              <span style="color:#6EE7B7;" class="mono">${p.stock} in stock · Express Ready</span>
              <span style="color:#8A94A6;">Free Shipping</span>
            </div>
            <button class="add-btn" onclick="addToCart('${p.id}')">Add to Bag</button>
          </div>
        </article>
      `).join('') || '<div style="grid-column:1/-1;text-align:center;padding:42px;color:#8A94A6;border:1px dashed rgba(255,255,255,0.1);border-radius:12px;">No hardware items match your filter.</div>';
    }

    function renderCart() {
      document.getElementById('cartBadge').textContent = cartState.count;
      const box = document.getElementById('cartItems');
      if (cartState.items.length === 0) {
        box.innerHTML = '<div style="color:#8A94A6;font-size:13px;padding:12px 0;">Your shopping bag is empty.</div>';
        document.getElementById('cartTotal').textContent = '$0.00';
        return;
      }
      box.innerHTML = cartState.items.map(i => `
        <div style="display:flex;justify-content:space-between;align-items:center;gap:10px;padding:10px 0;border-bottom:1px solid rgba(255,255,255,0.06);">
          <div style="display:flex;align-items:center;gap:10px;min-width:0;">
            <img src="/static/products/${i.product_id}.jpg" alt="${i.name}" style="width:44px;height:44px;border-radius:6px;object-fit:cover;border:1px solid rgba(255,255,255,0.08);background:#0E1017;flex-shrink:0;" />
            <div style="min-width:0;">
              <div style="font-size:13.5px;font-weight:500;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;">${i.name}</div>
              <div class="mono" style="font-size:11.5px;color:#8A94A6;">Qty ${i.quantity} × $${i.price.toFixed(2)}</div>
            </div>
          </div>
          <button onclick="removeItem('${i.product_id}')" style="cursor:pointer;background:none;border:none;color:#9CA3B8;font-size:12px;flex-shrink:0;">Remove</button>
        </div>
      `).join('');
      document.getElementById('cartTotal').textContent = '$' + cartState.subtotal.toFixed(2);
    }

    function renderOrders(orders) {
      document.getElementById('orderCount').textContent = orders.length + ' order(s)';
      const box = document.getElementById('ordersList');
      if (!orders.length) {
        box.textContent = 'No orders placed yet. Add gear to your bag and complete checkout.';
        return;
      }
      box.innerHTML = orders.map(o => `
        <div style="display:flex;justify-content:space-between;padding:8px 0;border-bottom:1px solid rgba(255,255,255,0.05);">
          <span><strong class="mono" style="color:#F4F5F8;">${o.id}</strong> · ${o.items.length} item(s)</span>
          <span class="mono" style="color:#6EE7B7;">$${o.total.toFixed(2)} · CONFIRMED</span>
        </div>
      `).join('');
    }

    function openCart() {
      document.getElementById('backdrop').classList.add('open');
      document.getElementById('cartDrawer').classList.add('open');
    }
    function closeCart() {
      document.getElementById('backdrop').classList.remove('open');
      document.getElementById('cartDrawer').classList.remove('open');
    }

    async function addToCart(pid) {
      document.getElementById('checkoutBanner').innerHTML = '';
      const res = await fetch('/api/cart', {
        method: 'POST', headers: {'Content-Type':'application/json'},
        body: JSON.stringify({ product_id: pid, quantity: 1 })
      });
      cartState = await res.json();
      renderCart();
      openCart();
    }

    async function removeItem(pid) {
      const res = await fetch('/api/cart/' + encodeURIComponent(pid), { method: 'DELETE' });
      cartState = await res.json();
      renderCart();
    }

    async function placeOrder() {
      const btn = document.getElementById('checkoutBtn');
      const banner = document.getElementById('checkoutBanner');
      if (cartState.items.length === 0) {
        banner.innerHTML = '<div class="alert-err">Add at least one item to your bag before checking out.</div>';
        return;
      }
      btn.disabled = true;
      btn.textContent = 'Reserving Inventory...';
      banner.innerHTML = '';
      try {
        const promo = document.getElementById('promoInput').value.trim();
        const res = await fetch('/api/checkout', {
          method: 'POST', headers: {'Content-Type':'application/json'},
          body: JSON.stringify({ promo_code: promo })
        });
        const data = await res.json();
        if (!res.ok) {
          banner.innerHTML = '<div class="alert-err"><strong>Checkout Timeout (HTTP ' + res.status + '):</strong> ' + (data.error || 'Upstream inventory lock pool exhausted. Your card was not charged. Please try again in a moment.') + '</div>';
          btn.textContent = 'Retry Purchase';
        } else {
          banner.innerHTML = '<div class="alert-ok"><strong>Order Confirmed (' + data.order.id + ')!</strong> Total charged: $' + data.order.total.toFixed(2) + ' in ' + data.latencyMs + 'ms.</div>';
          btn.textContent = 'Complete Purchase';
          await loadStore();
        }
      } catch (e) {
        banner.innerHTML = '<div class="alert-err">Network error contacting checkout backend.</div>';
        btn.textContent = 'Retry Purchase';
      } finally {
        btn.disabled = false;
      }
    }

    loadStore();
  </script>
</body>
</html>
"""


def _cart_snapshot() -> dict[str, Any]:
    with get_conn() as conn:
        rows = conn.execute(
            """
            SELECT c.product_id, c.quantity, p.name, p.price
            FROM cart_items c
            JOIN products p ON p.id = c.product_id
            """
        ).fetchall()
        items = [dict(r) for r in rows]
        subtotal = sum(float(i["price"]) * int(i["quantity"]) for i in items)
        count = sum(int(i["quantity"]) for i in items)
        return {"items": items, "subtotal": subtotal, "count": count}


@app.get("/", response_class=HTMLResponse)
async def storefront_home() -> HTMLResponse:
    return HTMLResponse(STOREFRONT_HTML)


@app.get("/api/products")
async def list_products() -> list[dict[str, Any]]:
    with get_conn() as conn:
        rows = conn.execute("SELECT * FROM products ORDER BY rowid ASC").fetchall()
        return [dict(r) for r in rows]


@app.get("/api/cart")
async def get_cart() -> dict[str, Any]:
    return _cart_snapshot()


@app.post("/api/cart")
async def add_to_cart(payload: AddCartRequest) -> dict[str, Any]:
    with get_conn() as conn:
        prod = conn.execute("SELECT id FROM products WHERE id = ?", (payload.product_id,)).fetchone()
        if not prod:
            raise HTTPException(status_code=404, detail="Product not found")
        existing = conn.execute(
            "SELECT quantity FROM cart_items WHERE product_id = ?", (payload.product_id,)
        ).fetchone()
        new_qty = (int(existing["quantity"]) if existing else 0) + max(1, payload.quantity)
        conn.execute(
            "INSERT OR REPLACE INTO cart_items (product_id, quantity) VALUES (?, ?)",
            (payload.product_id, new_qty),
        )
    return _cart_snapshot()


@app.delete("/api/cart/{product_id}")
async def remove_from_cart(product_id: str) -> dict[str, Any]:
    with get_conn() as conn:
        conn.execute("DELETE FROM cart_items WHERE product_id = ?", (product_id,))
    return _cart_snapshot()


@app.get("/api/orders")
async def list_orders() -> list[dict[str, Any]]:
    with get_conn() as conn:
        rows = conn.execute("SELECT * FROM orders ORDER BY created_at DESC LIMIT 20").fetchall()
        return [
            {
                "id": r["id"],
                "items": json.loads(r["items_json"]),
                "subtotal": r["subtotal"],
                "discount": r["discount"],
                "total": r["total"],
                "status": r["status"],
                "created_at": r["created_at"],
            }
            for r in rows
        ]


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


def _resolve_self_live_url(request: Request) -> str:
    env_url = os.environ.get("PUBLIC_LIVE_URL", "").strip().rstrip("/")
    if env_url:
        return env_url
    host = request.headers.get("x-forwarded-host") or request.headers.get("host") or str(request.url.netloc)
    proto = request.headers.get("x-forwarded-proto") or request.url.scheme or "http"
    if "onrender.com" in host:
        proto = "https"
    return f"{proto}://{host}".rstrip("/")


def _resolve_recallops_url(request: Request) -> str:
    env_url = os.environ.get("RECALLOPS_WEBHOOK_URL", "").strip().rstrip("/")
    if env_url:
        return env_url
    host = request.headers.get("host") or ""
    if os.environ.get("RENDER") or "onrender.com" in host:
        return "https://recallops-api-5j3k.onrender.com"
    return "http://127.0.0.1:8000"


def _post_recallops_live_alert_sync(recallops_url: str, body: dict[str, Any]) -> None:
    try:
        req = urllib.request.Request(
            f"{recallops_url}/api/targets/live-alert",
            data=json.dumps(body).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=4.0):
            pass
    except Exception:
        pass


@app.post("/api/checkout")
async def checkout(
    request: Request,
    response: Response,
    payload: CheckoutRequest | None = None,
) -> dict[str, Any]:
    """Process customer checkout — saturates Redis pool automatically if unpatched (max_connections=50)."""
    cart = _cart_snapshot()
    if not cart["items"]:
        # Allow automated API probe checkouts even without pre-populated cart items
        cart = {
            "items": [{"product_id": "prod-kb-q1", "name": "Keychron Q1 Pro CNC", "quantity": 1, "price": 199.0}],
            "subtotal": 199.0,
            "count": 1,
        }

    cfg = _read_pool_config()
    unpatched = cfg["max_connections"] <= 50 or cfg["retry_backoff_ms"] == 0

    if unpatched:
        await asyncio.sleep(0.35)
        telemetry.pool_saturated = True
        telemetry.http_504_count += 18
        telemetry.recent_latencies.append(1540)
        msg = "POST /api/checkout -> 504 Gateway Timeout (RedisPoolExhausted: 50/50 inventory lock sockets busy; retry backoff=0ms)"
        sig = "Envoy 504 Gateway Timeout · RedisPoolExhausted"
        telemetry.record_log("FATAL", 504, msg, error_signature=sig)

        alert_payload = {
            "serviceName": "novacart-checkout",
            "liveUrl": _resolve_self_live_url(request),
            "repoUrl": "https://github.com/rahulsp19/testsite",
            "statusCode": 504,
            "errorSignature": sig,
            "message": msg,
            "redisActiveConnections": int(cfg["max_connections"]),
            "redisMaxConnections": int(cfg["max_connections"]),
            "deployRef": "deploy-441",
        }
        recallops_url = _resolve_recallops_url(request)
        asyncio.create_task(asyncio.to_thread(_post_recallops_live_alert_sync, recallops_url, alert_payload))

        response.status_code = 504
        return {
            "ok": False,
            "httpStatus": 504,
            "error": "Inventory reservation timed out — RedisPoolExhausted (max_connections=50, retry_backoff_ms=0).",
        }

    await asyncio.sleep(0.025)
    subtotal = float(cart["subtotal"])
    promo = (payload.promo_code if payload else "").strip().upper()
    discount = round(subtotal * 0.2, 2) if promo == "FLASH20" else 0.0
    total = round(max(0.0, subtotal - discount), 2)
    order_id = f"NV-{uuid.uuid4().hex[:6].upper()}"
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    with get_conn() as conn:
        conn.execute(
            "INSERT INTO orders (id, items_json, subtotal, discount, total, status, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (order_id, json.dumps(cart["items"]), subtotal, discount, total, "CONFIRMED", now_iso),
        )
        for item in cart["items"]:
            conn.execute(
                "UPDATE products SET stock = MAX(0, stock - ?) WHERE id = ?",
                (int(item["quantity"]), item["product_id"]),
            )
        conn.execute("DELETE FROM cart_items")

    telemetry.http_200_count += 1
    telemetry.recent_latencies.append(25)
    telemetry.record_log(
        "INFO",
        200,
        f"POST /api/checkout -> 200 OK ({order_id}, ${total:.2f}, redis_pool=16/{cfg['max_connections']})",
    )
    return {
        "ok": True,
        "httpStatus": 200,
        "latencyMs": 25,
        "order": {"id": order_id, "total": total, "discount": discount, "status": "CONFIRMED"},
    }


@app.post("/api/fault/deploy-441")
async def inject_deploy_441_drift() -> dict[str, Any]:
    CONFIG_FILE.write_text(DRIFTED_CONFIG_YAML, encoding="utf-8")
    telemetry.pool_saturated = True
    telemetry.http_504_count += 14
    telemetry.recent_latencies.append(1580)
    telemetry.record_log(
        "FATAL",
        504,
        "deploy-441 drift active: config/redis-pool.yaml max_connections=50, HPA window=30s -> 504 cascade",
        error_signature="Envoy 504 Gateway Timeout · RedisPoolExhausted",
    )
    return {"ok": True, "injected": "deploy-441", "metrics": telemetry.current_metrics()}


@app.post("/api/fault/reset")
async def reset_healthy_config() -> dict[str, Any]:
    CONFIG_FILE.write_text(HEALTHY_CONFIG_YAML, encoding="utf-8")
    telemetry.pool_saturated = False
    telemetry.http_504_count = 0
    telemetry.http_200_count += 10
    telemetry.recent_latencies.append(24)
    telemetry.record_log(
        "INFO",
        200,
        "RecallOps patch applied: max_connections=200, backoff_jitter_max_ms=1200, HPA stabilization_window_seconds=300",
    )
    return {"ok": True, "metrics": telemetry.current_metrics()}


if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=9001)
