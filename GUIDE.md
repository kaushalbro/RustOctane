# RustOctane & ERP Server Optimization Guide

This guide documents all server optimizations analyzed and applied for your **HestiaCP + Nginx + Laravel Octane (Swoole) + PHP 8.4 + MySQL + Redis** ERP server (`erpqc.vritico.com`), plus the architecture and next steps for building **RustOctane** with **zero changes to your ERP PHP code**.

---

## 1. Server Profile & Findings Summary

Observed server environment:
* **CPU / RAM:** `2` vCPUs, `7.8 GiB` RAM
* **Web Server:** `nginx/1.31.9` (HestiaCP custom template `laravel-octane`, `http2 on;`, TLS 1.2/1.3 + `ssl_early_data on;`, `upstream octane_erpqc` with `keepalive 32;`)
* **PHP Runtime:** `PHP 8.4.27 (NTS)` CLI + Zend OPcache (`512M` memory, `64M` JIT buffer)
* **Laravel Config (`.env`):** `SESSION_DRIVER=redis`, `QUEUE_CONNECTION=redis`, `CACHE_STORE=redis`
* **Other Apps on Same Box:** ~7 additional Laravel queue/schedule workers sharing the 2 vCPUs

### Key Bottlenecks Identified
1. **OOM Risk & MySQL Memory Limit:** `/etc/mysql/my.cnf` previously had `innodb_buffer_pool_size = 5G`, leaving too little headroom on a 7.8 GiB shared server.
2. **Octane Worker Concurrency:** `erpqc-octane.conf` was reduced to `--workers=2`, meaning 2 slow MySQL/report requests stalled all other ERP users.
3. **PHP 8.4 JIT Disabled by Default:** `opcache.jit_buffer_size = 64M` was allocated, but `opcache.jit` defaulted to disabled (`no value`) in PHP 8.4.
4. **Slow SQL Visibility:** `long_query_time=5` hid 150–350 ms queries responsible for your `200–400 ms` API `GET` latency (server ping is ~40 ms; `/` directly on `127.0.0.1:8000` took ~83–85 ms).
5. **No Edge Shield / Slow-Client Buffer / Route Isolation:** Slow mobile/POS connections, bot scans, and concurrent report exports compete directly for the limited Swoole workers.

---

## 2. Server-Side Optimizations (Zero ERP Code Changes)

### A. ZRAM Compressed Swap *(Done)*
Enabled via `zram-tools` (`/etc/default/zramswap` + `/etc/sysctl.d/99-zram.conf`):
* **Device:** `/dev/zram0` (`3.1G`, `zstd`, priority `100`)
* **Kernel sysctl (`99-zram.conf`):**
  ```ini
  vm.swappiness = 100
  vm.page-cluster = 0
  ```
* **Effect:** Prevents OOM crashes on MySQL/Swoole during spikes and keeps more uncompressed RAM free for InnoDB and file cache. Uses 0% CPU when RAM is available.

### B. PHP 8.4 CLI OPcache JIT *(Done — Restart Octane to Apply)*
In `/etc/php/8.4/cli/conf.d/10-opcache.ini`:
```ini
opcache.jit=tracing
```
*(Clean up the older `opcache.jit=off` line above it if desired, though the last line already overrides it.)*

### C. MySQL Safety & Tuning (`/etc/mysql/my.cnf`) *(Action Required)*
Before restarting MySQL, update these lines in `/etc/mysql/my.cnf`:
```ini
# Safe RAM cap for 7.8 GiB shared server
innodb_buffer_pool_size = 3G
innodb_buffer_pool_instances = 2

# CRITICAL for ERP data safety against power-loss/crash corruption
innodb_doublewrite = 1

# Avoid dropping persistent Octane & queue:work connections too aggressively
wait_timeout = 120

# InnoDB does not use MyISAM key_buffer_size (saves ~224 MB RAM)
key_buffer_size = 32M

# Temporarily log queries slower than 50ms to find missing SQL indexes
slow_query_log = 1
slow_query_log_file = /var/log/mysql/mysql-slow.log
long_query_time = 0.05
```
Apply and verify:
```bash
sudo systemctl restart mysql
sudo mysql -e "SHOW VARIABLES WHERE Variable_name IN ('innodb_buffer_pool_size','innodb_doublewrite','wait_timeout','slow_query_log','long_query_time');"
```
After 10–15 minutes of normal ERP usage, inspect the slowest queries:
```bash
sudo mysqldumpslow -s t -t 15 /var/log/mysql/mysql-slow.log
```
Add missing SQL indexes where full table scans occur, then turn `slow_query_log = 0` (or `long_query_time = 1`) so logs don't fill disk.

### D. Laravel Octane Workers (`/etc/supervisor/conf.d/erpqc-octane.conf`) *(Action Required)*
Once MySQL is capped at `3G`, increase workers back to `4` (without `--watch`):
```ini
command=php /home/vritico_qc/web/erpqc.vritico.com/public_html/artisan octane:start --server=swoole --host=127.0.0.1 --port=8000 --workers=4 --max-requests=2000
```
Reload Supervisor so both `--workers=4` and `opcache.jit=tracing` take effect:
```bash
sudo supervisorctl reread
sudo supervisorctl update
sudo supervisorctl status
```

### E. Nginx Keepalive Polish (`/etc/nginx/nginx.conf`) *(Recommended)*
In `/etc/nginx/nginx.conf`, increase client keepalive so ERP browser sessions stay warm longer between user clicks:
```nginx
keepalive_timeout 120s;
```
Reload Nginx:
```bash
sudo nginx -t && sudo systemctl reload nginx
```

### F. Background Queue Cleanup (Other Apps on Server) *(Optional, High Value)*
* For `saas.vritico.com` and `apitaskmgtmt.vritico.com`, switch `QUEUE_CONNECTION=redis` (with unique `REDIS_PREFIX` per site in `.env`) so they stop polling MySQL every 3 seconds.
* Prefix background `queue:work` Supervisor commands with `nice -n 10` so background jobs yield the 2 CPU cores to live ERP HTTP traffic.

---

## 3. RustOctane Architecture (Next Step)

Instead of rewriting `swoole-src-6.3.0` (which only optimizes the outer ~5–20% around PHP's Zend Engine), **RustOctane** runs as a lightweight **~15–25 MB RAM** reverse-proxy gateway in front of Swoole:

```text
User / POS / Browser
        │
        ▼
┌─────────────────────────────────────────┐
│ HestiaCP Nginx (:443, HTTP/2, TLS 1.3)  │  ← SSL + Static JS/CSS/Images
└───────────────────┬─────────────────────┘
                    │ (upstream keepalive 32)
                    ▼
┌─────────────────────────────────────────┐
│ RustOctane Gateway (127.0.0.1:8080)     │  ← ~15–25 MB RAM, 0 ERP edits
│  1. Bot / scanner drop (~0.05 ms)       │
│  2. Per-IP rate limiter                 │
│  3. Slow-client I/O buffering (~2KB/con)│
│  4. Route concurrency semaphore         │     (limits heavy /reports/* exports)
│  5. Single-Flight + moka RAM cache      │     (safe GETs + write invalidation)
└───────────────────┬─────────────────────┘
                    │ (persistent HTTP/1.1 pool)
                    ▼
┌─────────────────────────────────────────┐
│ Laravel Octane Swoole (127.0.0.1:8000)  │  ← 4 workers, untouched ERP code
└───────────────────┬─────────────────────┘
                    ▼
            MySQL (3G) + Redis
```

### Why This Beats Rewriting Swoole for an ERP
* **Zero risk to ERP logic:** All invoices, ledgers, permissions, and Eloquent code stay in Laravel.
* **Protects your 4 Swoole workers:**
  * Slow 3G/mobile POS connections buffer in Rust (~2 KB/conn) instead of tying up a ~175 MB PHP worker.
  * Concurrent report exports (`/reports/*`, `/export/*`) are capped at `1–2` at a time via Tokio `Semaphore`, keeping `2–3` workers free for POS/invoices.
  * Safe `GET` reference endpoints (menus, settings, taxes, currencies) are served in **<0.1 ms** from `moka` RAM with **Single-Flight** deduplication and automatic cache invalidation on `POST`/`PUT`/`PATCH`/`DELETE`.
* **Optional Phase 2:** Later, only the 3–5 highest-traffic endpoints (e.g., POS barcode lookup, stock availability, live WebSockets) can be moved directly into Rust (`axum` + `sqlx`) talking to your existing MySQL database.

### Analytical Before vs. After (2 vCPU / 4 Swoole Workers)
*(Analytical estimates, not measured benchmarks)*

| Parameter | Tuned Nginx → Swoole (4 workers) | Tuned Nginx → RustOctane → Swoole |
| :--- | :---: | :---: |
| **Uncached ERP Write** *(Invoice / Ledger)* | ~20–50 ms *(+40 ms ping)* | ~20–50 ms *(+~0.2 ms hop + 40 ms ping)* |
| **Safe `GET` Reference Routes** | ~80–300 ms *(hits PHP + DB)* | **<0.1 ms** on server *(~40–45 ms total)* |
| **4 Users Export Reports Together** | All 4 workers blocked → ERP freezes | Max 1–2 run; 2–3 stay free for POS |
| **Slow Mobile / POS Connections** | Ties up ~175 MB PHP worker | Buffered in Rust (~2 KB/connection) |
| **Bot / Scanner / Bad-Auth Flood** | Hits PHP/Laravel on 2 vCPUs | Dropped in Rust (~0.05 ms, 0% PHP) |
| **p99 Latency Under Spikes** | ~150–800+ ms | ~35–100 ms |

---

## 4. What To Do Right Now (Checklist)

1. **Finish Server Tweaks (5 mins):**
   * Fix `innodb_doublewrite = 1`, `wait_timeout = 120`, `key_buffer_size = 32M`, and `slow_query_log = 1` (`long_query_time = 0.05`) in `/etc/mysql/my.cnf`, then restart `mysql`.
   * Update `/etc/supervisor/conf.d/erpqc-octane.conf` to `--workers=4 --max-requests=2000` and run `sudo supervisorctl reread && sudo supervisorctl update`.
   * Set `keepalive_timeout 120s;` in `/etc/nginx/nginx.conf` and reload `nginx`.
2. **Inspect Slow Queries (after 10–15 mins):**
   * Run `sudo mysqldumpslow -s t -t 15 /var/log/mysql/mysql-slow.log` to fix any slow ERP SQL queries with indexes.
3. **Build & Deploy RustOctane:**
   * Scaffold `rustoctane` (`axum` + `hyper` + `moka` + `tower`) in `/home/devil/Projects/RustOctane` (`rustc 1.98.1` / `cargo 1.98.1` are installed locally).
   * Configure via `config.toml`, deploy as a `systemd` service on `127.0.0.1:8080`, and switch `/etc/nginx/conf.d/octane_erpqc.conf` from `127.0.0.1:8000` to `127.0.0.1:8080`.
