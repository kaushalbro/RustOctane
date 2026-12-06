# RustOctane

Lightweight Rust edge gateway (`axum` + `hyper` + `moka`) designed to sit between **HestiaCP Nginx** and **Laravel Octane (Swoole)** with zero changes to your ERP PHP code.

## Features
* **Slow-client buffering:** Receives slow mobile/POS uploads and buffers normal responses (`<= 10 MiB` by default) in Rust so Swoole PHP workers free immediately; automatically streams larger chunked/SSE responses.
* **Bot & scanner shield:** Drops common exploit probes (`/.env`, `/.git`, `/wp-login.php`, etc.) before touching PHP.
* **Per-IP token-bucket rate limiter:** Bounded memory cache (`moka`) with route-specific limits (e.g., `/login`, `/api/auth`).
* **Per-route concurrency isolation:** Tokio `Semaphore` caps heavy routes (e.g., `/reports`, `/export`) so concurrent exports cannot starve POS/invoice workers.
* **Optional `moka` HTTP cache + Single-Flight:** Disabled by default (`cache.enabled = false`). When enabled for explicit safe `GET` reference routes, includes `Authorization`/`Cookie` variance, `Set-Cookie`/`no-store` bypass, Single-Flight coalescing, and automatic write invalidation.
* **Loopback health & metrics:** `GET /_rustoctane/health` JSON stats (loopback-only by default).

## Deploy on Your HestiaCP Server (Easy Static Bundle)
A self-contained static `x86_64` Linux bundle (`1.8 MB`) is built at `dist/rustoctane-linux-x86_64.tar.gz` (zero Rust or `glibc` dependencies on the VPS):

1. Copy `dist/rustoctane-linux-x86_64.tar.gz` to your server, extract, and run the installer:
   ```bash
   mkdir -p /tmp/rustoctane && tar -xzf rustoctane-linux-x86_64.tar.gz -C /tmp/rustoctane
   cd /tmp/rustoctane && sudo ./install.sh
   ```
   *(To uninstall cleanly later: `sudo ./uninstall.sh`.)*

2. Point `/etc/nginx/conf.d/octane_erpqc.conf` to `127.0.0.1:8080`:
   ```nginx
   upstream octane_erpqc {
       server 127.0.0.1:8080;
       keepalive 32;
   }
   ```
   Test and reload Nginx:
   ```bash
   sudo nginx -t && sudo systemctl reload nginx
   ```

## Build & Test from Source
```bash
cargo test
cargo build --release
# Optional static musl binary:
cargo build --release --target x86_64-unknown-linux-musl
```

See [GUIDE.md](GUIDE.md) for the full server tuning notes (ZRAM, PHP 8.4 JIT, MySQL, and Octane).
