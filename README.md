# RustOctane

Lightweight Rust edge gateway (`axum` + `hyper` + `moka`) designed to sit between **HestiaCP Nginx** and **Laravel Octane (Swoole)** with zero changes to your ERP PHP code.

## Features
* **`mimalloc` allocator (enabled by default):** High-concurrency multi-thread memory allocator (disable with `--no-default-features` when cross-compiling static `musl` without `musl-gcc`).
* **TCP or Unix Domain Socket listener:** Supports `127.0.0.1:8080` or `unix:/run/rustoctane/rustoctane.sock` (eliminates loopback TCP overhead between Nginx and RustOctane).
* **Slow-client buffering:** Receives slow mobile/POS uploads and buffers normal responses (`<= 10 MiB` by default) in Rust so Swoole PHP workers free immediately; automatically streams larger chunked/SSE responses.
* **Bot & scanner shield:** Drops common exploit probes (`/.env`, `/.git`, `/wp-login.php`, etc.) before touching PHP.
* **Per-IP token-bucket rate limiter:** Bounded memory cache (`moka`) with route-specific limits (e.g., `/login`, `/api/auth`).
* **Per-route concurrency isolation:** Tokio `Semaphore` caps heavy routes (e.g., `/reports`, `/export`) so concurrent exports cannot starve POS/invoice workers.
* **Optional `moka` HTTP cache + Single-Flight:** Disabled by default (`cache.enabled = false`). When enabled for explicit safe `GET` reference routes, includes `Authorization`/`Cookie` variance, `Set-Cookie`/`no-store` bypass, Single-Flight coalescing, and automatic write invalidation.
* **Loopback health & metrics:** `GET /_rustoctane/health` JSON stats (loopback-only by default).

## Deploy on Your HestiaCP Server (Easy Static Bundle)
Prebuilt static `x86_64` Linux release artifacts (zero Rust or `glibc` dependencies on the VPS):
* `dist/rustoctane` (`3.5 MB` standalone static binary)
* `dist/rustoctane-linux-x86_64.tar.gz` (`1.5 MB` bundle with `rustoctane`, `config.example.toml`, `rustoctane.service`, `install.sh`, `uninstall.sh`)

1. Copy `dist/rustoctane-linux-x86_64.tar.gz` to your server (or clone with `git clone --depth=1 https://github.com/kaushalbro/RustOctane.git`), extract, and run the installer:
   ```bash
   mkdir -p /tmp/rustoctane && tar -xzf rustoctane-linux-x86_64.tar.gz -C /tmp/rustoctane
   cd /tmp/rustoctane && sudo ./install.sh
   ```
   *(To uninstall cleanly later: `sudo ./uninstall.sh`.)*

2. Point `/etc/nginx/conf.d/octane_erpqc.conf` to `127.0.0.1:8080` (or Unix socket):
   ```nginx
   upstream octane_erpqc {
       server 127.0.0.1:8080;
       # Or for zero-TCP Unix socket mode (with listen_addr = "unix:/run/rustoctane/rustoctane.sock"):
       # server unix:/run/rustoctane/rustoctane.sock;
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
# Native Linux build with mimalloc enabled (best when building directly on your server):
cargo build --release
# Optional static musl binary (without C musl-gcc):
cargo build --release --target x86_64-unknown-linux-musl --no-default-features
```

See [GUIDE.md](GUIDE.md) for the full server tuning notes (ZRAM, PHP 8.4 JIT, MySQL, and Octane).
# RustOctane
