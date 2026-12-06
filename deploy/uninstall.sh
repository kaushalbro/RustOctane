#!/usr/bin/env bash
set -euo pipefail

if [[ "${EUID}" -ne 0 ]]; then
  echo "Please run as root: sudo $0"
  exit 1
fi

if grep -rnq "127.0.0.1:8080" /etc/nginx/ 2>/dev/null; then
  echo "WARNING: Nginx still references 127.0.0.1:8080."
  echo "Point Nginx back to 127.0.0.1:8000 and reload Nginx first so your site doesn't go down."
  exit 1
fi

systemctl disable --now rustoctane 2>/dev/null || true
rm -f /etc/systemd/system/rustoctane.service
systemctl daemon-reload
rm -f /usr/local/bin/rustoctane

echo "RustOctane service and binary removed. (/etc/rustoctane/config.toml was kept.)"
