#!/usr/bin/env bash
set -euo pipefail

if [[ "${EUID}" -ne 0 ]]; then
  echo "Please run as root: sudo $0"
  exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

BIN_PATH=""
for candidate in \
  "${SCRIPT_DIR}/rustoctane" \
  "${ROOT_DIR}/target/x86_64-unknown-linux-musl/release/rustoctane" \
  "${ROOT_DIR}/target/release/rustoctane"
do
  if [[ -f "${candidate}" ]]; then
    BIN_PATH="${candidate}"
    break
  fi
done

if [[ -z "${BIN_PATH}" ]]; then
  echo "Could not find compiled 'rustoctane' binary."
  exit 1
fi

CFG_SRC=""
for candidate in "${SCRIPT_DIR}/config.example.toml" "${ROOT_DIR}/config.example.toml"; do
  if [[ -f "${candidate}" ]]; then
    CFG_SRC="${candidate}"
    break
  fi
done

if [[ -z "${CFG_SRC}" ]]; then
  echo "Could not find 'config.example.toml'."
  exit 1
fi

echo "Installing binary from ${BIN_PATH}..."
install -m 0755 "${BIN_PATH}" /usr/local/bin/rustoctane

mkdir -p /etc/rustoctane
if [[ ! -f /etc/rustoctane/config.toml ]]; then
  cp "${CFG_SRC}" /etc/rustoctane/config.toml
  echo "Created /etc/rustoctane/config.toml"
else
  echo "Keeping existing /etc/rustoctane/config.toml"
fi

install -m 0644 "${SCRIPT_DIR}/rustoctane.service" /etc/systemd/system/rustoctane.service
systemctl daemon-reload
systemctl enable --now rustoctane
systemctl restart rustoctane

if command -v curl >/dev/null 2>&1; then
  sleep 1
  echo ""
  echo "Health check (http://127.0.0.1:8080/_rustoctane/health):"
  curl -sf http://127.0.0.1:8080/_rustoctane/health || true
  echo ""
fi

echo ""
echo "RustOctane is running on 127.0.0.1:8080 -> 127.0.0.1:8000."
echo "Next: in /etc/nginx/conf.d/octane_erpqc.conf change 'server 127.0.0.1:8000;' to 'server 127.0.0.1:8080;' and run:"
echo "  sudo nginx -t && sudo systemctl reload nginx"
