#!/usr/bin/env bash
# Cross-compiles sharegy-openccu (CGO_ENABLED=0) and builds native OpenCCU / RaspberryMatic .tar.gz add-ons.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
VERSION="$(tr -d '[:space:]' < "${ROOT_DIR}/addon/VERSION")"
DIST_DIR="${ROOT_DIR}/dist"
STAGE_BASE="${DIST_DIR}/stage"

rm -rf "${DIST_DIR}"
mkdir -p "${DIST_DIR}"

build_arch() {
  local label="$1"
  local goarch="$2"
  local goarm="${3:-}"

  echo "==> Building sharegy-openccu v${VERSION} for ${label} (GOARCH=${goarch}${goarm:+ GOARM=${goarm}})..."
  local stage="${STAGE_BASE}/${label}"
  mkdir -p "${stage}/rc.d" "${stage}/root/usr/local/addons/sharegy/bin" \
           "${stage}/root/usr/local/addons/sharegy/www" \
           "${stage}/root/usr/local/addons/sharegy/config"

  (
    cd "${ROOT_DIR}"
    export CGO_ENABLED=0 GOOS=linux GOARCH="${goarch}"
    if [ -n "${goarm}" ]; then
      export GOARM="${goarm}"
    else
      unset GOARM || true
    fi
    go build -trimpath -ldflags="-s -w" \
      -o "${stage}/root/usr/local/addons/sharegy/bin/sharegy-openccu" \
      ./cmd/sharegy-openccu
  )

  # Ensure Unix LF line endings on shell scripts so BusyBox /bin/sh on OpenCCU never fails on CRLF
  tr -d '\r' < "${ROOT_DIR}/addon/update_script" > "${stage}/update_script"
  tr -d '\r' < "${ROOT_DIR}/addon/rc.d/sharegy-openccu" > "${stage}/rc.d/sharegy-openccu"
  tr -d '\r' < "${ROOT_DIR}/internal/webui/index.html" > "${stage}/root/usr/local/addons/sharegy/www/index.html"
  tr -d '\r' < "${ROOT_DIR}/addon/www/api.cgi" > "${stage}/root/usr/local/addons/sharegy/www/api.cgi"
  tr -d '\r' < "${ROOT_DIR}/addon/www/update-check.cgi" > "${stage}/root/usr/local/addons/sharegy/www/update-check.cgi"
  cp "${ROOT_DIR}/addon/VERSION" "${stage}/root/usr/local/addons/sharegy/VERSION"
  cp "${ROOT_DIR}/addon/config.json.example" "${stage}/root/usr/local/addons/sharegy/config/config.json.example"

  chmod 755 "${stage}/update_script" \
            "${stage}/rc.d/sharegy-openccu" \
            "${stage}/root/usr/local/addons/sharegy/www/api.cgi" \
            "${stage}/root/usr/local/addons/sharegy/www/update-check.cgi" \
            "${stage}/root/usr/local/addons/sharegy/bin/sharegy-openccu"
  chmod 644 "${stage}/root/usr/local/addons/sharegy/www/index.html"

  local out_tar="${DIST_DIR}/sharegy-openccu-${VERSION}-${label}.tar.gz"
  tar --owner=0 --group=0 -czf "${out_tar}" -C "${stage}" .
  echo "    Created ${out_tar}"
}

build_arch "arm64" "arm64" ""
build_arch "armv7" "arm" "7"
build_arch "amd64" "amd64" ""

rm -rf "${STAGE_BASE}"
ls -lh "${DIST_DIR}"
