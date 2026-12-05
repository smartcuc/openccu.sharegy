#!/bin/sh
# OpenCCU / RaspberryMatic Update-Check & Auto-Arch Download CGI for Sharegy WSS Client
# Supports strictly: default (returns latest version text/plain) and cmd=download (redirects to matching arch .tar.gz).

REPO="smartcuc/openccu.sharegy"
LOCAL_VERSION="$(cat /usr/local/addons/sharegy/VERSION 2>/dev/null | tr -d '[:space:]')"
[ -z "${LOCAL_VERSION}" ] && LOCAL_VERSION="1.0.3"

# Fetch latest release tag via GitHub /releases/latest redirect (no API rate-limit)
LATEST_URL="$(curl -fsSLI -m 6 -o /dev/null -w '%{url_effective}' "https://github.com/${REPO}/releases/latest" 2>/dev/null || true)"
LATEST_TAG="${LATEST_URL##*/}"
LATEST_VER="${LATEST_TAG#v}"

case "${LATEST_VER}" in
  [0-9]*.[0-9]*) ;;
  *) LATEST_VER="${LOCAL_VERSION}"; LATEST_TAG="v${LOCAL_VERSION}" ;;
esac

# Strict query check: only recognize cmd=download (hardened against arbitrary query injection)
IS_DOWNLOAD=0
case "&${QUERY_STRING}&" in
  *"&cmd=download&"*) IS_DOWNLOAD=1 ;;
esac

if [ "${IS_DOWNLOAD}" -eq 1 ]; then
  UNAME_M="$(uname -m 2>/dev/null || echo x86_64)"
  case "${UNAME_M}" in
    x86_64|amd64) ARCH="amd64" ;;
    aarch64|arm64) ARCH="arm64" ;;
    armv*) ARCH="armv7" ;;
    *) ARCH="amd64" ;;
  esac
  DL_URL="https://github.com/${REPO}/releases/download/${LATEST_TAG}/sharegy-openccu-${LATEST_VER}-${ARCH}.tar.gz"
  echo "Status: 302 Found"
  echo "Location: ${DL_URL}"
  echo "Content-Type: text/html; charset=utf-8"
  echo ""
  echo "<!doctype html><html><head><meta http-equiv=\"refresh\" content=\"0;url=${DL_URL}\"></head><body>Downloading <a href=\"${DL_URL}\">sharegy-openccu-${LATEST_VER}-${ARCH}.tar.gz</a>...</body></html>"
else
  echo "Content-Type: text/plain; charset=utf-8"
  echo "Cache-Control: no-store"
  echo ""
  echo "${LATEST_VER}"
fi
