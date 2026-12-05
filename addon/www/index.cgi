#!/bin/sh
# Redirects OpenCCU WebUI Add-on link (/addons/sharegy/index.cgi) to the embedded Sharegy WebUI on port 8789.
HOST="${HTTP_HOST%%:*}"
[ -z "$HOST" ] && HOST="localhost"
PROTO="http"
echo "Status: 302 Found"
echo "Location: ${PROTO}://${HOST}:8789/"
echo "Content-Type: text/html; charset=utf-8"
echo ""
echo "<!doctype html><html><head><meta http-equiv='refresh' content='0;url=${PROTO}://${HOST}:8789/'></head><body>Redirecting to <a href='${PROTO}://${HOST}:8789/'>Sharegy OpenCCU WebUI</a>...</body></html>"
