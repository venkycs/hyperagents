#!/bin/sh
# Make the board's RelataDB key once per profile and keep it where the board reads it. Data requests need such
# a key; the admin token only makes them, through a listener on the server's own loopback interface, so this
# runs in the server's network namespace (core/tools/gen_compose_prod.py).
# Keys never go on a command line, which the host's process list shows: curl reads them from its standard input.
set -eu
umask 077
: "${RELATA_ADMIN_TOKEN:?RELATA_ADMIN_TOKEN required}"
DATA_URL="${RELATA_DATA_URL:-http://127.0.0.1:8080}"
ADMIN_URL="${RELATA_ADMIN_URL:-http://127.0.0.1:9091}"
KEY_FILE="${RELATA_KEY_FILE:-/run/relata/board.key}"

call() {   # call KEY CURL-ARGUMENTS...
    key="$1"; shift
    printf 'header = "Authorization: Bearer %s"\n' "$key" | curl -sS --connect-timeout 10 --max-time 60 -K - "$@"
}

if [ -s "$KEY_FILE" ]; then
    code="$(call "$(cat "$KEY_FILE")" -o /dev/null -w '%{http_code}' "$DATA_URL/v1/system/status")"
    case "$code" in
        401|403) echo "[relata-token] the recorded key is refused (HTTP $code); making another" >&2 ;;
        *) echo "[relata-token] the recorded key is kept (HTTP $code)" >&2; exit 0 ;;
    esac
fi
reply="$(call "$RELATA_ADMIN_TOKEN" --fail -X POST -H 'Content-Type: application/json' \
    -d '{"description":"agensh board-service"}' "$ADMIN_URL/admin/tokens")"
secret="$(printf '%s' "$reply" | sed -n 's/.*"secret" *: *"\([^"]*\)".*/\1/p')"
[ -n "$secret" ] || { echo "[relata-token] FATAL: the server answered without a key" >&2; exit 1; }
printf '%s\n' "$secret" > "$KEY_FILE.tmp"
mv -f "$KEY_FILE.tmp" "$KEY_FILE"
echo "[relata-token] key recorded" >&2
