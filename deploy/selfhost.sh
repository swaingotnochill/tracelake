#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

DOMAIN="${1:-${TRACELAKE_DOMAIN:-localhost}}"
DOMAIN="${DOMAIN#http://}"
DOMAIN="${DOMAIN#https://}"
DOMAIN="${DOMAIN%%/*}"
ENV_FILE="${TRACELAKE_ENV_FILE:-.env.selfhost}"
CERT_FILE=".tracelake-caddy-root.crt"

if ! command -v docker >/dev/null 2>&1; then
	echo "docker is required" >&2
	exit 1
fi
if ! docker compose version >/dev/null 2>&1; then
	echo "docker compose v2 is required" >&2
	exit 1
fi

if [[ ! -f "$ENV_FILE" ]]; then
	TOKEN="${TRACELAKE_API_TOKEN:-}"
	if [[ -z "$TOKEN" ]]; then
		TOKEN="$(openssl rand -hex 32)"
	fi
	umask 077
	{
		echo "TRACELAKE_DOMAIN=$DOMAIN"
		echo "TRACELAKE_API_TOKEN=$TOKEN"
		echo "TRACELAKE_STORE=${TRACELAKE_STORE:-local}"
		echo "TRACELAKE_BUCKET=${TRACELAKE_BUCKET:-}"
		echo "TRACELAKE_REGION=${TRACELAKE_REGION:-}"
		echo "TRACELAKE_ENDPOINT=${TRACELAKE_ENDPOINT:-}"
		echo "TRACELAKE_PREFIX=${TRACELAKE_PREFIX:-tracelake}"
		echo "TRACELAKE_DATA_PATH=${TRACELAKE_DATA_PATH:-tracelake-data}"
		echo "TRACELAKE_BIND=${TRACELAKE_BIND:-127.0.0.1}"
		echo "TRACELAKE_PORT=${TRACELAKE_PORT:-8080}"
		echo "TRACELAKE_HTTP_PORT=${TRACELAKE_HTTP_PORT:-80}"
		echo "TRACELAKE_HTTPS_PORT=${TRACELAKE_HTTPS_PORT:-443}"
		for name in AWS_SERVER_SIDE_ENCRYPTION AWS_SSE_KMS_KEY_ID \
			AWS_SSE_BUCKET_KEY_ENABLED AWS_SSE_CUSTOMER_KEY_BASE64 \
			AWS_ROLE_ARN AWS_WEB_IDENTITY_TOKEN_FILE; do
			if [[ -n "${!name:-}" ]]; then
				echo "$name=${!name}"
			fi
		done
	} >"$ENV_FILE"
	chmod 600 "$ENV_FILE"
	echo "wrote $ENV_FILE (mode 600; contains the generated API token)"
else
	echo "using existing $ENV_FILE"
fi

COMPOSE=(docker compose --env-file "$ENV_FILE" -f compose.yaml -f compose.tls.yaml)
if [[ "${TRACELAKE_BUILD:-1}" == "1" ]]; then
	"${COMPOSE[@]}" up -d --build
else
	"${COMPOSE[@]}" up -d
fi

PORT="$(awk -F= '$1=="TRACELAKE_PORT"{print $2}' "$ENV_FILE" | tail -1)"
PORT="${PORT:-8080}"
ready=0
for _ in $(seq 1 120); do
	if curl -fsS "http://127.0.0.1:${PORT}/health" >/dev/null 2>&1; then
		ready=1
		break
	fi
	sleep 1
done
if [[ "$ready" != 1 ]]; then
	echo "TraceLake did not become healthy on 127.0.0.1:${PORT}" >&2
	"${COMPOSE[@]}" logs --tail=80 tracelake >&2 || true
	exit 1
fi

if "${COMPOSE[@]}" cp "caddy:/data/caddy/pki/authorities/local/root.crt" "$CERT_FILE" >/dev/null 2>&1; then
	chmod 644 "$CERT_FILE"
fi

HTTPS_PORT="$(awk -F= '$1=="TRACELAKE_HTTPS_PORT"{print $2}' "$ENV_FILE" | tail -1)"
HTTPS_PORT="${HTTPS_PORT:-443}"
STORED_DOMAIN="$(awk -F= '$1=="TRACELAKE_DOMAIN"{print $2}' "$ENV_FILE" | tail -1)"
URL="https://${STORED_DOMAIN:-$DOMAIN}"
if [[ "$HTTPS_PORT" != "443" ]]; then
	URL="${URL}:${HTTPS_PORT}"
fi
echo "TraceLake is running."
echo "  URL:   $URL"
echo "  Token: stored in $ENV_FILE as TRACELAKE_API_TOKEN"
if [[ -f "$CERT_FILE" ]]; then
	echo "  Local CA: $CERT_FILE (use curl --cacert $CERT_FILE $URL)"
else
	echo "  TLS: public ACME certificate (point DNS at this host and allow ports 80 and 443)"
fi
