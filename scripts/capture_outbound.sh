#!/usr/bin/env bash
# T37: fire the three real outbound calls against the local mock and record
# the wire shape. Tokens are already masked by the mock before writing.
set -euo pipefail
BASE="http://127.0.0.1:8099"
ENDPOINT="aabbccddeeff00112233445566778899aabbccddeeff00112233445566778899"
TOKEN="PLACEHOLDER_TOKEN_NEVER_REAL"

echo "[1/3] bastion register"
curl -sS -X POST "$BASE/api/v1/devices/register" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d "{\"endpoint_id\":\"$ENDPOINT\",\"serial_no\":\"SN-SAMPLE-01\",\"asset_no\":\"ZC-SAMPLE-01\",\"endpoint_class\":\"self_service\",\"bastion_account\":\"ops-sample\",\"bastion_status\":\"reachable\"}" >/dev/null

echo "[2/3] MDM policy PATCH"
curl -sS -X PATCH "$BASE/api/v1/devices/$ENDPOINT/policy" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"camera_enabled":false,"external_ip_allowlist":["10.0.0.0/8"],"medical_preauth_required":true}' >/dev/null

echo "[3/3] ITSM OAuth2 token + incident create"
curl -sS -X POST "$BASE/oauth/token" \
  -H "Content-Type: application/x-www-form-urlencoded" \
  -d "grant_type=client_credentials&client_id=PLACEHOLDER_ID&client_secret=PLACEHOLDER_SECRET" >/dev/null
curl -sS -X POST "$BASE/api/v1/incidents" \
  -H "Authorization: Bearer MASKED" \
  -H "Content-Type: application/json" \
  -d "{\"endpoint_id\":\"$ENDPOINT\",\"title\":\"心跳超时告警\",\"payload_digest\":\"sha256:sample\",\"severity\":\"medium\"}" >/dev/null

echo "captured 3 outbound flows"
