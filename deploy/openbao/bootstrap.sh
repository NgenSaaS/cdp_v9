#!/bin/sh
# Prepares OpenBao for the platform: initialises it once, mounts KV v2 at "cdp", and writes two
# policies and two tokens:
#   write token  create/update/delete/list, NO read of a value  -> the API (CDP_SECRETS_WRITE_TOKEN_FILE)
#   read token   read only                                       -> pipelines (VAULT_TOKEN_FILE)
# Run it from a container that can reach OpenBao and shares /secrets with the platform:
#   BAO_ADDR=http://openbao:8200 SECRETS_DIR=/secrets sh bootstrap.sh
# Re-running is safe: it issues new tokens and leaves existing secrets alone.
set -eu
ADDR="${BAO_ADDR:-http://openbao:8200}"
DIR="${SECRETS_DIR:-/secrets}"
mkdir -p "$DIR"

until curl -fsS "$ADDR/v1/sys/health?uninitcode=200&sealedcode=200" >/dev/null 2>&1; do sleep 2; done

if curl -fsS "$ADDR/v1/sys/init" | grep -q '"initialized":false'; then
  out=$(curl -fsS -X PUT -d '{"recovery_shares":1,"recovery_threshold":1}' "$ADDR/v1/sys/init")
  echo "$out" | sed -n 's/.*"root_token":"\([^"]*\)".*/\1/p' > "$DIR/openbao_root_token"
  echo "$out" | sed -n 's/.*"recovery_keys":\["\([^"]*\)".*/\1/p' > "$DIR/openbao_recovery_key"
  chmod 600 "$DIR/openbao_root_token" "$DIR/openbao_recovery_key"
  echo "initialised; keep $DIR/openbao_recovery_key and the unseal key somewhere safe, off this host"
fi
ROOT=$(cat "$DIR/openbao_root_token")
api() { curl -fsS -H "X-Vault-Token: $ROOT" "$@"; }

api -X POST -d '{"type":"kv","options":{"version":"2"}}' "$ADDR/v1/sys/mounts/cdp" >/dev/null 2>&1 || true
api -X PUT -d '{"policy":"path \"cdp/data/*\" { capabilities = [\"create\", \"update\"] }\npath \"cdp/metadata/*\" { capabilities = [\"read\", \"list\", \"delete\"] }"}' "$ADDR/v1/sys/policies/acl/cdp-api" >/dev/null
api -X PUT -d '{"policy":"path \"cdp/data/*\" { capabilities = [\"read\"] }"}' "$ADDR/v1/sys/policies/acl/cdp-read" >/dev/null

issue() { # policy file
  api -X POST -d "{\"policies\":[\"$1\"],\"no_parent\":true,\"period\":\"768h\",\"renewable\":true}" "$ADDR/v1/auth/token/create" \
    | sed -n 's/.*"client_token":"\([^"]*\)".*/\1/p' > "$DIR/$2"
  chmod 640 "$DIR/$2"
}
issue cdp-api cdp_secrets_write_token
issue cdp-read cdp_secrets_read_token
echo "done: $DIR/cdp_secrets_write_token (API) and $DIR/cdp_secrets_read_token (pipelines)"
