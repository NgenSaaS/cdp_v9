#!/usr/bin/env bash
# Runs ON the VPS (the deploy-vps workflow copies it over and calls it).
# Idempotent: the first run installs Docker if missing and makes the secrets;
# later runs only pull the requested version and restart. Existing secrets in
# .env are never overwritten.
#
#   CDP_DOMAIN=cdp.example.com CDP_VERSION=0.1.0 ./vps-install.sh /opt/cdp
#   GHCR_USER / GHCR_TOKEN (optional): log in to ghcr.io for a private image.
set -euo pipefail

dir="${1:?usage: vps-install.sh <install dir>}"
: "${CDP_DOMAIN:?set CDP_DOMAIN}"
: "${CDP_VERSION:?set CDP_VERSION}"

sudo=""
[ "$(id -u)" -eq 0 ] || sudo="sudo"

if ! command -v docker >/dev/null 2>&1; then
  echo "installing Docker"
  curl -fsSL https://get.docker.com | $sudo sh
fi
docker compose version >/dev/null 2>&1 || { echo "docker compose plugin missing" >&2; exit 1; }
dc="docker"
[ -w /var/run/docker.sock ] || dc="$sudo docker"

$sudo mkdir -p "$dir"
$sudo chown "$(id -un)" "$dir"
cd "$dir"

new=0
if [ ! -f .env ]; then
  new=1
  umask 077
  {
    echo "POSTGRES_PASSWORD=$(openssl rand -hex 24)"
    echo "CDP_API_TOKEN=$(openssl rand -hex 32)"
    echo "CDP_METRICS_TOKEN=$(openssl rand -hex 32)"
    echo "GRAFANA_ADMIN_PASSWORD=$(openssl rand -hex 16)"
    echo "CDP_BIND=127.0.0.1"
  } > .env
fi
# Settings that follow the deploy request rather than the secrets.
set_env() {
  if grep -q "^$1=" .env; then sed -i "s|^$1=.*|$1=$2|" .env; else echo "$1=$2" >> .env; fi
}
set_env CDP_DOMAIN "$CDP_DOMAIN"
if [ -n "${CDP_API_DOCS:-}" ]; then set_env CDP_API_DOCS "$CDP_API_DOCS"; fi
set_env CDP_IMAGE "${CDP_IMAGE:-ghcr.io/ngensaas/cdp:${CDP_VERSION}}"
chmod 600 .env

if [ -n "${GHCR_TOKEN:-}" ]; then
  printf '%s' "$GHCR_TOKEN" | $dc login ghcr.io -u "${GHCR_USER:-token}" --password-stdin >/dev/null
fi

files=(-f docker-compose.yml -f compose.vps.yml)
$dc compose "${files[@]}" pull
$dc compose "${files[@]}" up -d --wait --wait-timeout 300
$dc compose "${files[@]}" ps

if [ "$new" -eq 1 ]; then
  echo "FIRST INSTALL: the admin API token is in $dir/.env (CDP_API_TOKEN). It is not printed here."
fi
echo "deployed ${CDP_VERSION} for https://${CDP_DOMAIN}"
