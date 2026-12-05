#!/usr/bin/env bash
# Installs an offline bundle made by airgap-bundle.sh: checks every file,
# loads the images into Docker and, with --registry, pushes them to a
# private registry and prints the settings that use it.
#
#   ./install.sh [--registry registry.internal[/path]]
set -euo pipefail

cd "$(dirname "$0")"
registry=""
if [ "${1:-}" = "--registry" ]; then
  registry=${2:?--registry needs a registry host}
fi

echo "checking files..."
sha256sum --quiet --check SHA256SUMS

echo "loading images..."
gunzip -c images/images.tar.gz | docker load

# The image's path without its registry host (ghcr.io/x/y:1 -> x/y:1,
# prom/prometheus:v3 stays prom/prometheus:v3).
path_of() {
  local image=$1 first=${1%%/*}
  if [[ "$image" == */* && ( "$first" == *.* || "$first" == *:* ) ]]; then
    echo "${image#*/}"
  else
    echo "$image"
  fi
}

if [ -n "$registry" ]; then
  while IFS=$'\t' read -r image _; do
    target="${registry%/}/$(path_of "$image")"
    docker tag "$image" "$target"
    docker push "$target"
    echo "pushed $target"
  done < images/images.txt
  cdp_image="${registry%/}/$(path_of "$(head -n1 images/images.txt | cut -f1)")"
  echo
  echo "Compose (.env):  CDP_IMAGE=${cdp_image}"
  echo "Helm:            --set image.repository=${cdp_image%:*} --set image.tag=${cdp_image##*:}"
  echo "                 (and POSTGRES_IMAGE, PROMETHEUS_IMAGE, GRAFANA_IMAGE for Compose)"
fi
echo "done; next: docs/operations/DEPLOYMENT.md"
