#!/usr/bin/env bash
# Builds an offline installation bundle for sites without internet access
# (E10-4): container images, the Compose files, the Helm chart, monitoring,
# runbooks and an installer, with SHA-256 checksums.
#
#   scripts/airgap-bundle.sh 0.1.0 [OUT_DIR]
#
# CDP_IMAGE overrides the platform image (for example a local build).
set -euo pipefail

version=${1:?usage: airgap-bundle.sh VERSION [OUT_DIR]}
out=${2:-dist}
root=$(cd "$(dirname "$0")/.." && pwd)
name="cdp-airgap-${version}"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
bundle="$work/$name"
mkdir -p "$bundle/images" "$out"

# Keep in step with the defaults in deploy/compose/docker-compose.yml (tested).
images=(
  "${CDP_IMAGE:-ghcr.io/ngensaas/cdp:${version}}"
  "postgres:17-bookworm"
  "prom/prometheus:v3.5.0"
  "grafana/grafana:12.1.0"
)

for image in "${images[@]}"; do
  if ! docker image inspect "$image" >/dev/null 2>&1; then
    docker pull "$image"
  fi
  printf '%s\t%s\n' "$image" "$(docker image inspect --format '{{.Id}}' "$image")" >> "$bundle/images/images.txt"
done
docker save "${images[@]}" | gzip > "$bundle/images/images.tar.gz"

mkdir -p "$bundle/deploy" "$bundle/docs"
cp -R "$root/deploy/compose" "$root/deploy/monitoring" "$root/deploy/helm" "$bundle/deploy/"
rm -rf "$bundle/deploy/helm/ci"
cp -R "$root/docs/runbooks" "$root/docs/operations" "$bundle/docs/"
cp "$root/scripts/airgap-install.sh" "$bundle/install.sh"
cat > "$bundle/README.txt" <<TEXT
Configurable Data Platform ${version}: offline installation bundle.

  ./install.sh                                 # check, then load the images into Docker
  ./install.sh --registry registry.internal    # also push them to a private registry

Then follow docs/operations/DEPLOYMENT.md (Compose: deploy/compose, Kubernetes: deploy/helm/cdp).
TEXT

(cd "$bundle" && find . -type f -print0 | sort -z | xargs -0 sha256sum > "$work/SHA256SUMS" && mv "$work/SHA256SUMS" SHA256SUMS)
tar -C "$work" -czf "$out/${name}.tar.gz" "$name"
(cd "$out" && sha256sum "${name}.tar.gz" > "${name}.tar.gz.sha256")
echo "wrote $out/${name}.tar.gz"
