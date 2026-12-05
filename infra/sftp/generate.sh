#!/usr/bin/env bash
# Generates throwaway SSH keys for the SFTP integration service
# (docker compose --profile it): the server's host key, which the tests pin,
# and a client key the server accepts. Test-only material; never reuse it.
set -euo pipefail
out="$(dirname "$0")/out"
mkdir -p "$out"
cd "$out"
rm -f ssh_host_ed25519_key* client_key*
ssh-keygen -q -t ed25519 -N "" -C cdp-it-host -f ssh_host_ed25519_key
ssh-keygen -q -t ed25519 -N "" -C cdp-it-client -f client_key
# The container's sshd reads these as root; the runner owns them.
chmod 644 ssh_host_ed25519_key client_key client_key.pub ssh_host_ed25519_key.pub
echo "wrote $out/{ssh_host_ed25519_key,client_key}{,.pub}"
