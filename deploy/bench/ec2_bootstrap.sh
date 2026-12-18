#!/usr/bin/env bash
# One-time set-up of a fresh Ubuntu 24.04 machine (for example an AWS m6a.8xlarge with a 300 GB
# disk) for the full-size benchmark runs. Run it as the normal login user (it uses sudo):
#   curl -fsSL https://raw.githubusercontent.com/NgenSaaS/cdp_v9/main/deploy/bench/ec2_bootstrap.sh | bash
# if the repository is public, otherwise copy this file over and run it. It installs the tools, checks
# the machine, and clones the repository to ~/cdp_v9.
set -euo pipefail
REPO="${BENCH_REPO:-https://github.com/NgenSaaS/cdp_v9}"
export DEBIAN_FRONTEND=noninteractive
sudo apt-get update -qq
sudo apt-get install -y -qq git tmux build-essential pkg-config libssl-dev cmake curl zip \
  postgresql-client python3 docker.io docker-compose-v2 >/dev/null
sudo usermod -aG docker "$USER"
command -v cargo >/dev/null || [ -x "$HOME/.cargo/bin/cargo" ] || curl -fsSL https://sh.rustup.rs | sh -s -- -y --profile minimal >/dev/null
[ -d "$HOME/cdp_v9" ] || git clone "$REPO" "$HOME/cdp_v9"
echo "cores: $(nproc)   memory: $(free -g | awk '/Mem:/{print $2}') GB"
df -h / | tail -1
echo "free on / : $(df -BG --output=avail / | tail -1 | tr -dc 0-9) GB (the full runs need about 100 GB; 300 GB is comfortable)"
echo "Log out and in once (for the docker group), then:  cd ~/cdp_v9 && deploy/bench/run_all.sh"
