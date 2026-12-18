#!/usr/bin/env bash
# Runs a benchmark scenario in a GitHub Codespace from your own computer, start to finish:
# create the Codespace, install what it needs, run the scenario, wait, copy the results back,
# delete the Codespace. Run it where the GitHub CLI (`gh`) is logged in as you.
#
#   deploy/bench/codespace.sh e23-7            one scenario  (e23-7 | e19-8 | e21-10)
#   deploy/bench/codespace.sh all              the three, one after another (a Codespace each)
#
# One-time set-up:   gh auth login   then   gh auth refresh -h github.com -s codespace
# Options (environment):
#   BENCH_FORK     your repository to run in, default <you>/cdp_v9 (run from an up-to-date clone of main:
#                  it is pushed there first). Codespaces on an organisation's
#                  repository are billed to the organisation, which has no free quota, so the run
#                  is done in your own fork (created if missing) and billed to your free quota.
#   BENCH_SIZE     small (default: 4-core, reduced sizes) or full (8/16-core, planned sizes)
#   BENCH_MACHINE  force a machine type; BENCH_PROFILES / BENCH_HOURS override the sizes
#   KEEP=1         leave the Codespace running/undeleted afterwards (it keeps using quota)
#   RESULTS        where results go locally (default ./bench-results)
set -euo pipefail

UPSTREAM=NgenSaaS/cdp_v9
RESULTS="${RESULTS:-./bench-results}"
command -v gh >/dev/null || { echo "install the GitHub CLI first: https://cli.github.com" >&2; exit 2; }
gh auth status >/dev/null 2>&1 || { echo "run: gh auth login" >&2; exit 2; }
ME=$(gh api user --jq .login)
FORK="${BENCH_FORK:-$ME/cdp_v9}"

# BENCH_SIZE=small (default) uses the machines a free personal account is offered (4-core, 16 GB,
# 32 GB disk) with reduced sizes, which the report labels as such. BENCH_SIZE=full wants the 8-core
# and 16-core machines (unlocked by a payment method and a spending limit) and the planned sizes.
SIZE="${BENCH_SIZE:-small}"
spec() {
  ENVV=""
  if [ "$SIZE" = small ]; then
    MACHINE="${BENCH_MACHINE:-standardLinux32gb}"; CORES=4
    case "$1" in
      e23-7)  HOURS=2; LIMIT=4; ENVV="BENCH_PROFILES=${BENCH_PROFILES:-2000000} BENCH_MIN_CORES=4 BENCH_DISK_GB=3 BENCH_SPARE_GB=2 BENCH_SLIM=1" ;;
      e19-8)  HOURS=2; LIMIT=4; ENVV="BENCH_HOURS=${BENCH_HOURS:-2} BENCH_SLEEP_MS=${BENCH_SLEEP_MS:-400} BENCH_MIN_CORES=4 BENCH_DISK_GB=5 BENCH_SPARE_GB=2 BENCH_SLIM=1" ;;
      e21-10) HOURS=2; LIMIT=4; ENVV="BENCH_PROFILES=${BENCH_PROFILES:-1000000} BENCH_MIN_CORES=4 BENCH_DISK_GB=4 BENCH_SPARE_GB=2" ;;
      *) echo "unknown scenario $1 (e23-7, e19-8, e21-10 or all)" >&2; exit 2 ;;
    esac
    return
  fi
  case "$1" in
    e23-7)  MACHINE=premiumLinux; CORES=8; HOURS=2; LIMIT=4 ;;
    e19-8)  MACHINE=premiumLinux; CORES=8; HOURS=5; LIMIT=7; ENVV="BENCH_HOURS=${BENCH_HOURS:-4}" ;;
    e21-10) if [ "${BENCH_PROFILES:-10000000}" -gt 5000000 ]; then MACHINE=largePremiumLinux; CORES=16; else MACHINE=premiumLinux; CORES=8; fi
            HOURS=4; LIMIT=6; ENVV="BENCH_PROFILES=${BENCH_PROFILES:-10000000}" ;;
    *) echo "unknown scenario $1 (e23-7, e19-8, e21-10 or all)" >&2; exit 2 ;;
  esac
  MACHINE="${BENCH_MACHINE:-$MACHINE}"
}

ensure_fork() {
  if gh repo view "$FORK" >/dev/null 2>&1; then return; fi
  echo "creating your fork $FORK"
  if gh repo fork "$UPSTREAM" --clone=false; then
    for _ in $(seq 1 30); do gh repo view "$FORK" >/dev/null 2>&1 && return; sleep 5; done
  fi
  # A private organisation repository usually cannot be forked into a personal account. Make a
  # private copy of this clone in your account instead (Codespaces there bill your free quota).
  echo "the fork was refused or did not appear; making a private copy of this clone as $FORK instead"
  gh repo create "$FORK" --private || { echo "could not create $FORK" >&2; exit 1; }
  git -C "$(git rev-parse --show-toplevel)" push "https://github.com/$FORK" HEAD:refs/heads/main \
    || { echo "could not push this clone to $FORK" >&2; exit 1; }
}

run_one() {
  local s=$1 cs name started rc out
  spec "$s"
  echo "== $s: $MACHINE ($CORES cores), about $HOURS h = about $((CORES * HOURS)) core-hours of your quota (120 a month on the free plan)"
  ensure_fork
  # The Codespace runs what is in your copy, so put this clone's current main there first.
  echo "updating $FORK from this clone"
  git -C "$(git rev-parse --show-toplevel)" push --force "https://github.com/$FORK" HEAD:refs/heads/main \
    || { echo "could not push to $FORK" >&2; exit 1; }
  if ! name=$(gh codespace create -R "$FORK" -b main -m "$MACHINE" --idle-timeout 240m --display-name "bench-$s" \
         --default-permissions 2>&1); then
    echo "gh could not create the Codespace:" >&2; echo "$name" >&2
    echo "usual causes: the codespace scope (gh auth refresh -h github.com -s codespace), a machine type your account cannot use, or a spending limit" >&2
    exit 1
  fi
  cs=$(gh codespace list -R "$FORK" --json name,displayName --jq ".[]|select(.displayName==\"bench-$s\")|.name" | head -1)
  [ -n "$cs" ] || { echo "created, but could not find it in: gh codespace list -R $FORK ($name)" >&2; exit 1; }
  echo "codespace: $cs"
  cleanup() {
    if [ "${KEEP:-0}" = 1 ]; then echo "KEEP=1: leaving $cs (stop it yourself: gh codespace stop -c $cs)"; return; fi
    echo "deleting the Codespace $cs"; gh codespace delete -c "$cs" -f >/dev/null 2>&1 || echo "delete it by hand: gh codespace delete -c $cs" >&2
  }
  trap cleanup EXIT
  ssh_() { gh codespace ssh -c "$cs" -- "$@"; }

  echo "checking the machine and bringing the code up to date"
  ssh_ 'set -e; echo "cores: $(nproc)"; df -h / /workspaces /var/lib/docker 2>/dev/null; free -g | head -2; docker --version'
  ssh_ "set -e; cd /workspaces/cdp_v9; git checkout -q main; \
        export DEBIAN_FRONTEND=noninteractive; \
        (command -v psql >/dev/null && command -v cc >/dev/null && command -v pkg-config >/dev/null || \
          (sudo apt-get update -qq && sudo apt-get install -y -qq postgresql-client build-essential pkg-config libssl-dev cmake >/dev/null)); \
        (command -v cargo >/dev/null || [ -x \$HOME/.cargo/bin/cargo ] || \
          (curl -fsSL https://sh.rustup.rs | sh -s -- -y --profile minimal >/dev/null)); \
        . \$HOME/.cargo/env 2>/dev/null; cargo --version; cc --version | head -1"

  echo "starting $s (it keeps running if this connection drops)"
  ssh_ "cd /workspaces/cdp_v9 && rm -f bench.exit bench.out && \
        $ENVV \
        setsid nohup bash -c '. \$HOME/.cargo/env 2>/dev/null; deploy/bench/run_${s//-/_}.sh; echo \$? > bench.exit' > bench.out 2>&1 &"

  started=$(date +%s)
  while :; do
    sleep 240      # each poll is an ssh connection, which also keeps the Codespace from idling
    if rc=$(ssh_ 'cat /workspaces/cdp_v9/bench.exit 2>/dev/null'); [ -n "$rc" ]; then break; fi
    echo "[$(date +%H:%M)] running; last line: $(ssh_ 'tail -n1 /workspaces/cdp_v9/bench.out 2>/dev/null' | cut -c1-110)"
    if [ $(( $(date +%s) - started )) -gt $((LIMIT * 3600)) ]; then
      echo "ran longer than $LIMIT h: giving up so the quota is not burnt; copying what exists"; rc=timeout; break
    fi
  done

  out="$RESULTS/$(date +%Y%m%d-%H%M)-$s"; mkdir -p "$out"
  gh codespace cp -r -c "$cs" 'remote:/workspaces/cdp_v9/bench-out' "$out/" >/dev/null 2>&1 || echo "could not copy bench-out (the run may have stopped before writing any)" >&2
  gh codespace cp -c "$cs" 'remote:/workspaces/cdp_v9/bench.out' "$out/bench.out" >/dev/null 2>&1 || true
  echo "== $s finished with exit code $rc; results in $out"
  if [ "$rc" != 0 ]; then
    echo "--- last lines of the run (full log in $out):"
    ssh_ 'tail -n 15 /workspaces/cdp_v9/bench.out 2>/dev/null; tail -n 5 /workspaces/cdp_v9/bench-out/*/log.txt 2>/dev/null' || true
  fi
  trap - EXIT; cleanup
  [ "$rc" = 0 ]
}

case "${1:-}" in
  all) for s in e23-7 e19-8 e21-10; do run_one "$s" || echo "$s did not pass; carrying on with the next" >&2; done ;;
  e23-7|e19-8|e21-10) run_one "$1" ;;
  *) sed -n '2,18p' "$0"; exit 2 ;;
esac
