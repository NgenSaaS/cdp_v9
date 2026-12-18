#!/usr/bin/env bash
# Runs the three full-size benchmark scenarios one after another on this machine, inside tmux so the
# SSH connection can drop. Each run's results land in bench-out/; at the end everything is zipped to
# ~/bench-results.zip for you to copy back (scp) and send on.
#   deploy/bench/run_all.sh            start (or attach to) the tmux session "bench"
#   BENCH_ONLY=e23-7 deploy/bench/run_all.sh    just one scenario
# Order: E23-7 (about 2 h), E19-8 (4.5 h), E21-10 (2 to 4 h). A failed scenario does not stop the next.
set -uo pipefail
cd "$(dirname "$0")/../.." || exit 1
if [ -z "${TMUX:-}" ] && [ "${BENCH_NO_TMUX:-0}" != 1 ]; then
  tmux has-session -t bench 2>/dev/null && exec tmux attach -t bench
  exec tmux new-session -s bench "BENCH_NO_TMUX=1 BENCH_ONLY='${BENCH_ONLY:-}' bash $0; echo; echo 'finished; press Enter'; read"
fi
[ -f "$HOME/.cargo/env" ] && . "$HOME/.cargo/env"
cores=$(nproc)
[ "$cores" -ge 8 ] || { echo "this machine has $cores cores; the full runs need at least 8" ; exit 3; }
declare -A rc
for s in e23-7 e19-8 e21-10; do
  [ -n "${BENCH_ONLY:-}" ] && [ "$BENCH_ONLY" != "$s" ] && continue
  echo "=== $s ($(date -u +%H:%M) UTC)"
  # BENCH_PROFILES stays at the planned 10M; BENCH_HOURS at 4. Nothing here is reduced.
  "deploy/bench/run_${s//-/_}.sh"; rc[$s]=$?
  echo "=== $s finished with exit code ${rc[$s]}"
done
rm -f "$HOME/bench-results.zip"
zip -qr "$HOME/bench-results.zip" bench-out
echo "results: $HOME/bench-results.zip"
for s in "${!rc[@]}"; do echo "$s exit ${rc[$s]}"; done
