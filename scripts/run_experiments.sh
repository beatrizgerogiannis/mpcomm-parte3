#!/bin/sh
# Parte 3 evidence matrix. Same WORKLOAD_SEED, both orderings, N_PEERS=3.
# Each scenario is written under /tmp and moved to docs/evidencias/parte3/ only after
# every run finishes. Writing inside the repository in the middle would make the next
# header record a dirty tree.
#
#   sem-netem   AUTO_ROUNDS=20,20,20  NETEM empty                    WORKLOAD=random
#   netem       AUTO_ROUNDS=20,20,20  delay 50ms 40ms loss 5%        WORKLOAD=random
#   tanenbaum   AUTO_ROUNDS=1,1,1,1,1 delay 50ms 40ms                WORKLOAD=tanenbaum
#
# Aborts before any scenario when git status --porcelain is not empty.
set -e

ROOT=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
cd "$ROOT"

dirty=$(git status --porcelain)
if [ -n "$dirty" ]; then
  echo "ERROR: git status --porcelain is not empty. Aborting before any scenario, so evidence headers are not recorded as dirty." >&2
  printf '%s\n' "$dirty" >&2
  exit 1
fi

N_PEERS=3
SEED="${WORKLOAD_SEED:-42}"
failed=0

run_one() {
  ordering=$1
  name=$2
  rounds=$3
  workload=$4
  netem=$5
  out="/tmp/parte3-${ordering}-${name}.txt"
  echo "Running ORDERING=$ordering $name -> $out"
  set +e
  ORDERING="$ordering" N_PEERS="$N_PEERS" AUTO_ROUNDS="$rounds" WORKLOAD="$workload" WORKLOAD_SEED="$SEED" \
    sh scripts/run_scenario.sh "$netem" > "$out"
  code=$?
  set -e
  echo "ORDERING=$ordering $name código: $code"
  if [ "$code" -ne 0 ]; then
    failed=1
  fi
}

for ordering in fifo total; do
  run_one "$ordering" sem-netem "20,20,20" random ""
  run_one "$ordering" netem "20,20,20" random "delay 50ms 40ms loss 5%"
  run_one "$ordering" tanenbaum "1,1,1,1,1" tanenbaum "delay 50ms 40ms"
done

mkdir -p docs/evidencias/parte3
for ordering in fifo total; do
  for name in sem-netem netem tanenbaum; do
    mv "/tmp/parte3-${ordering}-${name}.txt" docs/evidencias/parte3/
  done
done

if [ "$failed" -ne 0 ]; then
  echo "ERROR: one or more scenarios failed. Outputs are in docs/evidencias/parte3/." >&2
  exit 1
fi
echo "Evidence is in docs/evidencias/parte3/"
