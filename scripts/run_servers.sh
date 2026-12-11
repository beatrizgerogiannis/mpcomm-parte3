#!/bin/sh
# Start the group manager and the comparison server with --network host.
# Required: SERVER_ADDR, GROUPMNGR_ADDR (addresses other machines use to reach this host).
# Optional: N_PEERS (default 6), AUTO_ROUNDS, WORKLOAD (default random), WORKLOAD_SEED (default 42),
# ORDERING (default fifo).
# The servers do not read WORKLOAD, WORKLOAD_SEED or ORDERING (the peers do); they are passed so
# that the configuration of the experiment is recorded in the containers (docker inspect).
# Use the same values in scripts/run_peer.sh on every peer machine.
# No address is built into this script.
set -e

ROOT=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
cd "$ROOT"

need() {
  name=$1
  eval "value=\${$name-}"
  if [ -z "$value" ]; then
    echo "ERROR: environment variable $name is required." >&2
    echo "Set it to an address the other machines can reach. The programs have no built-in address." >&2
    exit 1
  fi
}

need SERVER_ADDR
need GROUPMNGR_ADDR

IMAGE=mpcomm-parte3
export N_PEERS="${N_PEERS:-6}"
export WORKLOAD="${WORKLOAD:-random}"
export WORKLOAD_SEED="${WORKLOAD_SEED:-42}"
export ORDERING="${ORDERING:-fifo}"

echo "Building $IMAGE"
docker build -t "$IMAGE" "$ROOT"

docker rm -f mpcomm-groupmngr mpcomm-comparison >/dev/null 2>&1 || true

echo "Starting group manager (mpcomm-groupmngr) and comparison server (mpcomm-comparison)"
docker run -d --name mpcomm-groupmngr --network host \
  -e N_PEERS \
  -e SERVER_ADDR \
  -e GROUPMNGR_ADDR \
  -e AUTO_ROUNDS \
  -e WORKLOAD \
  -e WORKLOAD_SEED \
  -e ORDERING \
  "$IMAGE" python GroupMngr.py

docker run -d --name mpcomm-comparison --network host \
  -e N_PEERS \
  -e SERVER_ADDR \
  -e GROUPMNGR_ADDR \
  -e AUTO_ROUNDS \
  -e WORKLOAD \
  -e WORKLOAD_SEED \
  -e ORDERING \
  "$IMAGE" python comparisonServer.py

echo "Servers are up. Logs: docker logs -f mpcomm-groupmngr"
echo "                     docker logs -f mpcomm-comparison"
echo "Stop: docker rm -f mpcomm-groupmngr mpcomm-comparison"
