#!/bin/sh
# Start one peer on this machine with --network host.
# UDP 6789 is the host's port, so run a single peer per machine.
# Required: SERVER_ADDR, GROUPMNGR_ADDR.
# Identity: PEER_ADVERTISE_IP if set, otherwise PEER_IP_MODE (default public).
# Optional: N_PEERS (default 6), WORKLOAD (default random), WORKLOAD_SEED (default 42; the same on
# every peer), ORDERING (default fifo; total selects Lamport order), NETEM, NETEM_IFACE (default eth0).
# No address is built into this script.
set -e

ROOT=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
cd "$ROOT"

need() {
  name=$1
  eval "value=\${$name-}"
  if [ -z "$value" ]; then
    echo "ERROR: environment variable $name is required." >&2
    echo "Set it to the address of the machine that runs the servers. The programs have no built-in address." >&2
    exit 1
  fi
}

need SERVER_ADDR
need GROUPMNGR_ADDR

IMAGE=mpcomm-parte3
echo "Building $IMAGE"
docker build -t "$IMAGE" "$ROOT"

export N_PEERS="${N_PEERS:-6}"
export WORKLOAD="${WORKLOAD:-random}"
export WORKLOAD_SEED="${WORKLOAD_SEED:-42}"
export ORDERING="${ORDERING:-fifo}"
export PEER_IP_MODE="${PEER_IP_MODE:-public}"
export PEER_UDP_PORT="${PEER_UDP_PORT:-6789}"
export NETEM_IFACE="${NETEM_IFACE:-eth0}"

if [ -n "${NETEM:-}" ]; then
  echo "WARNING: NETEM with --network host changes interface $NETEM_IFACE of the host, not a private container interface." >&2
  echo "WARNING: other traffic on $NETEM_IFACE is affected for as long as this peer container is running." >&2
fi

docker rm -f mpcomm-peer >/dev/null 2>&1 || true

echo "Starting peer (mpcomm-peer) on host port UDP $PEER_UDP_PORT"
docker run -d --name mpcomm-peer --network host --cap-add NET_ADMIN \
  -e SERVER_ADDR \
  -e GROUPMNGR_ADDR \
  -e N_PEERS \
  -e WORKLOAD \
  -e WORKLOAD_SEED \
  -e ORDERING \
  -e PEER_IP_MODE \
  -e PEER_ADVERTISE_IP \
  -e PEER_UDP_PORT \
  -e NETEM \
  -e NETEM_IFACE \
  "$IMAGE" \
  sh -c 'set -e
if [ -n "$NETEM" ]; then
  iface="${NETEM_IFACE:-eth0}"
  echo "WARNING: applying NETEM on host interface $iface (--network host)."
  tc qdisc add dev "$iface" root handle 1: prio bands 3 priomap 1 1 1 1 1 1 1 1 1 1 1 1 1 1 1 1
  tc qdisc add dev "$iface" parent 1:3 handle 30: netem $NETEM
  tc filter add dev "$iface" parent 1: protocol ip prio 1 u32 match ip protocol 17 0xff match ip dport "$PEER_UDP_PORT" 0xffff flowid 1:3
  tc qdisc show dev "$iface"
  tc filter show dev "$iface"
fi
exec python /app/peerCommunicatorUDP.py'

echo "Peer is up. Logs: docker logs -f mpcomm-peer"
echo "Stop: docker rm -f mpcomm-peer"
