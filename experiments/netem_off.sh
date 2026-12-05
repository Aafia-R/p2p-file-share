#!/bin/sh
# experiments/netem_off.sh - remove the delay / loss added by netem_on.sh.
#
#   sh experiments/netem_off.sh [device]      (default device: lo)

DEV="${1:-lo}"
tc qdisc del dev "$DEV" root 2>/dev/null || true
tc qdisc show dev "$DEV"
