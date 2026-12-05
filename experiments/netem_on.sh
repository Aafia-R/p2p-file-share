#!/bin/sh
# experiments/netem_on.sh - add network delay and/or packet loss (Linux only).
#
#   sh experiments/netem_on.sh <delay_ms> <loss_percent> [device]
#   sh experiments/netem_on.sh 100 0          # 100 ms delay on lo
#   sh experiments/netem_on.sh 0 5 eth0       # 5% packet loss on eth0
#
# Needs root and the "tc" command (package iproute2, installed in the Docker
# image). Inside Docker the container needs --cap-add NET_ADMIN.
#
# netem acts on packets LEAVING the device. On the loopback device "lo" every
# packet leaves through it in both directions, so a delay of D ms adds about
# 2*D ms to the round-trip time, and a loss of P% is applied in both
# directions. Undo with netem_off.sh.

set -e
DELAY="${1:-0}"
LOSS="${2:-0}"
DEV="${3:-lo}"

tc qdisc del dev "$DEV" root 2>/dev/null || true
tc qdisc add dev "$DEV" root netem delay "${DELAY}ms" loss "${LOSS}%"
tc qdisc show dev "$DEV"
