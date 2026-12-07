#!/bin/bash
# D4 repro: a node configured with seeds = itself (as after D1 path 1, or the
# documented "single node cluster lists only its own address") that loses its
# data dir while the rest of the cluster is down forms a NEW one-node cluster,
# serves and confirms publishes, and is later absorbed by the old cluster;
# everything it confirmed is gone from the cluster.
# Prereq: a 3-node raft cluster n1..n3 (127.0.0.1..3) built with tools/node.sh,
# n1 configured with seeds = 127.0.0.1.
set -e
. "$(dirname "$0")/tools/lib.sh"
export Q=qsplit
S="seeds = 127.0.0.1,127.0.0.2,127.0.0.3"
N stop 2; N stop 3              # rest of the cluster down (maintenance, outage)
N kill 1; rm -rf $D/n1/data     # n1 VM rebuilt: data dir and .raft_state gone
N start 1 "seeds = 127.0.0.1" "$PW"
URIS=amqp://guest:guest@127.0.0.1 pub_start d4c   # clients reach n1
sleep 8                          # n1 elects itself after ~2 s and confirms
N start 2 "$S" "$PW"; N start 3 "$S" "$PW"
sleep 8
pub_stop d4c                     # observed: confirmed=25420
URIS=amqp://guest:guest@127.0.0.3 drain d4c   # from the cluster leader
# observed: missing=25420 (all), n1 logs "Node <newid> was removed from the
# cluster" and "this node is not a member of the cluster"
