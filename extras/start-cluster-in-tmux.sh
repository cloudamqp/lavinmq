#!/bin/bash
set -e

if [[ "$1" == "-h" || "$1" == "--help" ]]; then
  echo "Usage: $0 [NODES]"
  echo "Start a LavinMQ cluster in tmux panes"
  echo ""
  echo "  NODES  Number of nodes to start (default: 3)"
  echo "  Control sockets: /tmp/lavinmqctl1.sock, /tmp/lavinmqctl2.sock, ..."
  exit 0
fi

NODES=${1:-3}
# Only provision a fresh demo. A missing data directory on a restart
# must never cause us to create a second cluster.
fresh=true
for ((i=1; i<=NODES; i++)); do
  if [[ -e /tmp/amqp$i || -S /tmp/lavinmqctl$i.sock ]]; then
    fresh=false
  fi
done

node_cmd() {
  local n=$1
  echo "bin/lavinmq --data-dir=/tmp/amqp$n --control-unix-path=/tmp/lavinmqctl$n.sock --bind=127.$n --metrics-http-bind=127.$n --clustering --clustering-bind=127.$n --clustering-password=s3cr3t --clustering-backend=builtin"
}

# Create new window with first node
tmux new-window -n lavinmq-cluster "$(node_cmd 1); read"

# Add remaining nodes as panes
for ((i=2; i<=NODES; i++)); do
  tmux split-window -v "$(node_cmd $i); read"
done

tmux select-layout even-vertical

if [[ $fresh == true ]]; then
  ctl() {
    local node=$1
    shift
    bin/lavinmqctl --control-unix-path="/tmp/lavinmqctl$node.sock" "$@"
  }

  for ((i=1; i<=NODES; i++)); do
    for ((attempt=0; attempt<100; attempt++)); do
      if ctl "$i" cluster_status >/dev/null 2>&1; then break; fi
      sleep 0.1
    done
    ctl "$i" cluster_status >/dev/null
  done
  ctl 1 bootstrap_cluster
  for ((i=2; i<=NODES; i++)); do
    ctl "$i" join_cluster 127.0.0.1
  done
fi
