#!/bin/bash
set -e

if [[ "$1" == "-h" || "$1" == "--help" ]]; then
  echo "Usage: $0 [NODES]"
  echo "Start a LavinMQ cluster of NODES nodes (default: 3), in tmux panes or Ghostty tabs (Ghostty 1.4.0+ on Linux)"
  echo "Control sockets: /tmp/lavinmqctl1.sock, /tmp/lavinmqctl2.sock, ..."
  exit 0
fi

# ghostty +new-tab is only in the Linux/FreeBSD app, from Ghostty 1.4.0
if [[ -z $TMUX && ($TERM_PROGRAM != ghostty || $OSTYPE == darwin*) ]]; then
  echo "Run this inside tmux, or Ghostty 1.4.0+ on Linux" >&2
  exit 1
fi

NODES=${1:-3}
# Only form a cluster from fresh data dirs, a restart must never create a second one
fresh=true
for ((i=1; i<=NODES; i++)); do
  [[ -e /tmp/amqp$i ]] && fresh=false
  cmd="bin/lavinmq --data-dir=/tmp/amqp$i --control-unix-path=/tmp/lavinmqctl$i.sock --bind=127.$i --metrics-http-bind=127.$i --clustering --clustering-bind=127.$i --clustering-password=s3cr3t --clustering-backend=builtin; read"
  if [[ -z $TMUX ]]; then
    ghostty +new-tab --title="lavinmq $i" -e bash -c "$cmd"
  elif ((i == 1)); then
    tmux new-window -n lavinmq-cluster "$cmd"
  else
    tmux split-window -v "$cmd"
    tmux select-layout even-vertical
  fi
done
[[ $fresh == true ]] || exit 0

ctl() { bin/lavinmqctl --control-unix-path="/tmp/lavinmqctl$1.sock" "${@:2}"; }
for ((i=1; i<=NODES; i++)); do
  until ctl $i cluster_status &>/dev/null; do sleep 0.1; done
  if ((i == 1)); then ctl 1 bootstrap_cluster; else ctl $i join_cluster 127.0.0.1; fi
done
