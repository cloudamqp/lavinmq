#!/bin/bash
# Kill every lavinmq/etcd/nginx process started by the harness
pkill -f "bin/lavinmq -c" ; pkill -f "lavinmq --data-dir"; pkill -x etcd; pkill -f "nginx: master"
for i in $(seq 1 50); do pgrep -f "bin/lavinmq -c|lavinmq --data-dir" >/dev/null || pgrep -x etcd >/dev/null || break; sleep 0.2; done
pkill -9 -f "bin/lavinmq -c"; pkill -9 -x etcd; true
