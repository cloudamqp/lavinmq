#!/bin/bash
# 3-member local etcd on 127.0.0.{1,2,3}:2379/2380. Usage: etcd.sh start|stop
ROOT=${ROOT:-/tmp/lmqf}; N=${ETCD_N:-3}
cluster=$(for i in $(seq 1 $N); do echo -n "e$i=http://127.0.0.$i:2380,"; done | sed 's/,$//')
case $1 in
start) for i in $(seq 1 $N); do mkdir -p $ROOT/etcd$i
  setsid etcd --name e$i --data-dir $ROOT/etcd$i/data --listen-client-urls http://127.0.0.$i:2379 \
    --advertise-client-urls http://127.0.0.$i:2379 --listen-peer-urls http://127.0.0.$i:2380 \
    --initial-advertise-peer-urls http://127.0.0.$i:2380 --initial-cluster $cluster \
    --initial-cluster-state new > $ROOT/etcd$i/log 2>&1 < /dev/null & echo $! > $ROOT/etcd$i/pid; done ;;
stop) for i in $(seq 1 $N); do kill $(cat $ROOT/etcd$i/pid) 2>/dev/null; done ;;
esac
