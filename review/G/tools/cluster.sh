#!/bin/bash
# cluster.sh start N | stop N | kill N | pause N | resume N | wipe
# Raft cluster of 3 on 127.0.0.{1,2,3}, data under $BASE
BASE=${BASE:-/tmp/claude-0/s/805884865921/scratchpad/g}
BIN=${BIN:-/home/user/lavinmq/bin/lavinmq}
SEEDS=127.0.0.1:5680,127.0.0.2:5680,127.0.0.3:5680
cmd=$1; n=$2
pidf=$BASE/node$n.pid
case $cmd in
  start)
    mkdir -p $BASE/node$n
    nohup $BIN --data-dir=$BASE/node$n --control-unix-path=$BASE/ctl$n.sock --bind=127.0.0.$n \
      --metrics-http-bind=127.0.0.$n --clustering --clustering-bind=127.0.0.$n \
      --clustering-advertised-uri=tcp://127.0.0.$n:5679 \
      --clustering-password=s3cr3t-review --clustering-seeds=$SEEDS $EXTRA >> $BASE/node$n.log 2>&1 &
    echo $! > $pidf ;;
  stop) kill -TERM $(cat $pidf) ;;
  kill) kill -KILL $(cat $pidf) ;;
  pause) kill -STOP $(cat $pidf) ;;
  resume) kill -CONT $(cat $pidf) ;;
  leader) for i in 1 2 3; do curl -s -m1 --unix-socket $BASE/ctl$i.sock http://x/api/cluster 2>/dev/null | head -c 300; echo; done ;;
  wipe) for i in 1 2 3; do [ -f $BASE/node$i.pid ] && kill -KILL $(cat $BASE/node$i.pid) 2>/dev/null; done; rm -rf $BASE ;;
esac
