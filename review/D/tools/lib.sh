# source me
export D=${D:-/tmp/claude-0/s/123672860393/scratchpad/d}
T=/home/user/lavinmq/review/D/tools
N() { $T/node.sh "$@"; }
PW="password = s3cr3t"
U="amqp://guest:guest@127.0.0.1,amqp://guest:guest@127.0.0.2,amqp://guest:guest@127.0.0.3"
pub_start() { # name
  rm -f $D/$1.conf*; nohup $T/loadgen-bin pub "${URIS:-$U}" ${Q:-q1} $D/$1.conf 20 5 > $D/$1.pub.out 2> $D/$1.pub.err < /dev/null & echo $! > $D/$1.pubpid; }
pub_stop() { kill -TERM $(cat $D/$1.pubpid); while kill -0 $(cat $D/$1.pubpid) 2>/dev/null; do sleep 0.2; done; cat $D/$1.pub.out; }
drain() { $T/loadgen-bin sub "${URIS:-$U}" ${Q:-q1} $D/$1.got; $T/diff.sh $D/$1.conf $D/$1.got; }
st() { curl -s -u guest:guest http://127.0.0.$1:15672/api/cluster; echo; }
ts() { date -u +%T.%3N; }
