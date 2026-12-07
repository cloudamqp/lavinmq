#!/bin/bash
# Isolate: publish 3000 confirmed on a single node (etcd backend) with bin A, graceful stop, start bin B (+cfg), count.
. $(dirname $0)/lib.sh
A=$1; B=$2; MODE=${3:-etcd}; COUNT=${COUNT:-3000}
cleanup_all; etcd_start 1; node_init 1; node_conf 1 etcd 1
node_start 1 $A; wait_amqp 1 >/dev/null
python3 $HERE/pub.py --hosts 127.0.0.1 --out $C/conf_a.txt --count $COUNT 2>/dev/null
before=$(curl -s -u guest:guest http://127.0.0.1:15672/api/queues/%2f/q | python3 -c "import sys,json;print(json.load(sys.stdin).get('messages'))")
node_stop 1; node_conf 1 $MODE 1; node_start 1 $B; wait_amqp 1 >/dev/null
echo "A=$(basename $(dirname $(dirname $A)))/$(basename $A) B=$B mode=$MODE count=$COUNT msgs_before_stop=$before loaded: $(grep 'Loaded .* messages' $C/logs/n1.log | tail -1 | sed -E 's/.*Loaded/Loaded/') verify: $(verify 127.0.0.1 | python3 -c 'import sys,json;d=json.load(sys.stdin);print("lost",d["lost"])')"
