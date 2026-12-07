#!/bin/bash
# A4 helpers against node1 (127.0.0.1) of $W.
#   a4_state.sh seed   : definitions, MQTT retained msg + persistent session
#   a4_state.sh snap <label> : save definitions, queue counts, data-dir file list
set -e
W=${W:?}
API="curl -sf -u guest:guest -H content-type:application/json"
H=http://127.0.0.1:15672
case $1 in
seed)
  $API -XPUT $H/api/vhosts/v2
  $API -XPUT $H/api/users/test -d '{"password":"test","tags":"administrator"}'
  $API -XPUT $H/api/permissions/%2f/test -d '{"configure":".*","read":".*","write":".*"}'
  $API -XPUT $H/api/permissions/v2/test -d '{"configure":".*","read":".*","write":".*"}'
  $API -XPUT $H/api/policies/%2f/ttl -d '{"pattern":"^ttl","definition":{"message-ttl":3600000},"apply-to":"queues"}'
  $API -XPUT $H/api/exchanges/%2f/x1 -d '{"type":"topic","durable":true}'
  $API -XPUT $H/api/queues/%2f/ttlq -d '{"durable":true}'
  $API -XPOST $H/api/bindings/%2f/e/x1/q/ttlq -d '{"routing_key":"a.#"}'
  $API -XPUT $H/api/queues/v2/v2q -d '{"durable":true,"arguments":{"x-max-priority":5}}'
  python3 - <<'EOF'
import socket, struct, sys, os
sys.path.insert(0, os.environ["RC"])
import rawclient as rc
s = rc.tcp("127.0.0.1", 1883)
# persistent session (clean session = 0): flags user+pass, no clean
vh = b"\x00\x04MQTT\x04" + bytes([0xC0]) + struct.pack(">H", 0)
pl = b"".join(struct.pack(">H", len(x)) + x for x in (b"sess1", b"test", b"test"))
s.sendall(b"\x10" + rc._varlen(len(vh + pl)) + vh + pl); assert s.recv(4)[3] == 0
sub = struct.pack(">H", 1) + struct.pack(">H", 7) + b"t/sess1" + b"\x01"
s.sendall(b"\x82" + rc._varlen(len(sub)) + sub); s.recv(5)
pub = struct.pack(">H", 8) + b"t/retain" + b"retained-v1"
s.sendall(b"\x31" + rc._varlen(len(pub)) + pub)  # QoS0, retain
s.sendall(b"\xe0\x00"); s.close()
print("mqtt seeded")
EOF
  ;;
snap)
  d=$W/snap-$2; mkdir -p $d
  $API "$H/api/definitions" | python3 -c 'import json,sys; d=json.load(sys.stdin); d.pop("lavinmq_version",None); d.pop("rabbit_version",None); [d.pop(k) for k in list(d) if not d[k]]; [d[k].sort(key=lambda x: json.dumps(x,sort_keys=True)) for k in d if isinstance(d[k],list)]; [u.pop("password_hash",None) for u in d.get("users",[])]; print(json.dumps(d,indent=1,sort_keys=True))' > $d/defs.json
  $API "$H/api/queues?columns=vhost,name,messages,durable,type" | python3 -c 'import json,sys; [print(q["vhost"],q["name"],q.get("type"),q["messages"]) for q in sorted(json.load(sys.stdin),key=lambda q:(q["vhost"],q["name"]))]' > $d/queues.txt
  (cd $W/node1/data && find . -type f | sort) > $d/files.txt
  echo "snap $2: $(wc -l < $d/queues.txt) queues, $(awk '{s+=$4} END {print s}' $d/queues.txt) msgs, $(wc -l < $d/files.txt) files"
  ;;
esac
