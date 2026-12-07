# Logs each node's view of the cluster (GET /api/cluster on 127.0.0.N, which
# followers proxy to the leader) on change, one compact line per node.
import json, sys, time, urllib.request, base64
S, nodes = sys.argv[1], sys.argv[2].split()
auth = "Basic " + base64.b64encode(b"guest:guest").decode()
last = {}
while True:
    for n in nodes:
        try:
            req = urllib.request.Request(f"http://127.0.0.{n}:15672/api/cluster", headers={"Authorization": auth})
            d = json.load(urllib.request.urlopen(req, timeout=1))
            mem = ",".join(f"{m['address'].split(':')[0].split('.')[-1]}:{m['node_id']}:{m['role'][0]}{'I' if m['in_isr'] else '-'}" for m in d.get("members", []))
            line = f"leader={d.get('leader')} term={d.get('term')} members={mem}"
        except Exception as e:
            line = f"ERR {type(e).__name__}"
        if last.get(n) != line:
            print(time.strftime("%H:%M:%S") + f".{int(time.time()*1000)%1000:03d} n{n} {line}")
            last[n] = line
    time.sleep(0.5)
