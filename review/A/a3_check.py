#!/usr/bin/env python3
"""A3: through nginx (TLS on 127.0.0.N:5671 / :8883 -> unix sockets with
proxy_protocol) open an AMQP and an MQTT connection per node, from source
address 127.0.0.<99-N> so the real client IP is recognisable, then ask the
cluster (via node <mgmt_node>'s HTTP port) for /api/connections and report
what the leader records.

usage: a3_check.py <nodes> [mgmt-node] [--hold SECONDS]
With --hold, keeps the connections open and reports every second whether
each is still alive (to watch a leader change).
"""
import base64, json, os, socket, ssl, sys, time, urllib.request
sys.path.insert(0, os.path.dirname(__file__))
import rawclient as rc

nodes = int(sys.argv[1])
mgmt = int(sys.argv[2]) if len(sys.argv) > 2 and not sys.argv[2].startswith("-") else 1
hold = float(sys.argv[sys.argv.index("--hold") + 1]) if "--hold" in sys.argv else 0
tag = os.environ.get("TAG", str(int(time.time()) % 10000))


def api(path, node=mgmt):
    req = urllib.request.Request(f"http://127.0.0.{node}:15672{path}")
    req.add_header("Authorization", "Basic " + base64.b64encode(b"test:test").decode())
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.load(r)


PLAIN = bool(os.environ.get("PLAIN"))


def tls(node, port, src):
    if PLAIN:
        port = {5671: 5672, 8883: 1883}[port]
    s = socket.create_connection((f"127.0.0.{node}", port), timeout=10, source_address=(src, 0))
    if PLAIN:
        return s
    ctx = ssl.create_default_context(); ctx.check_hostname = False; ctx.verify_mode = ssl.CERT_NONE
    return ctx.wrap_socket(s, server_hostname="localhost")


socks = {}
for n in range(1, nodes + 1):
    src = f"127.0.0.{99 - n}"
    for proto, port in (("amqp", 5671), ("mqtt", 8883)):
        name = f"a3-{tag}-{proto}-via-node{n}"
        t = time.monotonic()
        try:
            s = tls(n, port, src)
            if proto == "amqp":
                rc.amqp_open(s, name, "test", "test")
            else:
                code = rc.mqtt_connect(s, name, "test", "test")
                if code:
                    raise ConnectionError(f"connack {code}")
            socks[name] = s
            print(f"{name}: connected in {time.monotonic() - t:.2f}s (src {src})")
        except Exception as e:
            print(f"{name}: FAIL {e.__class__.__name__}: {e}")
time.sleep(1)
try:
    conns = api("/api/connections")
    ov = api("/api/overview")
    print(f"mgmt via node{mgmt}: node={ov.get('node')}")
    for c in conns:
        nm = c.get("client_properties", {}).get("connection_name") or c.get("client_id") or c.get("name")
        if f"a3-{tag}" in str(c) or nm in socks:
            print(f"  {nm}: peer_host={c.get('peer_host')} ssl={c.get('ssl')} protocol={c.get('protocol')} node={c.get('node')}")
except Exception as e:
    print(f"api FAIL {e}")

if hold:
    for s in socks.values():
        s.settimeout(0.05)
    dead = {}
    t0 = time.monotonic()
    while time.monotonic() - t0 < hold:
        for name, s in socks.items():
            if name in dead:
                continue
            try:
                d = s.recv(65536)
                if d == b"":
                    dead[name] = time.monotonic() - t0
                    print(f"  t+{dead[name]:.1f}s {name} closed by server")
            except (socket.timeout, ssl.SSLWantReadError, TimeoutError):
                pass
            except Exception as e:
                dead[name] = time.monotonic() - t0
                print(f"  t+{dead[name]:.1f}s {name} error {e.__class__.__name__}")
        time.sleep(0.5)
    print(f"alive after hold: {len(socks) - len(dead)}/{len(socks)}")
for s in socks.values():
    try:
        s.close()
    except Exception:
        pass
