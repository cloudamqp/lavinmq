#!/usr/bin/env python3
"""A2: PROXY protocol trust behaviour on one binary.

usage: a2_proxy.py <lavinmq-bin> <workdir> <certdir>
Runs each config case, prints a table of what a client sees and what the
broker records as the peer address / TLS flag.
"""
import base64, json, os, subprocess, sys, time, urllib.request
sys.path.insert(0, os.path.dirname(__file__))
import rawclient as rc

lbin, work, certs = sys.argv[1:4]
os.makedirs(work, exist_ok=True)


def api(path, method="GET", body=None):
    req = urllib.request.Request(f"http://127.0.0.1:15672{path}", method=method,
                                 data=json.dumps(body).encode() if body is not None else None,
                                 headers={"Content-Type": "application/json"})
    req.add_header("Authorization", "Basic " + base64.b64encode(b"guest:guest").decode())
    with urllib.request.urlopen(req, timeout=5) as r:
        b = r.read()
        return json.loads(b) if b else None


def start(case, amqp_extra):
    d = os.path.join(work, case)
    os.makedirs(d, exist_ok=True)
    ini = os.path.join(d, "lavinmq.ini")
    with open(ini, "w") as f:
        f.write(f"""[main]
data_dir = {d}/data
data_dir_lock = false
control_unix_path = {d}/ctl.sock
tls_cert = {certs}/cert.pem
tls_key = {certs}/key.pem
[amqp]
bind = 127.0.0.1
port = 5672
tls_port = 5671
unix_path = {d}/amqp.sock
{amqp_extra}
[mqtt]
bind = 127.0.0.1
port = 1883
tls_port = 8883
unix_path = {d}/mqtt.sock
[mgmt]
bind = 127.0.0.1
port = 15672
tls_port = -1
""")
    log = open(os.path.join(d, "lavinmq.log"), "w")
    p = subprocess.Popen([lbin, "-c", ini], stdout=log, stderr=log)
    for _ in range(100):
        try:
            api("/api/whoami")
            api("/api/users/test", "PUT", {"password": "test", "tags": "administrator"})
            api("/api/permissions/%2f/test", "PUT", {"configure": ".*", "read": ".*", "write": ".*"})
            return p, d
        except Exception:
            time.sleep(0.1)
    raise RuntimeError("no start")


def attempt(label, make_sock, pre, proto="amqp"):
    name = f"{label}"
    try:
        s = make_sock()
        if pre:
            s.sendall(pre)
        if proto == "amqp":
            rc.amqp_open(s, name, "test", "test")
        else:
            code = rc.mqtt_connect(s, name, "test", "test")
            if code != 0:
                return f"connack={code}", None
        time.sleep(0.6)
        conns = api("/api/connections")
        me = [c for c in conns if c.get("client_properties", {}).get("connection_name") == name or c.get("client_id") == name or name in c.get("name", "")]
        s.close()
        if not me:
            return "open, not in /api/connections?", conns
        c = me[0]
        return f"OK peer={c.get('peer_host')} ssl={c.get('ssl')}", None
    except Exception as e:
        return f"FAIL {e.__class__.__name__}: {str(e)[:60]}", None


PV1 = rc.proxy_v1("203.0.113.7", "127.0.0.1", 40000, 5672)
cases = [
    ("pp-on-trusted-empty", "tcp_proxy_protocol = true"),
    ("pp-on-trusted-10/8", "tcp_proxy_protocol = true\nproxy_protocol_trusted_sources = 10.0.0.0/8"),
    ("pp-on-trusted-127", "tcp_proxy_protocol = true\nproxy_protocol_trusted_sources = 127.0.0.1"),
    ("pp-off-trusted-10/8", "proxy_protocol_trusted_sources = 10.0.0.0/8"),
    ("pp-off", ""),
]
for case, extra in cases:
    p, d = start(case, extra)
    print(f"== {case}  [{extra.replace(chr(10), '; ')}]")
    tests = [
        ("amqp tcp, no header", lambda: rc.tcp("127.0.0.1", 5672), None, "amqp"),
        ("amqp tcp, PROXY v1", lambda: rc.tcp("127.0.0.1", 5672), PV1, "amqp"),
        ("amqp unix, PROXY v1", lambda: rc.unix(f"{d}/amqp.sock"), PV1, "amqp"),
        ("amqp unix, no header", lambda: rc.unix(f"{d}/amqp.sock"), None, "amqp"),
        ("mqtt tcp, PROXY v1", lambda: rc.tcp("127.0.0.1", 1883), PV1, "mqtt"),
        ("mqtt unix, PROXY v1", lambda: rc.unix(f"{d}/mqtt.sock"), PV1, "mqtt"),
    ]
    for i, (label, mk, pre, proto) in enumerate(tests):
        r, _ = attempt(f"{case}-{i}", mk, pre, proto)
        print(f"  {label:24s} -> {r}")
    # PROXY before TLS on the AMQPS port
    import socket, ssl
    try:
        raw = socket.create_connection(("127.0.0.1", 5671), timeout=5)
        raw.sendall(PV1)
        ctx = ssl.create_default_context(); ctx.check_hostname = False; ctx.verify_mode = ssl.CERT_NONE
        s = ctx.wrap_socket(raw, server_hostname="localhost")
        r, _ = attempt(f"{case}-tls", lambda: s, None, "amqp")
    except Exception as e:
        r = f"FAIL {e.__class__.__name__}: {str(e)[:60]}"
    print(f"  {'amqps tcp, PROXY v1':24s} -> {r}")
    r, _ = attempt(f"{case}-tls2", lambda: rc.tcp("127.0.0.1", 5671, tls=True), None, "amqp")
    print(f"  {'amqps tcp, no header':24s} -> {r}")
    p.terminate(); p.wait(30)
    warn = subprocess.run(["grep", "-h", "-i", "-E", "proxy|untrusted", os.path.join(d, "lavinmq.log")], capture_output=True, text=True).stdout
    for line in sorted(set(l[28:].strip() for l in warn.splitlines()))[:6]:
        print(f"  log: {line[:150]}")
