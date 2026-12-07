#!/usr/bin/env python3
"""Connect through a node like a client would and report what the leader sees.

probe.py <amqp|mqtt> <tcp|tls|unix> <host-or-socket> [port] [--proxy SRC]
Opens a connection (AMQP 0-9-1 login as t:t, or MQTT CONNECT as t:t), optionally
prefixed with an nginx-style PROXY v1 header claiming client address SRC,
checks it is accepted, keeps it open 2s with a unique name so the caller can look
it up in the leader's /api/connections, then prints OK/FAIL.
"""
import socket, ssl, struct, sys, time, uuid

def amqp_shortstr(s):
    b = s.encode(); return bytes([len(b)]) + b

def amqp_longstr(b):
    return struct.pack(">I", len(b)) + b

def frame(ftype, ch, payload):
    return struct.pack(">BHI", ftype, ch, len(payload)) + payload + b"\xce"

def read_frame(s):
    hdr = recv_exact(s, 7)
    t, ch, size = struct.unpack(">BHI", hdr)
    payload = recv_exact(s, size + 1)[:-1]
    return t, ch, payload

def recv_exact(s, n):
    b = b""
    while len(b) < n:
        c = s.recv(n - len(b))
        if not c:
            raise ConnectionError(f"closed after {len(b)} bytes")
        b += c
    return b

def amqp(s, name):
    s.sendall(b"AMQP\x00\x00\x09\x01")
    t, _, p = read_frame(s)
    assert t == 1 and p[:4] == struct.pack(">HH", 10, 10), f"expected Connection.Start, got {p[:4]!r}"
    # client properties: table with connection_name
    entry = amqp_shortstr("connection_name") + b"S" + amqp_longstr(name.encode())
    props = struct.pack(">I", len(entry)) + entry
    start_ok = struct.pack(">HH", 10, 11) + props + amqp_shortstr("PLAIN") + amqp_longstr(b"\x00t\x00t") + amqp_shortstr("en_US")
    s.sendall(frame(1, 0, start_ok))
    t, _, p = read_frame(s)
    assert p[:4] == struct.pack(">HH", 10, 30), f"expected Tune, got {p[:4]!r} {p!r}"
    chmax, fmax, hb = struct.unpack(">HIH", p[4:12])
    s.sendall(frame(1, 0, struct.pack(">HHHIH", 10, 31, chmax, fmax, 0)))
    s.sendall(frame(1, 0, struct.pack(">HH", 10, 40) + amqp_shortstr("/") + amqp_shortstr("") + b"\x00"))
    t, _, p = read_frame(s)
    assert p[:4] == struct.pack(">HH", 10, 41), f"expected OpenOk, got {p!r}"

def mqtt(s, name):
    def utf(x): b = x.encode(); return struct.pack(">H", len(b)) + b
    var = utf("MQTT") + bytes([4, 0b11000010]) + struct.pack(">H", 30)
    body = var + utf(name) + utf("t") + utf("t")
    s.sendall(bytes([0x10, len(body)]) + body)
    r = recv_exact(s, 4)
    assert r[0] == 0x20 and r[3] == 0, f"CONNACK {r!r}"
    # QoS1 publish, wait for PUBACK
    topic = utf("probe/t")
    pl = topic + struct.pack(">H", 1) + b"hello"
    s.sendall(bytes([0x32, len(pl)]) + pl)
    r = recv_exact(s, 4)
    assert r[0] == 0x40, f"PUBACK {r!r}"

def main():
    proto, transport, target = sys.argv[1:4]
    rest = sys.argv[4:]
    proxy = None
    if "--proxy" in rest:
        i = rest.index("--proxy"); proxy = rest[i + 1]; del rest[i:i + 2]
    name = f"probe-{proto}-{transport}-{uuid.uuid4().hex[:6]}"
    if transport == "unix":
        s = socket.socket(socket.AF_UNIX); s.settimeout(10); s.connect(target)
    else:
        port = int(rest[0])
        s = socket.create_connection((target, port), timeout=10)
    if proxy:
        s.sendall(f"PROXY TCP4 {proxy} 127.0.0.1 40000 5671\r\n".encode())
    if transport == "tls":
        ctx = ssl.create_default_context(); ctx.check_hostname = False; ctx.verify_mode = ssl.CERT_NONE
        s = ctx.wrap_socket(s, server_hostname=target)
    try:
        (amqp if proto == "amqp" else mqtt)(s, name)
        print(f"OK {name}", flush=True)
        time.sleep(float(__import__("os").environ.get("HOLD", "2")))
    except Exception as e:
        print(f"FAIL {name} {type(e).__name__}: {e}", flush=True)
        sys.exit(1)

main()
