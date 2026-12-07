#!/usr/bin/env python3
"""Every 100 ms per node, open a fresh AMQP (or MQTT) connection through nginx
TLS (127.0.0.N:5671/8883), and print outcome transitions with timestamps.

usage: conn_loop.py <seconds> <proto amqp|mqtt> <node> [node...]
"""
import os, socket, ssl, sys, threading, time
sys.path.insert(0, os.path.dirname(__file__))
import rawclient as rc

secs, proto, nodes = float(sys.argv[1]), sys.argv[2], [int(x) for x in sys.argv[3:]]
port = 5671 if proto == "amqp" else 8883
t0 = time.monotonic()
lock = threading.Lock()
stats = {}


def attempt(n):
    t = time.monotonic()
    try:
        s = socket.create_connection((f"127.0.0.{n}", port), timeout=5)
        c = ssl.create_default_context(); c.check_hostname = False; c.verify_mode = ssl.CERT_NONE
        s = c.wrap_socket(s, server_hostname="localhost")
        s.settimeout(20)
        if proto == "amqp":
            rc.amqp_open(s, f"loop-{n}", "test", "test")
        else:
            code = rc.mqtt_connect(s, f"loop-{n}", "test", "test")
            if code:
                raise ConnectionError(f"connack {code}")
        s.close()
        return "ok", time.monotonic() - t
    except Exception as e:
        return f"{e.__class__.__name__}:{str(e)[:50]}", time.monotonic() - t


def run(n):
    last = None
    while time.monotonic() - t0 < secs:
        r, dt = attempt(n)
        st = stats.setdefault(n, {"ok": 0, "fail": 0, "max_ok_latency": 0})
        if r == "ok":
            st["ok"] += 1
            st["max_ok_latency"] = max(st["max_ok_latency"], dt)
        else:
            st["fail"] += 1
        if r != last or (r == "ok" and dt > 1):
            with lock:
                print(f"{time.monotonic() - t0:7.2f}s node{n} {r} ({dt:.2f}s)", flush=True)
            last = r
        time.sleep(0.1)


ths = [threading.Thread(target=run, args=(n,)) for n in nodes]
[t.start() for t in ths]
[t.join() for t in ths]
for n, st in sorted(stats.items()):
    print(f"node{n}: ok={st['ok']} fail={st['fail']} max_ok_latency={st['max_ok_latency']:.2f}s")
