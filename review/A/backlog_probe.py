#!/usr/bin/env python3
"""A1: while a node loads, open N TCP and M unix-socket AMQP connections
(send the protocol header), then report how many get Connection.Start once it
serves, how many fail at connect and how long they waited.

usage: backlog_probe.py <tcp-n> <unix-n> <unix-path> [start-delay-s]
"""
import socket, sys, time, threading, collections

n_tcp, n_unix, upath = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
delay = float(sys.argv[4]) if len(sys.argv) > 4 else 1.0
time.sleep(delay)
res = collections.Counter()
waits = []
lock = threading.Lock()


def one(kind):
    t = time.monotonic()
    if kind == "tcp":
        s = socket.socket()
        addr = ("127.0.0.1", 5672)
    else:
        s = socket.socket(socket.AF_UNIX)
        addr = upath
    s.settimeout(10)
    try:
        s.connect(addr)
    except Exception as e:
        with lock:
            res[f"{kind}:connect-fail:{e.__class__.__name__}:{getattr(e, 'errno', '')}"] += 1
        return
    try:
        s.sendall(b"AMQP\x00\x00\x09\x01")
        s.settimeout(60)
        d = s.recv(7)
        r = "start" if d[:1] == b"\x01" else f"bad:{d!r}"
    except Exception as e:
        r = f"recv-fail:{e.__class__.__name__}"
    with lock:
        res[f"{kind}:{r}"] += 1
        waits.append(time.monotonic() - t)
    s.close()


ths = [threading.Thread(target=one, args=("tcp",)) for _ in range(n_tcp)]
ths += [threading.Thread(target=one, args=("unix",)) for _ in range(n_unix)]
for th in ths:
    th.start()
for th in ths:
    th.join()
print(dict(res))
if waits:
    print(f"wait min {min(waits):.1f}s max {max(waits):.1f}s")
