#!/usr/bin/env python3
"""A6: open K idle HTTP/1.1 keep-alive connections (one request each, then
idle) to host:port, then wait for an external event (shutdown/demotion) and
report when each connection gets EOF / reset, and whether a second request
on it still works.

usage: a6_keepalive.py <host> <port> <K> <watch-secs> [path]
Prints 'READY' once the connections are idle; the caller then triggers the event.
"""
import base64, socket, sys, time

host, port, k, secs = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), float(sys.argv[4])
path = sys.argv[5] if len(sys.argv) > 5 else "/api/whoami"
auth = base64.b64encode(b"guest:guest").decode()
req = f"GET {path} HTTP/1.1\r\nHost: {host}\r\nAuthorization: Basic {auth}\r\nConnection: keep-alive\r\n\r\n".encode()
socks = []


def status(d):
    return d.split(b"\r\n")[0].decode()


for i in range(k):
    s = socket.create_connection((host, port), timeout=5)
    s.sendall(req)
    s.settimeout(5)
    d = s.recv(65536)
    socks.append(s)
print(f"READY {k} keep-alive connections, first response: {status(d)}", flush=True)
t0 = time.monotonic()
closed = {}
for s in socks:
    s.settimeout(0.02)
while time.monotonic() - t0 < secs and len(closed) < k:
    for i, s in enumerate(socks):
        if i in closed:
            continue
        try:
            d = s.recv(65536)
            if d == b"":
                closed[i] = ("EOF", time.monotonic() - t0)
            else:
                print(f"  conn{i} unsolicited data: {d[:80]!r}")
        except (socket.timeout, TimeoutError):
            pass
        except OSError as e:
            closed[i] = (e.__class__.__name__, time.monotonic() - t0)
    time.sleep(0.05)
for i in range(k):
    if i in closed:
        print(f"  conn{i}: {closed[i][0]} at t+{closed[i][1]:.2f}s")
    else:
        print(f"  conn{i}: still open after {secs}s")
# a second request on the connections still open
for i, s in enumerate(socks):
    if i in closed:
        continue
    try:
        s.settimeout(5)
        s.sendall(req)
        d = s.recv(65536)
        print(f"  conn{i} 2nd request: {status(d) if d else 'EOF'}")
    except Exception as e:
        print(f"  conn{i} 2nd request: {e.__class__.__name__}")
