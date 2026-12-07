#!/usr/bin/env python3
"""Publish persistent messages with publisher confirms, round-robin over hosts on
failure. Writes "<id> <unix_ts>" per confirmed message to OUT. Stops on SIGTERM/SIGINT
or after --duration seconds / --count messages."""
import pika, sys, time, signal, argparse
p = argparse.ArgumentParser()
p.add_argument("--hosts", default="127.0.0.1")
p.add_argument("--out", required=True)
p.add_argument("--queue", default="q")
p.add_argument("--duration", type=float, default=0)
p.add_argument("--count", type=int, default=0)
p.add_argument("--start", type=int, default=0)
p.add_argument("--size", type=int, default=200)
a = p.parse_args()
hosts = a.hosts.split(",")
stop = False
def h(*_):
    global stop; stop = True
signal.signal(signal.SIGTERM, h); signal.signal(signal.SIGINT, h)
out = open(a.out, "a", buffering=1)
log = sys.stderr
i, hi, n = a.start, 0, 0
t0 = time.time()
pad = b"x" * a.size
while not stop:
    if a.duration and time.time() - t0 > a.duration: break
    if a.count and n >= a.count: break
    host = hosts[hi % len(hosts)]
    try:
        conn = pika.BlockingConnection(pika.ConnectionParameters(host=host, socket_timeout=3,
               blocked_connection_timeout=10, heartbeat=5, connection_attempts=1))
        ch = conn.channel(); ch.confirm_delivery()
        ch.queue_declare(a.queue, durable=True)
        print(f"{time.time():.3f} connected {host}", file=log, flush=True)
        while not stop:
            if a.duration and time.time() - t0 > a.duration: break
            if a.count and n >= a.count: break
            ch.basic_publish("", a.queue, str(i).encode() + b" " + pad,
                             pika.BasicProperties(delivery_mode=2), mandatory=True)
            out.write(f"{i} {time.time():.3f}\n"); i += 1; n += 1
        conn.close()
    except Exception as e:
        print(f"{time.time():.3f} error {host} id={i}: {type(e).__name__} {e}", file=log, flush=True)
        i += 1  # in-flight id unknown: never reuse it
        hi += 1
        time.sleep(0.2)
print(f"{time.time():.3f} done confirmed={n} next={i}", file=log, flush=True)
