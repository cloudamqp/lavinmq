#!/usr/bin/env python3
"""A1: start a lavinmq binary on a data dir and record, every 200 ms, what a
client sees: TCP connect, AMQP handshake (Connection.Start), HTTP
/api/overview, lavinmqctl status, metrics port; plus when sd_notify READY=1
arrives on a NOTIFY_SOCKET.

usage: startup_probe.py <lavinmq-bin> <lavinmqctl-bin> <data-dir> <workdir> [extra args...]
"""
import os, socket, subprocess, sys, threading, time, urllib.request, base64

lbin, ctl, data, work = sys.argv[1:5]
extra = sys.argv[5:]
os.makedirs(work, exist_ok=True)
ctl_sock = os.path.join(work, "ctl.sock")
notify_path = os.path.join(work, "notify.sock")
if os.path.exists(notify_path):
    os.unlink(notify_path)
ns = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
ns.bind(notify_path)
t0 = time.monotonic()
events = []


def ev(msg):
    line = f"{time.monotonic() - t0:7.2f}s {msg}"
    events.append(line)
    print(line, flush=True)


def notify_reader():
    while True:
        try:
            m = ns.recv(4096).decode()
        except OSError:
            return
        ev(f"sd_notify: {m.strip()!r}")


threading.Thread(target=notify_reader, daemon=True).start()
env = dict(os.environ, NOTIFY_SOCKET=notify_path)
log = open(os.path.join(work, "lavinmq.log"), "w")
proc = subprocess.Popen([lbin, "--data-dir", data, "--control-unix-path", ctl_sock,
                         "--no-data-dir-lock"] + extra, stdout=log, stderr=log, env=env)
ev(f"started pid {proc.pid}")


def tcp(port):
    s = socket.socket()
    s.settimeout(1)
    try:
        s.connect(("127.0.0.1", port))
        return s, "connected"
    except ConnectionRefusedError:
        return None, "refused"
    except socket.timeout:
        return None, "connect-timeout"
    except OSError as e:
        return None, f"err:{e.errno}"


def amqp():
    s, r = tcp(5672)
    if not s:
        return r
    try:
        s.sendall(b"AMQP\x00\x00\x09\x01")
        s.settimeout(1.5)
        d = s.recv(7)
        return "handshake-ok" if d[:1] == b"\x01" else f"handshake-bad({d!r})"
    except socket.timeout:
        return "tcp-ok/handshake-hang"
    except OSError as e:
        return f"tcp-ok/closed({e.__class__.__name__})"
    finally:
        s.close()


def http(port, path):
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}")
    req.add_header("Authorization", "Basic " + base64.b64encode(b"guest:guest").decode())
    try:
        with urllib.request.urlopen(req, timeout=3) as r:
            return f"{r.status}"
    except urllib.error.HTTPError as e:
        return f"{e.code}"
    except Exception as e:
        s = str(e)
        if "refused" in s:
            return "refused"
        if "timed out" in s:
            return "hang"
        return f"err({s[:40]})"


def ctlstatus():
    try:
        r = subprocess.run([ctl, f"--control-unix-path={ctl_sock}", "status"], capture_output=True, timeout=3, text=True)
        out = (r.stdout + r.stderr).strip().replace("\n", " | ")
        return f"rc={r.returncode} {out[:80]}"
    except subprocess.TimeoutExpired:
        return "hang"


last = None
ready_at = None
term_at = float(os.environ.get("TERM_AT", "0"))
termed = False
while time.monotonic() - t0 < float(os.environ.get("PROBE_SECS", "120")):
    if proc.poll() is not None:
        ev(f"process exited rc={proc.returncode}")
        break
    if term_at and not termed and time.monotonic() - t0 >= term_at:
        proc.send_signal(15)
        termed = True
        ev("sent SIGTERM")
    state = (amqp(), http(15672, "/api/whoami"), http(15692, "/metrics"), ctlstatus())
    if state != last:
        ev(f"amqp={state[0]} http={state[1]} metrics={state[2]} ctl={state[3]}")
        last = state
    if state[0] == "handshake-ok" and ready_at is None:
        ready_at = time.monotonic() - t0
        if os.environ.get("STOP_WHEN_READY"):
            time.sleep(1)
            break
    time.sleep(0.2)
if proc.poll() is None:
    proc.terminate()
    proc.wait(60)
    ev(f"terminated rc={proc.returncode}")
with open(os.path.join(work, "timeline.txt"), "w") as f:
    f.write("\n".join(events) + "\n")
