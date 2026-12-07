#!/usr/bin/env python3
"""Minimal raw AMQP 0-9-1 and MQTT 3.1.1 clients (no third party modules).

amqp_open(sock, name): handshake up to Connection.OpenOk, with
client_properties.connection_name = name. Raises on failure.
mqtt_connect(sock, client_id): CONNECT/CONNACK, returns the return code.
"""
import socket, ssl, struct


def _shortstr(s):
    b = s.encode()
    return bytes([len(b)]) + b


def _longstr(b):
    if isinstance(b, str):
        b = b.encode()
    return struct.pack(">I", len(b)) + b


def _table(d):
    out = b""
    for k, v in d.items():
        out += _shortstr(k) + b"S" + _longstr(v)
    return struct.pack(">I", len(out)) + out


def _frame(ch, payload, typ=1):
    return struct.pack(">BHI", typ, ch, len(payload)) + payload + b"\xce"


def _method(cls, meth, args):
    return _frame(0, struct.pack(">HH", cls, meth) + args)


def _read_frame(sock):
    hdr = _recvn(sock, 7)
    typ, ch, size = struct.unpack(">BHI", hdr)
    payload = _recvn(sock, size + 1)[:-1]
    return typ, ch, payload


def _recvn(sock, n):
    buf = b""
    while len(buf) < n:
        d = sock.recv(n - len(buf))
        if not d:
            raise ConnectionError("closed by server")
        buf += d
    return buf


def _expect(sock, cls, meth):
    typ, ch, p = _read_frame(sock)
    c, m = struct.unpack(">HH", p[:4])
    if (c, m) != (cls, meth):
        raise ConnectionError(f"expected {cls}.{meth}, got {c}.{m} {p[4:80]!r}")
    return p[4:]


def amqp_open(sock, name, user="guest", password="guest", vhost="/"):
    sock.sendall(b"AMQP\x00\x00\x09\x01")
    _expect(sock, 10, 10)  # Start
    resp = b"\x00" + user.encode() + b"\x00" + password.encode()
    args = _table({"connection_name": name, "product": "rawclient"}) + _shortstr("PLAIN") + _longstr(resp) + _shortstr("en_US")
    sock.sendall(_method(10, 11, args))
    tune = _expect(sock, 10, 30)
    chmax, fmax, hb = struct.unpack(">HIH", tune[:8])
    sock.sendall(_method(10, 31, struct.pack(">HIH", chmax, fmax, 0)))
    sock.sendall(_method(10, 40, _shortstr(vhost) + _shortstr("") + b"\x00"))
    _expect(sock, 10, 41)
    return sock


def mqtt_connect(sock, client_id, user="guest", password="guest", keepalive=0):
    vh = b"\x00\x04MQTT\x04" + bytes([0xC2]) + struct.pack(">H", keepalive)  # user+pass+clean
    pl = b""
    for s in (client_id, user, password):
        b = s.encode()
        pl += struct.pack(">H", len(b)) + b
    body = vh + pl
    sock.sendall(b"\x10" + _varlen(len(body)) + body)
    d = _recvn(sock, 4)
    if d[0] != 0x20:
        raise ConnectionError(f"bad connack {d!r}")
    return d[3]


def _varlen(n):
    out = b""
    while True:
        b = n % 128
        n //= 128
        out += bytes([b | (0x80 if n else 0)])
        if not n:
            return out


def tcp(host, port, timeout=5, tls=False, sni=None):
    s = socket.create_connection((host, port), timeout=timeout)
    if tls:
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        s = ctx.wrap_socket(s, server_hostname=sni or host)
    return s


def unix(path, timeout=5):
    s = socket.socket(socket.AF_UNIX)
    s.settimeout(timeout)
    s.connect(path)
    return s


def proxy_v1(src, dst, sport, dport):
    fam = "TCP6" if ":" in src else "TCP4"
    return f"PROXY {fam} {src} {dst} {sport} {dport}\r\n".encode()
