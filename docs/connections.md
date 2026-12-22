# Connections

A connection is a TCP link between a client and LavinMQ. Both AMQP and MQTT clients establish connections.

## AMQP Connections

AMQP connections follow the standard 0-9-1 lifecycle. See [AMQP](amqp.md) for protocol details.

## MQTT Connections

MQTT connections follow the MQTT 3.1.x CONNECT/CONNACK handshake. See [MQTT](mqtt.md) for protocol details.

## Heartbeats

AMQP connections use heartbeats to detect dead peers. The heartbeat interval is negotiated during connection setup.

| Config Key | Section | Default | Description |
|-----------|---------|---------|-------------|
| `heartbeat` | `[amqp]` | `300` | Heartbeat interval in seconds. Set to `0` to disable (not recommended). |

During connection setup, the client and server each propose a heartbeat interval and the lower of the two non-zero values wins. The server then expects to see traffic from the client at least that often; if nothing arrives within that interval plus a 5-second grace period, the connection is closed as dead. Setting the interval to `0` disables heartbeats entirely, which means dead peers are never detected and is not recommended.

## Proxy Protocol

LavinMQ supports HAProxy PROXY protocol for preserving client IP addresses behind load balancers.

| Config Key | Section | Default | Description |
|-----------|---------|---------|-------------|
| `tcp_proxy_protocol` | `[amqp]` | `false` | Enable PROXY protocol on TCP, applies to AMQP, AMQPS, MQTT and MQTTS. On the TLS ports the header comes before the TLS handshake. Accepts `true`/`false`/`yes`/`no`; legacy `1`/`2` are treated as enabled, `0` disables. |
| `proxy_protocol_trusted_sources` | `[amqp]` | (empty) | Comma-separated list of IPs and CIDR blocks (IPv4/IPv6) allowed to send PROXY headers, e.g. `10.0.0.1, 192.168.0.0/24, 2001:db8::/32`. |

LavinMQ detects PROXY v1 (text) and v2 (binary) automatically. It closes connections that send headers from untrusted sources. Enabling `tcp_proxy_protocol` with an empty `proxy_protocol_trusted_sources` trusts every source and logs a startup warning. [Followers](clustering.md#clustering-proxy) apply the same checks before forwarding client addresses.

Logs and connection listings use the client address from the header. This address never counts as loopback for `default_user_only_loopback`, even when a trusted proxy supplies it. Only a follower can vouch for a client that connected to it over loopback, see [authentication](authentication.md#default-user).

LavinMQ closes connections with `PROXY UNKNOWN`. A v2 `LOCAL` header uses the socket's own addresses. LavinMQ ignores all TLVs except SSL and marks a connection as TLS only when the SSL client field indicates TLS.

## Low Disk Space

When free disk space drops below `3 * segment_size` or below `free_disk_min`, `basic.publish` returns a `precondition_failed` channel error until resources recover.

| Config Key | Section | Default | Description |
|-----------|---------|---------|-------------|
| `free_disk_min` | `[main]` | `0` | Minimum free disk space in bytes. Publishing is blocked when free space drops below this value. |
| `free_disk_warn` | `[main]` | `0` | Warning threshold in bytes. Emits warnings when free space drops below this value. |
| `segment_size` | `[main]` | `8388608` | Segment file size (bytes). Publishing is also blocked when free space drops below `3 * segment_size`. |

## Connection Limits

Concurrent connections to a vhost can be capped with the `max-connections` vhost limit. The cap counts AMQP and MQTT connections together. Existing connections are unaffected once the cap is reached, or if the limit is later lowered below the current count.

| Limit | Default | Description |
|-------|---------|-------------|
| `max-connections` | (none) | Maximum concurrent connections per vhost. A negative value removes the cap. |

How a refused connection is reported depends on the protocol:

| Protocol | Refusal |
|----------|---------|
| AMQP | `connection.close` with reply code 530 (`NOT_ALLOWED`) |
| MQTT | `CONNACK` with return code 3 (server unavailable), then the socket is closed |

An MQTT client reconnecting with a client ID that already has an active connection is not refused at the cap, because [session takeover](mqtt.md#session-takeover) closes the existing connection instead of adding one.

Set via the management API (`PUT /api/vhost-limits/:vhost/max-connections`) or `lavinmqctl set_vhost_limits`. See [Vhosts](vhosts.md#vhost-limits).

## TCP Tuning

| Config Key | Section | Default | Description |
|-----------|---------|---------|-------------|
| `tcp_nodelay` | `[main]` | `true` | Disable Nagle's algorithm |
| `tcp_keepalive` | `[main]` | `60:10:3` | Idle, interval, probes (colon-separated) |
| `tcp_recv_buffer_size` | `[main]` | (system) | TCP receive buffer |
| `tcp_send_buffer_size` | `[main]` | (system) | TCP send buffer |
| `tcp_send_timeout` | `[main]` | `15` | Seconds a client may go without reading what the server sends before it's disconnected |
| `socket_buffer_size` | `[main]` | `16384` | Application socket buffer (bytes) |

## Unix Domain Sockets

LavinMQ can listen on Unix domain sockets for all protocols:

| Config Key | Section | Description |
|-----------|---------|-------------|
| `unix_path` | `[amqp]` | AMQP Unix socket path |
| `unix_path` | `[mqtt]` | MQTT Unix socket path |
| `unix_path` | `[mgmt]` | HTTP Unix socket path |

Unix sockets auto-detect PROXY protocol headers if present to receive connection metadata. A connection without a header counts as local, so a proxy must send one, see [authentication](authentication.md#default-user).
