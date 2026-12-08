# Clustering

LavinMQ supports multi-node clustering with leader-based replication, using etcd for leader election and coordination.

## Architecture

- **Leader** — accepts all client connections and writes. Replicates data to followers.
- **Followers** — receive replicated data from the leader. Can be promoted to leader on failover.
- **etcd** — external coordination service for leader election, ISR tracking, and shared state.

Only the leader handles client traffic. Followers maintain a synchronized copy of the data.

## Enabling Clustering

```ini
[clustering]
enabled = true
bind = 0.0.0.0
port = 5679
advertised_uri = tcp://node1.example.com:5679
etcd_endpoints = etcd1:2379,etcd2:2379,etcd3:2379
etcd_prefix = lavinmq
```

See [Configuration](configuration.md) for all clustering options.

## Replication

### Bulk Sync

When a follower first connects (or has fallen too far behind), it performs a bulk sync:

1. The leader sends a file index with checksums of all data files
2. The follower requests files that are missing or have mismatching checksums
3. While syncing, the leader queues changes

### Incremental Replication

After bulk sync, the leader streams changes in real-time:

- **Appends** — bytes to append to data files (message segments, definitions)
- **Deletes** — files that have been removed
- **Rewrites** — files that have been completely rewritten (e.g., compacted definitions)

Data is compressed with LZ4 during replication.

### Replication Durability

For AMQP publisher confirms and MQTT QoS 1 PUBACKs, the leader requests synchronization of the affected files before waiting for acknowledgments from every in-sync follower. A follower synchronizes the requested files before acknowledging past that point in the replication stream. If a follower leaves the ISR during the wait, the leader commits that membership change before confirming to the publisher, so a node that missed the confirmed data cannot be promoted.

Replication protocol version 2 carries these synchronization requests, allowing followers to sync only the requested files instead of flushing the whole filesystem before every acknowledgment. A whole-filesystem sync is requested for transaction commits, and a follower also falls back to it when the number of requested files exceeds its own `syncfs_threshold` setting in `[main]` (default `64`).

Replication protocol version 3 adds a challenge-response: instead of sending the clustering password, both sides prove they know it with an HMAC-SHA256 over a nonce from each. The follower checks the leader's proof before it sends anything else, so it never follows, or deletes data for, something at the leader's address that doesn't know the password. A follower whose handshake fails logs it and retries, waiting twice as long each time, up to a minute. The replication stream itself isn't encrypted, so the network between the nodes should be trusted.

Version 1 and 2 peers, such as 2.11.0-rc.1 nodes, remain compatible, so a cluster can be upgraded one node at a time. They send the password, and version 1 connections use the previous behavior: the follower syncs the whole filesystem before each acknowledgment. The protocol version is negotiated automatically: a follower tries version 3 with each new leader, and falls back to the version an older leader answers with.

Synchronization is enabled by default. Setting `sync=false` in `[main]` (or using `--no-sync`) on a node disables its disk synchronization; replication acknowledgments from that node then do not guarantee disk durability. The leader and each follower use their own configuration. See [Publisher Confirms](publisher-confirms.md#durability-and-synchronization) for the leader's synchronization behavior.

### What Gets Replicated

- Definitions (exchanges, queues, bindings, users, permissions, policies, parameters)
- Message data (segments, acknowledgment files)
- All persistent vhost data

### ISR (In-Sync Replicas)

The ISR set tracks which followers are fully synchronized. A follower joins the ISR after completing bulk sync and staying current. A follower that disconnects while caught up stays in the ISR until the next replicated write, so after a full cluster restart any node can become leader.

A node is identified by the clustering id in its data directory (`.clustering_id`). If a node's data directory is lost or restored from a backup or disk snapshot, delete `.clustering_id` too, so the node joins as a new member instead of under an identity whose data it no longer has.

| Config Key | Section | Default | Description |
|-----------|---------|---------|-------------|
| `max_unsynced_actions` | `[clustering]` | `8192` | **Deprecated:** still accepted but has no effect. A follower is removed from the ISR when it stops acking replicated data within the leader's ack deadline |

## Failover

If the leader fails, etcd coordinates leader election among ISR members. A failed leader is detected when its etcd lease expires. The leader renews the lease every third of `etcd_lease_ttl` (default 10 seconds), so after a crash the lease expires between two thirds of `etcd_lease_ttl` and `etcd_lease_ttl` seconds later. A leader that pauses longer than two thirds of `etcd_lease_ttl`, for example in a long GC pause, can lose its leadership. A lease counts as lost when etcd reports it gone or when no lease keepalive has succeeded within `etcd_lease_ttl`. Transient etcd errors, for example during an etcd leader election, are retried. A keepalive held by an unresponsive etcd leader is only retried after a third of `etcd_lease_ttl`, so keep a third of `etcd_lease_ttl` above the time etcd needs to elect a new leader. A leader that loses its lease stops serving without exiting: it disconnects its followers first, so nothing more is confirmed, then its clients, and continues as a follower of the new leader in the same process. It does the same, and revokes its lease so another node can lead, if etcd rejects its ISR writes while its lease is still alive, for example after its election key was deleted, as nothing can be confirmed then. It exits with code 3 instead if stopping to serve fails or takes longer than 60 seconds, if leadership is lost while it loads the broker, or if leadership is lost later in its startup and the startup doesn't stop within 60 seconds. A node that loses its lease while it isn't leading, as a follower or while it campaigns, exits and rejoins as a follower after the restart. A node that can't connect to any of its etcd endpoints exits at once, so with only the local etcd member as endpoint, a restart of that member restarts LavinMQ too. The first ISR member to successfully campaign becomes the new leader. A node that wins the election while no longer in the ISR (its candidacy was queued before it fell out of sync) steps down immediately: it releases its lease and exits so an in-sync candidate can win, and rejoins as a follower after re-syncing.

### Leader Election Hooks

Shell commands can be executed on leadership transitions:

```ini
[clustering]
on_leader_elected = /usr/local/bin/update-dns.sh
on_leader_lost = /usr/local/bin/drain-connections.sh
```

## Clustering Proxy

Every node binds the client ports when it starts and keeps them bound through leadership changes. A node that serves handles the connections itself, a follower forwards them to the current leader, so clients can connect to any node on the normal protocol ports without needing to know which node is the leader. Connections a node forwarded to the old leader are closed when it starts to serve itself, so their clients reconnect to it. While a node neither serves nor knows the leader, such as during an election, it doesn't accept connections: they wait in the listen backlog until it can serve or forward them. While a new leader loads its data, its connections wait in its listen backlog, forwarded ones included.

Forwarding is transparent and covers:

- AMQP and AMQPS (TCP and Unix socket)
- MQTT and MQTTS (TCP and Unix socket)
- HTTP/management, HTTPS and WebSockets (TCP and Unix socket)

The TLS ports (`amqps_port`, `mqtts_port`, `https_port`) are bound when TLS is configured (`tls_cert_path` is set) and the port is above 0. A follower terminates TLS itself, with its own certificate and TLS settings (including SNI), and forwards the plaintext to the leader's plain port of the same protocol, so each node only needs a certificate for its own name. The connection between the follower and the leader is then unencrypted, like the replication traffic, so the nodes should be on a trusted network. Only if the plain port is disabled (0 or below) is TLS forwarded unterminated, to the leader's TLS port, and the leader's certificate then has to be valid for the follower's name. Unix-socket forwarding activates per protocol when the matching `unix_path` is configured in `[amqp]`, `[mqtt]`, or `[mgmt]`, and goes to the leader's TCP port of that protocol; Unix sockets are always plaintext. Connections go to the ports the leader advertises, see below.

For AMQP and MQTT the follower sends a PROXY protocol header first, so the leader sees the original client address: v1 for plaintext, and v2 with the TLS version and cipher in an SSL TLV when the follower terminated TLS, so the leader lists the connection as TLS. When TLS is forwarded unterminated the leader reads the header before the TLS handshake. HTTP and HTTPS connections get no PROXY header. No further configuration is needed.

The follower forwards each connection to the port the leader listens on for that protocol, which doesn't have to be the port the follower listens on. The leader advertises its ports in the query of the URI it registers in etcd, e.g. `tcp://node1:5679?amqp=5672&mqtt=1883&http=15672`; TLS ports are included when TLS is configured, and a follower that terminates TLS forwards to the leader's plain port of that protocol. A follower forwards a protocol the leader doesn't advertise, for example when the leader runs an older version, to its own port.

When clients reach the leader through other ports than it binds, for example behind NAT or a container port mapping, put the reachable ports in `advertised_uri`. Ports given there take precedence over the ones the leader listens on:

```ini
[clustering]
advertised_uri = tcp://node1.example.com:5679?amqp=30672&https=30671
```

The advertised ports are `amqp`, `amqps`, `mqtt`, `mqtts`, `http` and `https`. If a leader restarts with other ports, followers start forwarding to the new ones.

A load balancer in front of every node can send its own PROXY header (e.g. HAProxy's `send-proxy`) when `tcp_proxy_protocol` is enabled. A follower then reads that header and forwards a single header to the leader. The load balancer's header comes before TLS. If the load balancer is one of the `proxy_protocol_trusted_sources`, its header is forwarded as is: a v1 header with the same addresses, a v2 header byte for byte, TLVs included. When the follower terminated TLS it's forwarded as a v2 header, with the follower's SSL TLV in place of any the load balancer sent. A header from a load balancer that isn't listed closes the connection. For a v2 `LOCAL` header the follower's own header is forwarded, with the load balancer's address.

The leader accepts the header from a follower that has authenticated for replication, whether or not the follower is listed in `proxy_protocol_trusted_sources`. A follower forwards as soon as it knows the leader, so until it has authenticated the leader closes the AMQP and MQTT connections it forwards, and their clients have to reconnect: after a failover until the follower has reconnected (a new leader accepts followers before clients), while a starting follower checksums its data files before it connects, and for as long as replication can't authenticate, e.g. with a wrong `password` or an unreachable replication port.

## Security

Followers authenticate to the leader using a shared secret stored in etcd. The secret is randomly generated on first cluster initialization and stored under `{etcd_prefix}/clustering_secret`.
