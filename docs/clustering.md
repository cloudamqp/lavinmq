# Clustering

One leader serves clients and replicates broker data to followers. Clients can connect to any node through the [clustering proxy](#clustering-proxy). Only an in-sync replica (ISR member) can take over if the leader fails.

Choose a backend for leader election and ISR tracking in `[clustering]`.

- **`etcd` (default)** uses an external [etcd](https://etcd.io/) cluster. Existing clusters can [migrate to the builtin backend](#migrating-from-etcd-to-the-builtin-backend).
- **`builtin`** uses [Raft](https://raft.github.io/) and requires no external service. [Form the cluster](#forming-a-cluster) once after configuring the nodes.

## Enabling clustering

### Builtin backend

Configure each node with its own stable hostname and the same password file.

```ini
[clustering]
enabled = true
backend = builtin
bind = 0.0.0.0
port = 5679
advertised_uri = tcp://node1.example.com:5679
password_file = /etc/lavinmq/clustering_password
```

Generate the secret once and copy it securely to every node.

```sh
openssl rand -base64 32 > /etc/lavinmq/clustering_password
chown lavinmq: /etc/lavinmq/clustering_password
chmod 600 /etc/lavinmq/clustering_password
```

The password must be 1–255 bytes. An unreadable file prevents startup. The file takes precedence over `password`, `LAVINMQ_CLUSTERING_PASSWORD` and `--clustering-password`. Command-line secrets may appear in process listings.

Replication, elections and membership changes share one TCP port (default `5679`) over separate connections. Set `advertised_uri` to the host and port peers can reach, including any port mapping. Followers also use this host to forward clients.

The listener uses `bind`, which defaults to loopback. Nodes sharing a host need distinct listener addresses or ports and separate control sockets. See [Configuration](configuration.md) for all options.

### Forming a cluster

Start the nodes in any order. A new node reports ready to systemd but stays pending until you bootstrap it or join it to a cluster. Existing members restart from `.raft_state` without these commands.

Run each command on the indicated machine over its local control socket. Use `--control-unix-path` to select a custom socket. These commands work with the management listener disabled.

**Bootstrap exactly one node**, the one holding the initial data.

```sh
lavinmqctl bootstrap_cluster
```

For existing broker data, verify that this is the authoritative copy and add `--use-existing-data`. Bootstrapping another pending node creates a separate cluster. Never bootstrap a replacement node.

Once the first node serves clients, run this on each joining node, one at a time. **Joining can overwrite local data.**

```sh
lavinmqctl join_cluster node1.example.com
```

Specify any member's address. Include the port if it differs from `5679`. The leader verifies the joining node at its advertised address, adds it as a learner and promotes it to a voter once caught up. If the contacted member knows no leader, for example during an election, the joining node keeps trying. If the 60-second timeout expires, rerun the command to resume or extend it with `--timeout=300`.

**Use three or five voters for high availability.** A majority must be reachable to elect a leader or change the ISR. Two voters require both online. Three can tolerate one failure if an eligible voter remains in sync.

### etcd backend

```ini
[clustering]
enabled = true
backend = etcd
bind = 0.0.0.0
port = 5679
advertised_uri = tcp://node1.example.com:5679
etcd_endpoints = etcd1:2379,etcd2:2379,etcd3:2379
etcd_prefix = lavinmq
```

Start the nodes with the same endpoints and prefix. LavinMQ generates a shared replication secret under `{etcd_prefix}/clustering_secret`. Builtin election and password settings are ignored.

## Checking cluster status

With the builtin backend, run `lavinmqctl cluster_status` on the node you want to inspect.

- **Local control socket (default)**. A follower reports its own view (`"local": true`), including its role, term, leader, committed membership and ISR. It clears the leader after one election timeout without contact.
- **Management HTTP**. With `--host` or `--uri`, followers forward `GET /api/cluster` to the leader. Only the leader reports replication progress for each member, also available on its control socket.

Each member has a `connected` field: whether it's connected to the answering node and, on the leader, has answered within the election timeout. A member that goes down while the cluster is idle stays `in_isr` and `caught_up` until the next write. Before restarting a node, check on the leader that every other member is `connected`, `in_isr` and `caught_up`.

Every Raft node exposes [election metrics](monitoring.md#clustering) even without a leader. Check `clustering.backend` in `GET /api/overview` or the `clustering_backend` label on `lavinmq_identity_info` to identify the backend. With etcd, `lavinmqctl cluster_status` lists followers using `/api/nodes`.

## Replication

A follower compares file checksums with the leader and requests missing or changed files. The leader queues changes during this bulk sync, then streams appends, deletes and rewrites using LZ4 compression. Replication covers definitions, message segments, acknowledgment files and other persistent vhost data.

A follower joins the in-sync replica set (ISR) once it catches up. A caught-up follower that disconnects stays eligible until the next replicated write. The leader removes followers that miss its acknowledgment deadline.

### Replication durability

Before sending an AMQP publisher confirm or MQTT QoS 1 PUBACK, the leader waits for every in-sync follower to synchronize the affected files and acknowledge the write. If a follower drops out, the leader must commit its removal from the ISR before confirming.

Transaction commits require a whole-filesystem sync. Followers also use one when the file count exceeds their `[main]` setting `syncfs_threshold` (default `64`).

Each node controls its own disk synchronization. Setting `sync = false` in `[main]` or passing `--no-sync` means that node's acknowledgments no longer guarantee disk durability. See [Publisher confirms](publisher-confirms.md#durability-and-synchronization).

### Upgrading to segment format 5

LavinMQ versions with [segment format 5](storage.md#upgrading-from-an-older-segment-format) write message segments that older versions can't read. Upgrade the followers first, one at a time, and wait until each is back in sync. Upgrade the leader last. Once an upgraded node has been the leader, a node with an older version can replicate from it, but refuses to start as leader. Don't leave the cluster with mixed versions.

## Failover

With the builtin backend, a leader that steps down disconnects followers to stop confirms, disconnects clients and continues as a follower. If stopping the broker fails or takes more than 60 seconds, the node exits with code 3. Clients should reconnect after a leadership change.

### Builtin elections

The leader sends heartbeats every `heartbeat_interval` (default 250 ms, at most half the election timeout). After `election_timeout` (default 1500 ms) without a heartbeat, voters start an election. A leader that loses contact with a majority for that long steps down. Nodes must also authenticate each other's connections within an election timeout (at least one second), so raise it above the round-trip time between nodes for slow links. LavinMQ warns about an election timeout below 500 ms, where short stalls such as a slow fsync can start elections, or above 30 s, since a failover takes at least that long.

Candidates start their election timeout after saving their own vote. Voters reset theirs after saving a vote for a candidate.

A voter only backs an ISR voter whose coordination log is at least as recent as its own. Without a majority or an eligible candidate, the cluster waits. The new leader starts with only itself in the ISR and adds followers as they synchronize. On graceful shutdown the leader attempts to hand over to an in-sync voter.

### etcd elections

The leader renews its lease every third of `etcd_lease_ttl` (default TTL 10 seconds). After a crash, the lease typically expires in two thirds to one full TTL. The first ISR member to win the election takes over. A winner that has since left the ISR releases its lease and exits.

Allow more than etcd's election time for each renewal interval. LavinMQ retries transient errors, but a long pause can cost the leader its lease. A node that loses its lease or whose ISR updates etcd rejects exits with code 3 so a supervisor restarts it. Configure multiple endpoints because a node that cannot connect to any endpoint exits immediately.

### Leader election hooks

Run shell commands when leadership changes.

```ini
[clustering]
on_leader_elected = /usr/local/bin/update-dns.sh
on_leader_lost = /usr/local/bin/drain-connections.sh
```

## Changing the cluster membership

With the builtin backend, add nodes from the joining machine with `lavinmqctl join_cluster`. Remove members and hand over leadership with `lavinmqctl` on any member, which runs the command on the leader, or through `/api/cluster`. Change one member at a time; a concurrent change returns `409`.

To remove a member by its address or node ID:

```sh
lavinmqctl remove_cluster_member node2.example.com:5679
```

Removing a member also removes it from the ISR and disconnects replication. Transfer leadership before removing the leader. A voter can't be removed while the voters left wouldn't have a majority that answers the leader, because the cluster then couldn't commit the removal or elect a leader; bring the other voters back first.

### Transferring leadership

```sh
lavinmqctl transfer_leadership --target=node2.example.com:5679
```

Choose a caught-up, responsive ISR voter or omit `--target` to let the leader choose. If it fails to take over within two election timeouts, the old leader resumes serving. HTTP `202` means the transfer was accepted; poll `GET /api/cluster` to confirm the new leader.

### Relocating a replica

1. Start the replacement with the same cluster password and [join it](#forming-a-cluster) as a voter.
2. If the old node leads, [transfer leadership](#transferring-leadership) to the replacement.
3. On any member, run `lavinmqctl remove_cluster_member <old-node>`. Stop the old node and clear its data directory before reusing it.

To change a node's cluster address when you cannot keep a stable hostname, use the same procedure to add the node at its new address and remove the old one.

## Recovery

**Never run two copies of a data directory at once.** Both have the same clustering ID and may be mistaken for a single node that moved.

If a node loses its data or you restore a backup, remove its identity file before restarting it so stale data cannot inherit ISR membership. For etcd this is `.clustering_id`. For the builtin backend it is `.raft_state`, which also records past votes. If that file is lost or removed, remove the old ID from the cluster and [join the node again](#forming-a-cluster).

### Recovering when no ISR member can come back

Use this procedure only if all ISR members are permanently lost. **You may lose confirmed messages.**

1. Run `lavinmqctl cluster_status` locally on each survivor and choose the node with the most recent data.
2. Stop all survivors and isolate lost nodes so they cannot return with old state.
3. Back up the surviving data directories. Keep the chosen broker data, moving `.raft_state` and any old `.clustering_id` out of its directory.
4. Start only the chosen node with `backend = builtin` and run `lavinmqctl bootstrap_cluster --use-existing-data`.
5. Start the other nodes with empty data directories and [join them](#forming-a-cluster).

## Migrating from etcd to the builtin backend

Plan for downtime while the leader restarts. Failover is unavailable until another in-sync voter is promoted.

1. Stop all followers, then the leader, so the former leader holds the latest data.
2. Set `backend = builtin` and the same shared password on all nodes. Ensure every node can reach every other node on its cluster port.
3. Start the former leader and run `lavinmqctl bootstrap_cluster --use-existing-data`. LavinMQ does not check the etcd ISR, so make sure this is the node that led last.
4. Once the former leader serves clients, start and [join each follower](#forming-a-cluster) in turn with `lavinmqctl join_cluster <former-leader-address>`. Joining replaces the follower's local data. Wait for promotion before joining the next follower.
5. Delete or retire the old etcd ISR key (for example `etcdctl put lavinmq/isr "migrated"`) so nodes accidentally started with the etcd backend cannot trust stale ISR data, then remove the etcd settings.

To roll back to etcd, follow these steps in order.

1. Stop followers first and the leader last.
2. Delete the migration marker (`etcdctl del lavinmq/isr` with the default prefix).
3. Restore the etcd settings and set `backend = etcd` on every node. Delete each node's `.raft_state` to prevent reuse of stale coordination logs.
4. Start the former leader and wait for its election before starting followers.

## Clustering proxy

Nodes keep client ports bound across leadership changes. Followers forward AMQP, MQTT, management HTTP and WebSocket connections to the leader. During elections and broker startup, connections can wait in the listen backlog. A follower closes the connections it forwarded to the old leader when it becomes leader or learns of another leader, so clients reconnect. The leader doesn't count forwarded connections as loopback, so with `default_user_only_loopback` (the default) the default user can't log in through a follower.

### Ports and TLS

Followers use the leader's advertised ports, falling back to their own port numbers for protocols the leader omits. For NAT or container mappings, override the reachable ports in `advertised_uri` using `amqp`, `amqps`, `mqtt`, `mqtts`, `http` or `https`.

```ini
[clustering]
advertised_uri = tcp://node1.example.com:5679?amqp=30672&https=30671
```

Followers normally terminate TLS with their own certificates and forward plaintext to the leader. If the plain port is disabled, they pass TLS through and the leader's certificate must cover the follower's hostname. Protocol Unix sockets configured with `unix_path` forward to TCP in plaintext. The local control socket is separate.

### PROXY protocol

For AMQP and MQTT, followers preserve client addresses with PROXY v1, or v2 with TLS details when terminating TLS. For TLS passthrough the header precedes the handshake. HTTP and HTTPS receive no PROXY header.

The leader accepts these headers from authenticated replication peers, so a follower forwards new connections only while its replication connection to the leader is authenticated. Until then, for example while a new leader starts, connections wait in the listen backlog. If they keep waiting, check the follower's log for replication errors such as a password mismatch or an unreachable cluster port.

For a load balancer, enable `tcp_proxy_protocol` and list it in `proxy_protocol_trusted_sources`. Send its header before TLS. The follower rejects untrusted headers and forwards a single trusted header, replacing SSL details when terminating TLS. For v2 `LOCAL`, it reports the load balancer's address.

## Security

Keep replication, coordination and forwarded traffic on a trusted network. **Clustering traffic is unencrypted.**

Use a unique password per cluster and restrict access to the cluster port to trusted nodes. The password lets a node request its own membership and promotion, and lets members remove members and transfer leadership for `lavinmqctl`. The leader only takes these commands from a member at its registered address, but clustering IDs are not secret, so anyone with the password can send them. Removing a node does not revoke its knowledge of the password.

The builtin backend uses mutual HMAC-SHA256 challenges for coordination and replication. Replication protocol v3 keeps the password off the wire. Only etcd clusters allow fallback to older peers during rolling upgrades. Versions 1 and 2 send the secret in plaintext, and version 1 synchronizes the whole filesystem before each acknowledgment.
