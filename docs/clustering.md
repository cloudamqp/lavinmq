# Clustering

LavinMQ supports multi-node clustering with leader-based replication. Leader election and the in-sync replica set (ISR) are kept by one of two backends:

- **`builtin`** (when `seeds` are set) — the nodes elect the leader themselves with a built-in [Raft](https://raft.github.io/) implementation, no external coordination service is needed. Recommended for new clusters.
- **`etcd`** (otherwise) — an external [etcd](https://etcd.io/) cluster does leader election and stores the ISR. Kept so that existing clusters keep working unchanged when upgraded; they can [migrate to the builtin backend](#migrating-from-etcd-to-the-builtin-backend) when convenient.

The backend follows from the config: setting `seeds`, which the builtin backend requires and etcd ignores, selects it. `backend = etcd` or `backend = builtin` in `[clustering]` overrides that, e.g. to keep etcd while `seeds` are already in place for a migration. A node never switches backend while it runs. The backend in effect is logged at startup (`Clustering backend: builtin`), shown as `clustering.backend` in `GET /api/overview`, and as the `clustering_backend` label of the `lavinmq_identity_info` metric.

## Architecture

- **Leader** — accepts all client connections and writes. Replicates data to followers.
- **Followers** — receive replicated data from the leader. Can be promoted to leader on failover.
- **Builtin backend** — every node takes part in leader election over the coordination port (`5680` by default). A majority of the voting members must be reachable to elect a leader and to change the ISR.
- **etcd backend** — external coordination service for leader election, ISR tracking, and the shared replication secret.

Only the leader handles client traffic. Followers maintain a synchronized copy of the data.

## Enabling Clustering

### Builtin backend

```ini
[clustering]
enabled = true
bind = 0.0.0.0
port = 5679
advertised_uri = tcp://node1.example.com:5679
seeds = node1.example.com,node2.example.com,node3.example.com
password = replace-with-your-shared-secret
```

- `seeds` are the coordination addresses to form or join a cluster with. The port defaults to `5680`; set it explicitly for a member using another port, e.g. `node1.example.com:5690`. IPv6 addresses use brackets, e.g. `[::1]` or `[::1]:5690`. The default seed port is independent of this node's `coordination_port`. When a new cluster is started, list every node: the first leader makes them its voters, so the list sets the quorum. A node joining an existing cluster only needs one member. A node can be listed under any name that reaches it, e.g. its short hostname or IP address: it recognizes itself when it connects to that seed, and doesn't count it as another voter. Once a node has the membership from the raft log, that is used, and `seeds` are only read again when starting from scratch. Three or five voters are recommended: a cluster of `N` voters keeps working with `(N - 1) / 2` of them down. `seeds` is required, so that a node left out of the config doesn't silently form a cluster of its own; a single node cluster lists only its own address.
- `advertised_uri` is the URI followers replicate from, and its host is where they forward clients to: `tcp://hostname:port` when `bind` is all interfaces (`::` or `0.0.0.0`), otherwise `tcp://bind:port`.
- Other nodes reach this node's coordination port at the host of `advertised_uri` with `coordination_port`, so nodes sharing a host each need their own `coordination_port`. Use a stable name in `advertised_uri`: if the address changes, e.g. with the hostname of a recreated container, and that happens to most nodes at once, the cluster is without a leader for a few election timeouts (see [Changing a node's address](#changing-a-nodes-address)).
- A password shared by all nodes is required. It authenticates both election traffic and followers replicating from the leader. Set `password` in `[clustering]`, `LAVINMQ_CLUSTERING_PASSWORD`, or `--clustering-password`. CLI overrides environment, which overrides the config file. The password must be nonempty and at most 255 bytes. Protect any config file or environment containing the password; command-line passwords may be visible in process listings.
- Alternatively, put the password in a file and point `password_file` at it. If both `password` and `password_file` are set, the file takes precedence. Mode `0600` is recommended; startup warns if the file is accessible by group or others, but still loads it. An unreadable or missing file still prevents startup.

  ```sh
  openssl rand -base64 32 > /etc/lavinmq/clustering_password  # copy the same file to every node
  chown lavinmq: /etc/lavinmq/clustering_password && chmod 600 /etc/lavinmq/clustering_password
  ```
- The coordination listener binds to the same address as `bind`. Since that defaults to `127.0.0.1`, set `bind` to `0.0.0.0`, `::` or an address the other nodes can reach: startup is refused when `bind` is a loopback address and a seed is on another host.
- A new cluster elects its first leader once every node in `seeds` is up, see [Forming a cluster](#forming-a-cluster).

### etcd backend

```ini
[clustering]
enabled = true
bind = 0.0.0.0
port = 5679
advertised_uri = tcp://node1.example.com:5679
etcd_endpoints = etcd1:2379,etcd2:2379,etcd3:2379
etcd_prefix = lavinmq
```

The builtin backend's options (`seeds`, `password`, `password_file`, `election_timeout`, ...) are ignored with the etcd backend.

See [Configuration](configuration.md) for all clustering options.

With either backend, every node binds the replication port (`port`), and with the builtin backend the coordination port, when it starts, and keeps them bound through leadership changes: startup fails if one of them is in use. A node accepts replication connections only while it leads, until then followers wait in the listen backlog.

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

Version 1 and 2 peers, such as 2.11.0-rc.1 nodes, remain compatible, so an etcd cluster can be upgraded one node at a time. They send the password, and version 1 connections use the previous behavior: the follower syncs the whole filesystem before each acknowledgment. The protocol version is negotiated automatically: a follower tries version 3 with each new leader, and falls back to the version an older leader answers with. With the builtin backend, where every node speaks version 3, followers never fall back, so the password is never sent.

Synchronization is enabled by default. Setting `sync=false` in `[main]` (or using `--no-sync`) on a node disables its disk synchronization; replication acknowledgments from that node then do not guarantee disk durability. The leader and each follower use their own configuration. See [Publisher Confirms](publisher-confirms.md#durability-and-synchronization) for the leader's synchronization behavior.

### What Gets Replicated

- Definitions (exchanges, queues, bindings, users, permissions, policies, parameters)
- Message data (segments, acknowledgment files)
- All persistent vhost data

### ISR (In-Sync Replicas)

The ISR set tracks which followers are fully synchronized. A follower joins the ISR after completing bulk sync and staying current. A follower that disconnects while caught up stays in the ISR until the next replicated write, so after a full cluster restart any node can become leader.

A node is identified by the clustering id in its data directory: in `.raft_state` with the builtin backend, in `.clustering_id` with etcd. If a node's data directory is lost or restored from a backup or disk snapshot, delete that file too, so the node joins as a new member instead of under an identity whose data it no longer has. With raft, remove its old id from the cluster and add it again then, see [Changing the cluster membership](#changing-the-cluster-membership).

| Config Key | Section | Default | Description |
|-----------|---------|---------|-------------|
| `max_unsynced_actions` | `[clustering]` | `8192` | **Deprecated:** still accepted but has no effect. A follower is removed from the ISR when it stops acking replicated data within the leader's ack deadline |

## Failover

### Builtin backend

If the leader stops sending heartbeats for `election_timeout` (1500 ms by default), the other nodes elect a new one. A node only votes for a candidate that is in the ISR and whose election log is at least as recent as its own, so a node lacking confirmed data can never become leader. If no ISR member is reachable, no leader is elected until one comes back.

A new leader starts with an ISR of only itself; followers are added back as they finish syncing from it.

A leader that can't reach a majority of the voters for `election_timeout` steps down, like when it loses leadership in any other way. It disconnects its followers first, so nothing more is confirmed, then stops serving clients and continues as a follower in the same process: its raft node keeps running, so it can vote and be elected again without a restart. If stopping to serve fails or takes longer than 60 seconds, the node exits (code 3) instead. A leader shutting down gracefully hands leadership over to an ISR member right away, preferably one that has caught up.

| Config Key | Section | Default | Description |
|-----------|---------|---------|-------------|
| `election_timeout` | `[clustering]` | `1500` | Milliseconds without a leader heartbeat before an election starts |
| `heartbeat_interval` | `[clustering]` | `250` | Milliseconds between leader heartbeats, at most half the election timeout |

A raft node keeps its clustering id in its election state (`.raft_state` in the data dir), not in `.clustering_id`, which only the etcd backend uses. A node that has lost `.raft_state` can't tell which terms it voted in, and voting twice in a term could elect two leaders, so it starts as a new node, with a new id. It's not a member then, and its replication is refused: remove its old id from the cluster and add it again, see [Changing the cluster membership](#changing-the-cluster-membership).

#### Forming a cluster

A node without election state (`.raft_state` in the data dir) doesn't know whether its broker data is current, e.g. when the cluster is new or was just migrated from etcd. So the first leader is agreed on by the seeds, once every node in `seeds` is up and has told the others that it has no election state either:

A data dir has broker data when it holds `schema_version`, `vhosts.json`, `users.json` or a vhost's directory. Other entries, like the `lost+found` of a newly formatted volume, don't count.

- If no node has broker data, the one with the lowest clustering id becomes leader.
- If one node has broker data, it becomes leader, and the others sync it.
- If several have broker data, and any of them was on the etcd backend (it has a `.clustering_id` file), the seeds read the etcd backend's ISR, see [Migrating from etcd to the builtin backend](#migrating-from-etcd-to-the-builtin-backend), and one of those in it becomes leader. They read it once all of them are up, and again every 5 seconds while etcd doesn't answer. If none was on etcd, there's no ISR in etcd, or none of them is in it, nothing tells whose data is current, so no node becomes leader, and they log a warning. Keep the data dir of the node to lead and empty those of the others (they sync from the leader anyway), or point `etcd_endpoints` at the old etcd cluster.

A node with election state never takes part, and while a seed is down, or has election state, no first leader is elected: the cluster may already exist. A node with an empty data dir never becomes leader while another seed has data, so replaced nodes can't outvote the one with the data and make it sync their empty state. A cluster of a single node elects itself right away.

A node tells systemd that it's ready (`Type=notify`) once it listens on the coordination port, not once the cluster has a leader, so `systemctl start lavinmq` returns on the first node of a new cluster while the other seeds are still down, and on a node that waits to be added or for a quorum. Whether it leads, follows a leader or waits for one is in its status line (`systemctl status lavinmq`) and in `cluster_status`.

Every node of a new cluster needs the same nodes in `seeds`. The seeds compare them, and while any node has others than the rest, also one that lists this node without being in its `seeds`, no first leader is elected, and they log a warning. Otherwise the nodes in the shorter list would form the cluster without the others, which would wait for a first leader forever. A node that was started after the cluster had formed can't be compared, so the members log a warning that it has them as a seed but isn't a member: add it with `add_cluster_member` (the warning is expected for a node joining that way). Until a node is in a cluster, `cluster_status` shows its role as `pending`.

`lavinmqctl cluster_status` (or `GET /api/cluster`, followers proxy it to the leader) shows the leader, the ISR and how far each member has caught up. When there's no leader, `lavinmqctl cluster_status` run on a node without `--uri` answers over that node's control socket with its own view: its role and term, the leader if it has heard from one within the election timeout, and the committed ISR and membership it has.

Every node exposes its election state as Prometheus metrics, also while there's no leader, see [clustering metrics](monitoring.md#clustering).

#### Recovering when no ISR member can come back

Only an ISR member can become leader, so if all of them are lost for good, no leader is elected. To recover from the remaining nodes, accepting that messages only the lost nodes had confirmed are gone:

1. Check each remaining node's view with `lavinmqctl cluster_status` and pick the node with the most recent data, e.g. the one that was in the ISR most recently.
2. Stop all remaining nodes.
3. Set `seeds` on each of them to only the remaining nodes. The first leader needs all of them up, see [Forming a cluster](#forming-a-cluster).
4. Delete `.raft_state` from the data dir of every remaining node, not only the chosen one: nodes with election state wouldn't vote for a node that isn't in their ISR.
5. Empty the data dirs of the others, so the chosen node is the only one with broker data. They sync the broker data from it once it leads.
6. Start them all, then add replacement nodes as described in [Relocating a replica](#relocating-a-replica).

### etcd backend

If the leader fails, etcd coordinates leader election among ISR members. A failed leader is detected when its etcd lease expires. The leader renews the lease every third of `etcd_lease_ttl` (default 10 seconds), so after a crash the lease expires between two thirds of `etcd_lease_ttl` and `etcd_lease_ttl` seconds later. A leader that pauses longer than two thirds of `etcd_lease_ttl`, for example in a long GC pause, can lose its leadership. A lease counts as lost when etcd reports it gone or when no lease keepalive has succeeded within `etcd_lease_ttl`. Transient etcd errors, for example during an etcd leader election, are retried. A keepalive held by an unresponsive etcd leader is only retried after a third of `etcd_lease_ttl`, so keep a third of `etcd_lease_ttl` above the time etcd needs to elect a new leader. A leader that loses its lease stops serving without exiting: it disconnects its followers first, so nothing more is confirmed, then its clients, and continues as a follower of the new leader in the same process. It does the same, and revokes its lease so another node can lead, if etcd rejects its ISR writes while its lease is still alive, for example after its election key was deleted, as nothing can be confirmed then. It exits with code 3 instead if stopping to serve fails or takes longer than 60 seconds, if leadership is lost while it loads the broker, or if leadership is lost later in its startup and the startup doesn't stop within 60 seconds. A node that loses its lease while it isn't leading, as a follower or while it campaigns, exits and rejoins as a follower after the restart. A node that can't connect to any of its etcd endpoints exits at once, so with only the local etcd member as endpoint, a restart of that member restarts LavinMQ too. The first ISR member to successfully campaign becomes the new leader. A node that wins the election while no longer in the ISR (its candidacy was queued before it fell out of sync) steps down immediately: it releases its lease and exits so an in-sync candidate can win, and rejoins as a follower after re-syncing.

### Migrating from etcd to the builtin backend

The migration needs a short downtime: a cluster can't serve with both backends, so it's down from when the leader stops until the builtin backend has elected its first leader.

1. Stop all nodes, the followers first and the leader last, so the etcd ISR lists only the node with the most recent data.
2. Add `seeds` (every node, which selects the builtin backend) and `password` (or `password_file`) to every node's config and open the coordination port between the nodes. Keep `etcd_endpoints` and `etcd_prefix` on every node, and etcd running, until the cluster has elected its first leader.
3. Start all nodes. Once all of them are up the seeds read `{etcd_prefix}/isr` from etcd, and a node in it becomes the first leader, see [Forming a cluster](#forming-a-cluster). The others sync from it.
4. Remove `etcd_endpoints` and `etcd_prefix`, the builtin backend doesn't use them once it has a leader.

The first leader replaces `{etcd_prefix}/isr` with a marker, as the ISR in etcd is stale from then on. A node started with the etcd backend refuses to start while the marker is there, also on 2.11 and 2.12, instead of trusting that ISR and losing messages confirmed after the migration. While etcd doesn't answer, the leader retries every 5 seconds and logs a warning once.

The followers can also be switched one at a time, each restarted with the builtin backend's config, and the leader last. They wait for the first leader without replicating, so until the leader is switched it's the only node with the latest data, and there's no failover. The downtime is the same: the leader's restart.

Without etcd, empty the data dirs of all nodes but the former leader before starting them. Until the other nodes have synced, the first leader is the only one that can lead, so if it goes down the cluster waits for it to come back.

To roll back to etcd, stop all nodes the same way, followers first and the leader last. Delete the marker in `{etcd_prefix}/isr` (`etcdctl del lavinmq/isr`). Remove `seeds`, or set `backend = etcd`, on every node and delete `.raft_state` from the data dirs: the etcd backend refuses to start with a `.raft_state` that has a coordination log, as a later migration back would trust the ISR in that log, which is stale once the etcd backend has served. Then start the former leader first, and the other nodes once it has been elected.

### Changing the cluster membership

With the builtin backend the membership is kept in the coordination log, so nodes are added, promoted and removed at runtime with the operations below. Editing `seeds` doesn't change the membership: they're only used to start a new cluster and to let a joining node find it. If they differ from the committed membership, the node logs that it uses the membership.

Changes are made one server at a time and only on the leader, and the leader only has one uncommitted change at a time (a second one gets `409`). A node can be:

- a **learner**: it gets the coordination log and replicates broker data like a follower, so it can end up in the ISR, but it doesn't vote, count towards commit or quorum, or campaign. Adding one doesn't change the quorum.
- a **voter**: a promoted learner. It can only be promoted once it is in the ISR (has the broker data) and has caught up in the coordination log.

Nodes are identified by the clustering id in their `.raft_state`, the membership records where to reach each of them. `add_cluster_member` takes the new node's coordination address (the port defaults to 5680, as in `seeds`) and asks the node for its id, so the node must be running. The other operations take either the address or the id (as shown by `cluster_status`).

Removing a node also removes it from the ISR in the same entry, so a removed node that missed it can still never win an election. The leader can't be removed, transfer leadership first. Non-members are refused when they try to replicate broker data, and a removed node's replication connection is closed.

The operations are available in `lavinmqctl` (`cluster_status`, `add_cluster_member`, `promote_cluster_member`, `remove_cluster_member`, `transfer_leadership`) and in the HTTP API under `/api/cluster` (administrator only, see the OpenAPI docs). With the etcd backend they return `400`.

### Transferring leadership

`lavinmqctl transfer_leadership --target <address>` hands leadership to a chosen voter that is in the ISR and answering the leader (without `--target`, any such voter, preferably one that has caught up; one that's behind gets to take over once it has). The leader stops serving clients, tells the target to take over, and continues as a follower of the target in the same process. Its raft node keeps running throughout, so the new leader keeps its quorum also when only a majority of the voters is up. If the target doesn't take over within two election timeouts, the leader serves again. The HTTP request returns `202` before that, so it only means the transfer was accepted. Followers forward HTTP to the leader and a leader answers HTTP once it is serving, so `GET /api/cluster` answering with `leader` set to the target means the target leads and serves. `--wait` polls for that. Over a follower's control socket (`lavinmqctl` without `--host`), which answers with that node's own view (`"local": true`), it also waits for `leader_serving`, which is true once the follower replicates from the new leader.

### Relocating a replica

To move a replica from node A to a new node D:

1. Start D with `seeds` listing at least one existing member and the same shared password. It doesn't campaign with an empty log, as the members have election state. **Don't** list only D in `seeds`, a node that is its only seed starts a new cluster of its own.
2. `lavinmqctl add_cluster_member <D>`. D gets the coordination log and syncs the broker data. `cluster_status` shows `in_isr` for D when it is done.
3. `lavinmqctl promote_cluster_member <D>`.
4. `lavinmqctl transfer_leadership --target <D> --wait` if A is the leader. A continues as a follower.
5. `lavinmqctl remove_cluster_member <A>`, then shut A down and wipe its data dir before reusing it. A removed node logs that it isn't a member and retries once a minute until it is stopped, or right away if it's added back.

### Changing a node's address

To give a node a new address but keep its data dir, restart it with the new `advertised_uri`. When it connects from there, the leader makes it a learner at the new address and promotes it back once it has synced and caught up again. Meanwhile the cluster has one voter less: in a three node cluster the other two must both be up. A node at a new address doesn't campaign until the leader has moved it.

Moving a voter takes a majority of the voters at their old addresses, so if most of them come back at new addresses together, e.g. after changing `coordination_port` on every node or when the hostnames change and `advertised_uri` isn't set, no leader can be elected the normal way. The nodes find each other through `seeds`, so set them to the new addresses on every node first. After three election timeouts without a leader the nodes count each other's votes wherever they are and log a warning that they do. The leader elected then records the new addresses in the membership, without demoting anyone, and the normal rules apply again. Until then the cluster is unavailable, about four election timeouts (6 s by default) plus the election itself, so prefer moving one node at a time.

That shortcut trusts that a node connecting from a new address with a known clustering id is that node, moved, and not a copy of its data dir running next to the original. Never run a node and a copy of it at the same time; with a leader around the copy is refused, but without one for long enough both could be counted. If the cluster still doesn't elect a leader, for example because the nodes in the ISR are gone, see [Recovering when no ISR member can come back](#recovering-when-no-isr-member-can-come-back).

Copying a data dir to start another node also copies its clustering id. While the original is connected, the copy is refused with a log about a clustering id conflict. Delete `.raft_state` on the copy to give it an id of its own, then add it as a new node. If the original is down, the copy is taken for the node having moved, and the original is refused when it comes back.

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

With the builtin backend, nodes authenticate each other with the shared password from `password` or `password_file`: both coordination connections and followers connecting to the leader's replication port answer an HMAC-SHA256 challenge, so the password is never sent over the network. A raft follower refuses to authenticate to a leader that only speaks the older replication protocol, which sent the password in clear text.

With the etcd backend, followers authenticate to the leader the same way, using a shared secret stored in etcd. The secret is randomly generated on first cluster initialization and stored under `{etcd_prefix}/clustering_secret`.

Clustering connections aren't encrypted, so keep clustering traffic on a trusted network.
