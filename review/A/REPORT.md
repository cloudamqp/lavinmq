# Workstream A: single node and client-listener behaviour (#2777)

Branch under test: `raft-election` @ 4297c7e (`2.12.0-238-g4297c7e`), compared with the `v2.12.0` tag. Both release builds, Crystal 1.22.3.
Everything ran on one host, with nodes on loopback 127.0.0.1/2/3. nginx 1.24 (stream module) terminated TLS. **etcd is 3.4.30**, the version installed here: downloading 3.5 was blocked in this sandbox.
Client source addresses 127.0.0.96 to 127.0.0.98 make the real client IP recognisable.

All scripts are in this directory and the harness is `cluster.sh`. Durability is checked with `msgcheck.cr`, which publishes with confirms, records every confirmed body, then consumes everything and diffs.

## Summary

| Scenario | Result | Evidence |
|---|---|---|
| A1 standalone startup, large data dir | PASS, **behaviour change** | 65k durable queues + 6M msgs, ~9.5 s load. v2.12.0 refuses AMQP/HTTP/unix until it serves. raft-election accepts TCP from bind (t≈0); the AMQP handshake and HTTP hang until it serves. sd_notify READY at serve time in both |
| A1b SIGTERM during load | PASS, **behaviour change** | v2.12.0 exits in 0.05–0.13 s. raft-election closes its listeners at once but finishes loading, sends READY=1 *after* STOPPING=1, and exits 6–10 s later |
| A2 PROXY trust | PASS, change only for a non-default config | Only differs with `tcp_proxy_protocol=true` + a non-empty `proxy_protocol_trusted_sources` + an unlisted sender: v2.12.0 ignores the header, raft-election closes the connection. Default (empty list = trust all): no change. Unix sockets always parse and trust PROXY, the same in both |
| A3 nginx → unix socket (a) standalone (b) 1-node etcd (c) 3-node etcd via follower (d) 3-node raft via follower | PASS | Leader `/api/connections` shows the real client IP for AMQP and MQTT through every node. Failover: etcd, every node accepts again 1.6 s after stop. raft, 0 failures via the new leader, ~1.1 s of immediate closes via the other follower. transfer_leadership: ~1 s of immediate closes. `ssl=false` through nginx in both versions |
| A3 mixed versions (own TLS ports, both directions) | PASS | v2.12.0 leader + raft-election follower and the reverse: real IP and `ssl=true` correct for AMQPS/MQTTS/plain via every node. Replication falls back v3→v2 |
| Rolling upgrade 3-node etcd v2.12.0→raft-election (CloudAMQP order) | PASS | 0 of 380,600 confirmed lost, 0 dup. ~1–2 s of immediate closes per node restart. **3 leader changes** (list order always hits the current leader) |
| A4 upgrade → downgrade, standalone and 1-node etcd | PASS | Definitions, queue counts and data-dir file list identical at each step. No new files. 24000/24000 confirmed, MQTT session + retained message survive, 0 ERROR on v2.12.0 after downgrade |
| A5 1-node etcd lease loss / demotion | PASS, improvement | etcd hung 20 s or the node paused 15 s: v2.12.0 exits rc=3. raft-election demotes in-process and serves again, 0 failed connects. etcd killed 5/20 s: identical in both (rc=5 restart loop + 12 s lease wait). 0 confirmed lost in all runs |
| A6 HTTP keep-alive / metrics | PASS, plus 1 raft finding | Idle keep-alive closed at +0.11 s on shutdown (same as v2.12.0) and immediately at a leader change. Metrics answer 200 on followers, during load and without a leader |

## Findings (ranked)

### 1. should-fix (raft): a node left without quorum keeps a dead leader forever. The metric lies and clients are forwarded into a void
- **What**: SIGKILL the leader and one follower of a 3-node raft cluster at once (3 of 3 runs). The survivor keeps reporting the dead leader indefinitely:
  - `cluster_status`: `Leader: 127.0.0.2:5680 (term 1, last heard from 20.4s ago)`
  - `raft_has_leader 1`. docs/monitoring.md says to alert on `raft_has_leader == 0`, which never fires for this node.
  - It keeps forwarding client connections (AMQP, MQTT, HTTP) to the dead leader, so they fail immediately (`curl` 000 in 0.3 ms, AMQP ECONNRESET). Logs show `WARN lmq.listeners Forwarding a HTTP connection to 127.0.0.2: ... Connection refused`.
  - docs/clustering.md says a node that doesn't know the leader holds connections in the backlog.
  - With SIGTERM instead, the graceful handover makes the survivor briefly leader. It then steps down and correctly reports `Leader: none` and `raft_has_leader 0`, and clients wait.
- **Cause**: on election timeout a follower only starts a pre-vote (`src/lavinmq/clustering/raft/core.cr:573-578`, `start_pre_vote` at :918). `@leader` is cleared only in `start_election` (:938), which needs a pre-vote quorum. A minority node therefore never forgets the leader.
- **Repro**: `review/A/repro_stale_leader.sh bin/lavinmq KILL` (the TERM variant shows the correct behaviour).
- **Impact**: a minority or partitioned node is invisible to the documented alert. Clients and LBs pointed at it get fast resets instead of waiting. `lavinmqctl cluster_status` misleads during an incident.

### 2. note / behaviour change (#2777): standalone ports accept during startup instead of refusing
- v2.12.0: `ECONNREFUSED` (TCP) / `ENOENT` (unix) until it serves.
- raft-election: the listeners are bound and listening at process start (`launcher.cr` `run` → `ClientListeners#bind`, Crystal `TCPServer.new` listens), so:
  - TCP connect succeeds.
  - The AMQP `Connection.Start` and HTTP responses hang until it serves, then succeed.
  - TCP health checks, LB TCP probes and k8s `tcpSocket` probes report healthy during the load.
  - Clients now hit their handshake timeout instead of failing fast.
  - nginx (CloudAMQP) connects to amqp.sock and waits instead of closing at once.
- **Backlog** is Crystal's `Socket::SOMAXCONN = 128` (kernel somaxconn 4096), and the unix one is 128. With 600 TCP + 300 unix connections during a load:
  - 130 TCP and 129 unix were served once it served.
  - 470 TCP connects timed out after 10 s (SYN drops).
  - 171 unix connects failed immediately with EAGAIN.
  - After a restart of a busy node, more than 128 reconnecting clients per listener see this.
- Not a defect (documented in clustering.md), but release notes should mention it for health-check owners. sd_notify READY timing is unchanged. `lavinmqctl status` now answers rc=2 "This node is starting" (before: rc=1 socket not found).

### 3. note (#2777/#2776): SIGTERM during a long startup waits for the load to finish
- raft-election, SIGTERM at 3 s of a ~9.5 s load:
  - Listeners close at once (clients refused, good).
  - The broker keeps loading, logs `Finished startup`, sends `READY=1` after `STOPPING=1`, and exits rc=0 9.4 s after the signal.
- v2.12.0 exits in ~0.05 s.
- With large data dirs (minutes of load) a `systemctl restart` during startup takes as long as the load. `extras/lavinmq.service` has no `TimeoutStopSec`, so systemd's 90 s default can SIGKILL it.
- The cause is the intentional design in `launcher.cr` `start` (a `#stop` "leaves the broker to this startup").
- Log: `logs/a1_sigterm_during_load_raft.txt`.

### 4. note (pre-existing, also v2.12.0): a non-socket exception kills the accept loop permanently
- At `vm.max_map_count` exhaustion (65k queues with the default 65530), `spawn` raises `RuntimeError: Cannot allocate new fiber stack`.
- `AcceptLoop.each` (`src/lavinmq/accept_loop.cr`) rescues only `Socket::Error`, so the listener fiber dies (`Unhandled exception in spawn(name: AMQP listener …)`).
- The port stays bound and every later client hangs forever.
- Reproduced on both versions. Raising `max_map_count` avoids it.

### 5. note (behaviour change, intended): untrusted PROXY header now closes the connection
- Only with `tcp_proxy_protocol=true` and a non-empty `proxy_protocol_trusted_sources` that doesn't list the sender. AMQP, MQTT and AMQPS (before TLS) are all closed. v2.12.0 logged "ignoring header" and served the connection with the socket address.
- Defaults are unaffected: an empty list trusts all, `tcp_proxy_protocol` defaults to false, and unix sockets always parse PROXY and never check trust (same in both).
- There is no `unix_proxy_protocol` option in either version.
- Full table: `logs/a2_proxy_raft_vs_v2.12.0.txt`.

### 6. note (pre-existing): the TLS flag is lost behind nginx
- nginx `proxy_protocol on` sends v1, so connections show `ssl=false` in `/api/connections` in both versions (standalone and cluster).
- LavinMQ's own TLS ports, including follower TLS termination towards both v2.12.0 and raft-election leaders, report `ssl=true` correctly.

### 7. note: `transfer_leadership --target 127.0.0.1` returns 409 "127.0.0.1 is not a member"
- The port is needed (`127.0.0.1:5680`), although `seeds` and `add_cluster_member` default it to 5680.
- `Raft::Node#resolve`, `src/lavinmq/clustering/raft/node.cr:17`.

### 8. note (CloudAMQP ops): a rolling upgrade in list order fails over at every step on etcd
- etcd elects the longest-waiting candidate, so after node01 (leader) restarts node02 leads, then node02 is restarted, and so on: 3 leader changes per 3-node rolling upgrade.
- Each change cost ~1–2 s of immediate connection closes via every node, with 0 messages lost.
- A leader-aware order (leader last, or transfer first) would need one change.

### 9. note (pre-existing): etcd restart on a 1-node plan
- Restarting etcd for 5 s restarts LavinMQ (rc=5 "No etcd endpoint responded"), and the next start then waits 12 s for its own old lease ("Cluster ID … already leased"): ~17 s of downtime.
- Identical on v2.12.0.
- Deleting `lavinmq/leader/*` on a 1-node cluster has no effect in either version, and the key is never recreated.

## Scenario details

**A1** (`startup_probe.py`, `backlog_probe.py`; timelines in `logs/`): 65,378 durable queues + 6,000,006 persistent 64 B messages, 1.3 GB.
- raft-election: bound at +0.0 s, TCP-ok/handshake-hang from then on, READY at 9.71 s, handshake-ok at 9.94 s.
- v2.12.0: refused until 8.92 s, READY at 8.92 s.
- The metrics port answered 200 throughout in both.
- HTTP `/api/whoami` hung (raft-election) or was refused (v2.12.0).

**A3** (`cluster.sh nginx`, `a3_check.py`, `conn_loop.py`): nginx `listen 127.0.0.N:5671 ssl → unix:nodeN/amqp.sock`, `8883 → mqtt.sock`, `proxy_protocol on`. The node TLS ports are disabled, as on CloudAMQP.
- Raft failover, stop leader: 0 failed connects via the new leader. Via the other follower, 10 attempts (100 ms apart) were closed immediately until its replication re-authenticated: the leader logs `Unexpected protocol "PROXY TC"` (documented).
- Connections held at a leader change are all closed and then reconnect fine.

**A4** (`a4_state.sh`, `msgcheck`):
- Seeded vhost v2, user, policy, topic exchange + binding, priority queue, 5 classic queues, a stream, an MQTT clean_session=0 session with a subscription, and a retained message.
- 12k msgs published on v2.12.0, 12k more on raft-election.
- After the downgrade: session_present=1, the retained message was delivered, and 24000/24000 confirmed came back.
- etcd keys keep the same shape: `isr`, `leader/<id>`, `clustering_secret`.

**A5** (`a5.sh` with a Restart=on-failure/RestartSec=5 emulation, `a5_pause.sh`, `a5_delkey.sh`): publishers with confirms on 2 queues plus a connect loop via nginx.
- etcd hung 20 s:
  - v2.12.0: `FATAL Lease expired` exit 3, 110 failed connects.
  - raft-election: `Lost leadership, continuing as a follower`, 0 failed connects, max wait 11.3 s.
- Node paused 15 s:
  - v2.12.0: exit 3.
  - raft-election: in-process demotion and re-election, 0 failed connects.

**Rolling** (`rolling.sh`): each step waits for `lavinmq/isr` to hold 3 members, then TERMs node N and starts the new binary.
- Connect loops through nginx: 12–22 failures per node out of ~1000.
- Confirming publishers through each node's plain port: 4–6 failed batches each, 0 confirmed missing.

## Not tested / limits
- etcd 3.5: 3.4.30 was used (download blocked).
- Real VMs/IPv6/`bind = ::`: everything is on loopback aliases, so each node binds its own 127.0.0.N, not `::`.
- No systemd here: sd_notify was captured on a NOTIFY_SOCKET and the restart policy was emulated in a shell loop.
- Node replacement by rsync and a 5-node cluster: not in this workstream.
- Real client libraries (pika/Java) could not be installed. Raw-protocol clients were used, so client-side handshake-timeout behaviour is inferred, not observed.
