# Workstream D: raft membership operations, scaling, operator visibility

Branch under test: `raft-election` @ 4297c7e (LavinMQ 2.12.0, release build, Crystal 1.22.3).
Report branch: `review-d-raft-membership`.

## Setup

- Nodes on one host: node N on 127.0.0.N (moved nodes on 127.0.0.1N), own data dir, control
  socket, `[clustering] bind = 127.0.0.N`, port 5679, raft port 5680, `password = s3cr3t`
  (`tools/node.sh`, `tools/lib.sh`).
- Load: `tools/loadgen.cr`, persistent messages to a durable queue, batches of 20 with
  `wait_for_confirms`, every confirmed id flushed to a file. It rotates through all node URIs on
  error. "gap" = the longest time between two confirmed batches, so it covers both downtime and
  client reconnect time. After each scenario the queue is drained and diffed against the
  confirmed ids (`tools/diff.sh`).
- The `guest` user is loopback-only. Connections that a follower forwards count as proxied and
  are refused for `guest` (`connection_info.cr:25`). This is intended, and the load generator
  just moves on to the next URI. It does not affect the results.
- etcd 3.4.30 (single member) was used only for D6.

## Results

| # | Scenario | Result | Evidence |
|---|---|---|---|
| D1 p1 | standalone (data) -> restart with clustering, seeds=self; start 2,3 with seeds=node1; add, wait in_isr, promote | PASS | 3.45 s gap (stop ~1.2 s + self-election ~2.2 s). 532,840 confirmed, 0 missing, 0 duplicates. ISR 1.2 s after add. |
| D1 p2 | standalone -> restart with seeds=all three before 2,3 exist | PASS (data) / downtime unbounded | node1 is down until every seed is up: 23.7 s, which was exactly how long I waited before starting 2,3. It then leads (only node with data), and 2,3 join as voters with no add needed. 60,720 confirmed, 0 missing. |
| D2 | 3 -> 1, safe sequence, node 3 leader | PASS | `transfer_leadership --target n1`, remove n3, stop n3, remove n2, stop n2: max gap 0.41 s. 93,620 confirmed, 0 missing. Removing the leader gives 409 as documented. |
| D2b | 3 -> 1 by deleting VMs without remove | FAIL (availability, as designed) | kill n3 (leader): 2.61 s failover. kill n2: n1 has no quorum and is down indefinitely. `remove_cluster_member` can't run (no leader). Recovery: stop n1, seeds=self, delete `.raft_state`, start. Total gap 21.5 s. 51,460 confirmed, 0 missing. |
| D3 | 3 -> 5 -> 3 under load | PASS | n4 and n5 in the ISR 1.2 s after add, no gap. With 5 nodes, killing 2 (incl. the leader) gave a 2.62 s failover. Shrinking back with no gap > 1 s. 129,540 confirmed, 0 missing. |
| D4a | n1 seeds=self, data dir + `.raft_state` lost **while n2,n3 are down** | **FAIL: confirmed messages lost** | n1 elects itself in ~2 s as a new one-node cluster and confirms 25,420 messages. When n2,n3 come back (term 10 > 1) n1 follows them. Its log is replaced ("Node <newid> was removed from the cluster") and it is refused as a non-member. All 25,420 confirmed messages are missing from the cluster. |
| D4b | same, but n2,n3 up, same IP | no split brain (timing) | Fresh n1 got the leader's AppendEntries 66 ms after start, before its 1.5 s election timeout, and followed it as a non-member. |
| D4c | same, but rebuilt n1 gets a new IP, others up | **FAIL: two leaders** | n1 at 127.0.0.21 is leader of its own cluster while n2 leads the old one. Both serve clients. |
| D4d | data dir lost, seeds = all members | PASS | n1 waits ("waiting for every seed to be identified"), 0 confirms. Rejoined with remove old id + add + promote. |
| D5a | one follower restarted with new advertised_uri | PASS | "Node X moved from .2 to .12", voter again after 4.5 s. No gap. 40,920 confirmed, 0 missing. |
| D5b | 2 of 3 (incl. leader) move at once, seeds = new addresses | PASS | Leader 4.7 s after the moved nodes started (docs: ~6 s). 7,260 confirmed, 0 missing. |
| D6 | operator visibility | gaps | See below. |
| D7 | config validation | mostly PASS, gaps | See `d7-validation.txt` and below. IPv6 / `bind = ::` BLOCKED: no IPv6 in the container (`Address family not supported`). A 3-node cluster with `bind = 0.0.0.0` and per-node ports works. |

Joining: nodes started with `seeds = <existing member>` do **not** join by themselves. They need
`add_cluster_member`. The exception is D1 p2, where all nodes are seeds of a cluster that has no
first leader yet.

## Findings (ranked)

1. **blocker (doc/guidance) / should-fix (code) — seeds=self split brain and confirmed-message
   loss (D4a, D4c).** The docs say "a single node cluster lists only its own address", and D1
   path 1 leaves node1 with `seeds = itself`. If that node later starts with no `.raft_state`
   (VM rebuilt, disk replaced), it forms a new cluster at once, without waiting for anything
   (`core.cr:915` `@seed_addresses.empty?`), serves and confirms. If it is reachable from the
   old cluster, it is later absorbed and the data it confirmed is stranded on its disk.
   Repro: `repro-d4-seeds-self-split-brain.sh`.
   Proposals:
   - (a) At startup, and when the membership has more than one voter while `seeds` holds only
     this node, log a WARN like "seeds lists only this node; if it loses its raft state it will
     form a new cluster. Set seeds to all members." Fits in `log_seeds_if_different`
     (`node.cr:681`).
   - (b) Document: after growing, set `seeds` on every node to the full membership, including
     node1.
   - (c) Consider a cluster id in raft messages, so a node never follows a leader from a
     different cluster. Today any leader with the password is followed and replaces the node's
     log.
2. **should-fix — `promote_cluster_member` / `remove_cluster_member <ip>` without `:5680` returns
   404 "not a member".** `add_cluster_member <ip>` accepts the address without the port and
   defaults it (`http/controller/cluster.cr:31`), but `Status#resolve` (`raft/node.cr:17`)
   compares the raw string. Transfer `--target` uses the same resolve.
3. **should-fix — on quorum loss, publishers are closed with `INTERNAL_ERROR 541 "Unexpected
   error, please report"`** and an ERROR log. `StaleLeadership` "Replication is fenced"
   (`clustering/server.cr:517`) reaches the generic rescue at `amqp/client.cr:218`. It should
   be `CONNECTION_FORCED`, like a transfer.
4. **should-fix (automation UX) — membership commands only work on the leader's control
   socket.** On a follower every `add/promote/remove/transfer` returns rc=2 "This node is a
   follower and does not handle lavinmqctl commands ... use the --host option" (`--host` is
   deprecated). CloudAMQP scripts must find the leader first, e.g. via `cluster_status` or
   `/api/cluster`, which followers proxy.
5. **should-fix — misleading logs on joiners and at bootstrap.** These are seen on every new
   cluster bootstrap (D1 p2) and on every node waiting for `add_cluster_member`:
   - WARN "No leader for 4.5s: counting voters at other addresses than the cluster membership
     lists ..." (`node.cr:628`)
   - "No first leader yet: waiting to hear from every seed"

   A joiner's `cluster_status` shows itself as `voter`. Its client ports accept TCP and then
   hang (listen backlog) until it is added. Suggest: "not a member of the cluster at <seed>;
   add it with lavinmqctl add_cluster_member <addr> on the leader".
6. **should-fix — the backend in effect is not visible (D6).**
   - No startup line names the backend. An etcd node restart logs nothing etcd-specific.
   - `/api/overview` and `/api/nodes` are identical for standalone, etcd and raft.
   - The only discriminators: `/api/cluster` (404 standalone / 400 etcd / 200 raft), the
     `lavinmqctl cluster_status` format, and `lavinmq_raft_*` metrics (raft only). Standalone
     and a lone etcd leader look the same in metrics.

   Minimal additions:
   - (a) In `Runner.create` (`clustering/runner.cr:15`) log `Clustering backend: raft (seeds
     a,b,c, raft port 5680)` / `etcd (endpoints …, prefix lavinmq)`. In the launcher, log
     `Clustering: disabled`.
   - (b) Label `clustering_backend="none|etcd|raft"` on `lavinmq_identity_info`
     (`http/controller/prometheus.cr:349`).
   - (c) `clustering: {enabled, backend, leader}` in `/api/overview`
     (`http/controller/main.cr:93`).
   - (d) Print `backend: etcd` in the legacy `cluster_status` output.

   Also, ISR is logged as decimal ids (`clustering/server.cr:506`) while everything else uses
   base36.
7. **note — partial seeds form a smaller cluster silently.** Seeds `a,b` on a and b, `a,b,c` on c:
   a and b form a 2-voter cluster (no fault tolerance) and c waits forever. Suggest a WARN when
   a cluster is formed with an even number of voters, or with fewer than the seeds of any node
   that contacts it.
8. **note — config bounds (D7).**
   - `election_timeout = 10` / `heartbeat_interval = 5` and `election_timeout = 600000` are
     accepted. Suggest warnings outside roughly 500 ms–30 s.
   - `raft_port = 0` is accepted: the node advertises `:0` and elects itself.
   - `raft_port` equal to the clustering `port` passes validation. The node elects itself,
     then exits with "Could not bind 5679".
   - `seeds = tcp://h:5680` gets the wrong message ("looks like an IPv6 address").
   - Wrong password: `add_cluster_member` answers "Couldn't reach X, start it first", while the
     logs say "Bad password". Each side logs about 1 WARN/s.
   - An empty `password_file` together with a `password` is refused, which is consistent with
     "file takes precedence".
9. **note — PROXY race on transfer.** During `transfer_leadership`, a connection forwarded by a
   follower reached the old leader, which had just become a follower. It logged
   `Unexpected protocol "PROXY TC", closing socket` and the client saw `Invalid frame type 65`.
   This is transient, and the client reconnected.

## Recommended operator guidance

- 1 -> 3 (CloudAMQP plan upgrade): use D1 path 1. Restart node1 with `seeds = node1` (3.45 s
  downtime). Start 2 and 3 with `seeds = node1`. On the leader: `add_cluster_member`, wait for
  `in_isr`, then `promote_cluster_member <ip>:5680` (include the port, finding 2). Then set
  `seeds` = all three on **every** node, node1 included (finding 1). Avoid path 2: it is down
  until 2 and 3 run.
- 3 -> 1 (downgrade): on the leader, transfer leadership to node 01 if needed, then
  `remove_cluster_member` 03, stop 03, remove 02, stop 02, and only then delete the VMs.
  Deleting 02 and 03 first loses quorum, which needs the manual `.raft_state` recovery (~20 s
  downtime plus an operator).
- Seeds should always be the full current membership. A node with seeds=all that loses
  `.raft_state` waits safely, and rejoining takes remove old id, add, promote.
- To tell the backend today: `GET /api/cluster` (404 / 400 / 200), or the presence of
  `lavinmq_raft_has_leader` in metrics.

## Not tested

- IPv6 seeds and `bind = ::`: no IPv6 in the container. Config parsing of `[::1]` works, and
  unbracketed `::1` is rejected with a clear message.
- The CloudAMQP single-node etcd -> raft path (an etcd migration): it is covered by the
  migration docs and was left to other workstreams.
- Real separate hosts and nginx unix-socket proxying.
