# Workstream E: replacing a node in a raft cluster, rsync vs raft-native

Tested on `raft-election` @ `4297c7e` (release build, Crystal 1.22.3). Each node runs on its own loopback IP
(127.0.0.N) with the same ports, `[clustering] bind=127.0.0.N port=5679 advertised_uri=tcp://127.0.0.N:5679`,
`seeds` = the members, a shared password, and default `election_timeout` (1500 ms) and `heartbeat_interval` (250 ms).
The CloudAMQP nginx/unix-socket front end was not reproduced. Clients connect over TCP to one or more nodes, and
followers forward them to the leader.

Load: `bin/loadgen` (in this directory) publishes persistent 256 B messages at 500 msg/s with publisher confirms
(window 128) and records every confirmed id. It logs each gap of more than 300 ms between confirms and moves to the
next node on any connection error. After each scenario `bin/drain` consumes the queue and `verify.sh` compares the
ids: **missing** = confirmed but not delivered (data loss), **duplicates**, and **unconfirmed_present** (published
but not confirmed, which is fine). A prefill queue (`lavinmqperf`, 16 KiB persistent) sets the data size.

The setup has two limits:
- All nodes share one disk and four CPUs. Disk contention between nodes is much worse than on separate VMs.
- All loopback connections leave from source address 127.0.0.1. Partitions are therefore made with iptables
  `-m cgroup --path lmqN`: each node starts in its own cgroup v2.

Scripts: `lib.sh`, `common_setup.sh`, `e1_e2.sh`, `e3.sh`, `e4.sh`, `e5.sh`, `e5b.sh`, `e6.sh`, `e7a.sh`,
`e7bd.sh`, `e7c.sh`, `repro_bare_host.sh`, `repro_541.sh`. Per-run summaries are in `results/out_*`.

## Results per scenario

| # | Scenario | Result | Evidence |
|---|---|---|---|
| E1 | rsync-replace a **follower** at the same address (live rsync, stop, final rsync incl. `.raft_state`, start) | **PASS** | 300 MB. The node was out of the ISR for 1.4 s (stop to back in ISR). Longest confirm gap 0.41 s, when it rejoined. 8504 confirmed, 0 missing, 0 duplicates. No id-conflict logs. |
| E2 | Same, replacing the **leader** | **PASS** | A graceful stop hands leadership over (term 2 about 25 ms later). Client confirm gap 0.43 s. 8748 confirmed, 0 missing. The new leader's ISR was {itself} for 1.8 s. |
| E3 | raft-native: start D at a new address, `add_cluster_member`, wait for `in_isr`, promote, transfer if needed, remove the old node, stop it | **PASS at 1 GB / FAIL (availability) at 3 GB** | At 1 GB: add to `in_isr` took 4.2–4.5 s, 8.4 s in total with a leader transfer, and the longest client gap was 2.3 s. At 3 GB: sync took 20.7 s (shared disk) and **the leader lost leadership in 2 of 2 runs**, with an 8–11.4 s client outage. 0 missing in every run. The 5 GB run was not done (see below). |
| E3h | Hybrid: D's data dir pre-seeded by a live rsync, `.raft_state` deleted, then the E3 flow | **PASS** | At 1 GB: sync 2.6 s (4.5 s without the pre-seed), 7.1 s in total, longest gap 2.0 s (the transfer), 0 missing. |
| E4a | raft-native at the **same** address: stop the old node, `remove_cluster_member <old id>`, wipe, start the new node, add, promote | **PASS** | Works. For the whole sync there are 2 voters with a quorum of 2, so no further failure is tolerated (5.3 s at 300 MB). 0 missing. |
| E4b | New node (new id) at the same address while the old id is still a member | **PASS (refused cleanly)** | The leader refuses its replication ("not a member"), and `add_cluster_member` answers 409 "Another member has that address". The old member shows `in_isr=false` and nothing is disrupted. Removing the old id and then adding works. |
| E5 | Single-node raft replaced raft-native (add, promote, transfer, remove). Clients only know the old node. | **PASS** | 300 MB. add+sync 2.0 s, promote 0.4 s, transfer 0.3 s. Longest client gap 0.7 s (forwarded through the old node). 49027 confirmed, 0 missing. 2 voters for 3.8 s (from promote to remove). |
| E5b | Quorum exposure in that window | **as designed** | Killing the new node while it is a learner has no effect. Killing it after promote (2 voters): the leader steps down and **the cluster is down until the node is back** (10.6 s in the test, i.e. until the restart). The client got a 541 (finding 4). |
| E6 | Dead node (kill -9 and data dir wiped): remove its id, add a new node at a new address | **PASS** | Dead follower: no client gap over 0.3 s, 3 voters again after 5.0 s. Dead leader: new leader in 1.9 s, client gap 2.0 s, 3 voters again after 5.9 s. 0 missing. No etcd involved. |
| E7a | Copy of a running follower started at another address while the original runs | **PASS** | The copy is refused at the raft transport ("has clustering id X, which 127.0.0.3 is connected with, delete .raft_state …"). It never learns the leader or replicates. No leader change. |
| E7b | Original follower partitioned (packets dropped), copy at a new address, partition healed | **PASS with caveat** | The confirm gap was 3.1 s (ack timeout). After about 6 s (keepalive) the copy is accepted as "moved", becomes a learner and is promoted back. After healing, **the original and the copy take turns at the replication layer** ("Disconnecting stale follower with id …" about once a second), so the ISR entry for that id flaps until one of them stops (finding 5). 0 missing. |
| E7b' | Same with SIGSTOP instead of dropped packets | **PASS** | TCP stays up, so the copy is refused for all 30 s. On SIGCONT the original carries on. 0 missing. |
| E7d | **Leader** partitioned, a copy of it at a new address, then healed | **PASS** | There was never more than one leader. The partitioned leader stepped down within about 1.5 s (check-quorum), and a new leader took over within 0.9 s. The copy was relocated. After healing, the old leader can't get back in, never learns the leader, and **client connections to it hang** until the client times out (60 s). 0 missing. |
| E7c | **rsync hazard**: a copy of a follower taken while it runs (no final rsync after the stop) started at the same address after the original *and* the leader went down | **FAIL: confirmed messages lost** | The copy won the election in 3 of 10 runs and each time **about 1525 of about 3025 confirmed messages were lost**: the surviving in-sync node synced the copy's older segment ("Mismatching hash … 1 to sync"). Original killed with kill -9: lost in 1 of 4 runs. Original stopped gracefully: lost in 2 of 6 runs. |

## Findings (most severe first)

1. **Blocker for rsync tooling, not a product bug: a copy that isn't the final state, keeping the clustering id,
   can be elected and roll back confirmed data** (E7c, `e7c.sh`). Raft only knows ids. The copy has the same id
   and the same raft log as the original, and the original was in the ISR, because confirms and a caught-up
   follower's disconnect append no raft entry. So the copy can win a vote and the in-sync node then syncs from it.
   A graceful stop of the original doesn't help when no write follows it. It is safe only if the final rsync
   (including `.raft_state`) is taken **after the original process has stopped for good**, as in E1/E2. Anything
   else must delete `.raft_state` on the copy, which gives it a new id and makes it a learner that has to sync
   before it can be in the ISR (E3h).
   Repro: `for r in 1 2 3 4 5 6; do RUN=$r ./e7c.sh; done` (the copy wins about 1 run in 3).

2. **Should-fix: adding a learner with a few GB of data can depose the leader** (E3 at 3 GB, 2 of 2 runs, 0 of 3
   at 1 GB or less). The leader logs `No leader (term 1)` / `Lost leadership` about 1.4 s after the learner joins
   the ISR. Between the snapshots before and after the sync, `lavinmq_raft_storage_save_duration_seconds` on each
   voting follower recorded exactly one save between 1.0 and 2.0 s, at the ISR-change entry right after the
   learner had written 3 GB. My inference: a follower's raft fiber can't ack while it fsyncs, so the leader's
   check-quorum (no ack from a majority for `election_timeout`) trips. The shared disk of this setup makes it worse.
   On separate VMs the learner's writes don't hit the followers' disks, but any raft fsync over about 1.2 s on a
   majority of followers has the same effect. Client outage: 8–11.4 s (`results/out_e3f3g`, `out_e3l3g`).

3. **Should-fix, existing replication code: the leader stalls in proportion to the data size while a node joins.**
   This is not raft-specific, and it hits both methods.
   - While the leader hashes files for the joining follower's file list (`follower.cr:254`), the whole broker
     stops: no confirms, and the HTTP API times out. That took 1.0 s at 1 GB and 3.1 s at 3 GB, about 1 s per GB
     for files not in the checksum cache.
   - The second, capped `full_sync` runs under `Server@lock` (`server.cr:443-458`) and blocks replicated writes
     while the follower compares hashes: about 2.3 s at 1 GB and about 3 s at 3 GB.
   - After a failover, the followers re-authenticate one after another behind those syncs (3.1 s at 3 GB). Until
     a follower has authenticated, connections it forwards are refused (finding 6).

   **E8, at the coordinator's request: is the stall new, and how does it scale?** (`e8_stall.sh`,
   `e8_stall_etcd.sh`, `results/out_e8_*`). Setup: a single-node leader under 500 msg/s confirmed load, and a new
   node joining it. On raft-election the new node is a learner. On v2.12.0 the backend is etcd, with a 1-member
   etcd. Each cell is the longest confirm gap in the two phases: hashing, then the locked final compare.

   | Data | raft-election | v2.12.0 + etcd | Join time |
   |---|---|---|---|
   | 1 GB, 266 files | 1.0 s + 1.9 s | 0.96 s + 2.1 s | 2.7–2.8 s |
   | 5 GB, 1292 files | 5.2 s + 4.6 s (plus 0.4–0.7 s gaps during the upload) | 5.0 s + 6.2 s | 25.9–27.1 s |
   | 60 MB, 10k files (5000 queues) | 0.4 s | not run | 1.5 s |
   | 237 MB, 40k files (20000 queues) | 1.5 s + 0.9 s | not run | 5.1 s |

   **The stall was already there.** `sync_and_serve` (`full_sync`, then a capped `full_sync` under `@lock`) is the
   same code in v2.12.0, main and raft-election (`git diff v2.12.0 origin/main -- server.cr`: 6 lines, none in that
   path), and v2.12.0 measures the same or worse. It scales at about 1 s per GB in each of the two windows, plus
   about 30 µs per file. 20 GB would be about 20 s per window (extrapolated, not measured). During the stall,
   clients stay connected but get no confirms, and the HTTP API times out. With a single voter plus a learner the
   leader did **not** lose leadership even at 5 GB: finding 2 needs voting followers. An rsync pre-seed (E3h)
   shortens the transfer, but not these two windows: the leader still hashes everything, and the follower still
   compares under the lock.

4. **Should-fix: an AMQP client gets `541 INTERNAL_ERROR "Unexpected error, please report"` when the leader loses
   quorum mid-publish.** `Coordinator::StaleLeadership` ("Replication is fenced") is raised from
   `Server#update_isr` (`server.cr:517`) through `flush_isr` → `append` → `MessageStore#push` and isn't handled
   in the AMQP client. Other step-downs close with `320 CONNECTION_FORCED`. Seen in E3 (3 GB), E5b and the repro.
   Repro: `./repro_541.sh` (kill -9 both followers while publishing, deterministic).

5. **Should-fix: replication doesn't tie a follower's id to the address raft has for that member.**
   `Server#handle_socket` checks only `member?(id)`, and `add_follower` evicts any existing follower with that
   id (`server.cr:406-416`). After E7b healed, the original at the old address (refused by raft) and the relocated
   copy took turns evicting each other about once a second. The ISR entry for that id flapped (`v-`/`vI`) and
   each round started a new full sync, until the test ended (20 s). I couldn't produce a loss from it: the dirty
   ISR is flushed before the next confirm. But which process's data stands behind an ISR id is undefined while it
   lasts. Suggestion: refuse a replication follower whose id raft has at another address, or one that the raft
   transport doesn't have connected from that address.

6. **Note: forwarded clients see `Invalid frame type 65` right after a leader change.** A connection that a
   follower forwards before its replication connection to the new leader has authenticated is answered with an
   AMQP protocol header (leader log: `Unexpected protocol "PROXY TC", closing socket`), not a clean close. The
   docs say "is closed". Clients reconnect fine. This was the main part of the 2.0–2.3 s transfer gaps in E3/E3h.

7. **Should-fix (API): `promote_cluster_member`, `remove_cluster_member` and `transfer_leadership --target` don't
   accept a bare host, while `add_cluster_member` does.** `add` applies the default port 5680, but
   `Raft::Status#resolve` (`src/lavinmq/clustering/raft/node.cr:17`) compares the reference with the stored
   `host:5680` as is, so `promote 127.0.0.4` answers 404 "not a member" (transfer: 409 "not a member"). Tooling
   must pass `host:5680` or the node id. Repro: `./repro_bare_host.sh`.

8. **Note: a removed node that is still running forwards existing client connections but breaks new ones.**
   After `remove_cluster_member`, the old node kept forwarding an existing connection for 90 s, until it was
   stopped. New connections through it fail with `Invalid frame type 65`, because the leader no longer accepts
   its PROXY header. A deposed leader whose id moved (E7d) never learns the leader, so connections to it hang in
   the backlog (60 s client timeout).
   Also noise: a removed node, and nodes forming a new cluster, log "No leader for 4.5 s: counting voters at other
   addresses …".

9. **Note (by design): `guest` is refused (403) through a follower**, because forwarded connections don't count
   as loopback (`connection_info.cr:24`).

## Recommendation

| Cluster | Method | Expected client downtime | Redundancy while replacing | Risks | What CloudAMQP tooling must do |
|---|---|---|---|---|---|
| **1 node** | **raft-native** (E5) | about 0.5–1 s (one leader transfer), plus two confirm stalls while the new node syncs (E8; clients stay connected): ≤1 GB about 1 s + 2 s; 5 GB about 5 s + 5–6 s; about 1 s per GB per window. These stalls are not new: v2.12.0 + etcd is the same. Today's rsync is a full outage for the final rsync, the IP move and the start, so raft-native is better up to roughly 10–20 GB. Above that, fix finding 3 first or plan an off-peak window. | 2 voters with a quorum of 2 from promote to remove (seconds): losing either node in that window = down until it's back | If the old node dies during the window, the service is down until it's back. Large data: finding 2 can turn the sync into an 8–11 s outage. | 1. New VM D at a new IP, same version, same `password`, `seeds=<old>`, started.<br>2. `POST /api/cluster/members {"address":"D:5680"}`.<br>3. Poll `GET /api/cluster` until D has `in_isr=true` (and `caught_up`).<br>4. `POST /api/cluster/members/D:5680/promote` (retry on 409 Not caught up).<br>5. `POST /api/cluster/transfer-leadership {"target":"D:5680"}` and poll until `leader`=D (or `lavinmqctl transfer_leadership --wait`).<br>6. Move DNS/IP to D.<br>7. `DELETE /api/cluster/members/<old>:5680`.<br>8. Stop the old node and wipe it.<br>Pass `host:5680` or the node id everywhere (finding 7). |
| **3 / 5 nodes, healthy node** | **raft-native at a new address** (E3), optionally pre-seeded with rsync and `.raft_state` deleted (E3h) | follower: none beyond the join stalls (about 1–2 s per GB at the leader). Leader: one transfer, 0.6 s, plus about 2 s of forwarded-client errors (finding 6). | Never below 3 voters: the learner doesn't count until promoted. | Large data: findings 2 and 3. Consider a temporarily higher `election_timeout`, and do it off-peak until fixed. | Same steps 1–8, with `seeds` = the current members. Transfer only if the old node is the leader. Keep the "all replicas in sync" check before each step. |
| **3 / 5 nodes, keep the name/IP** | raft-native at the same address (E4a): stop the old node, remove its id, start the new one, add, promote | as above | **Reduced for the whole sync** (3 nodes: 2 voters, no failure tolerated) | Same as above, plus the window | Stop the old node, then `DELETE /api/cluster/members/<old id>`, wipe or new disk, move the IP, start, add, wait `in_isr`, promote. Adding before the removal gets 409 "Another member has that address". |
| **dead node** | remove its id, add a new one (E6) | none for a dead follower. Dead leader: failover, about 2 s. | Reduced until the new node is promoted | None found | `DELETE` the dead id (by `node_id`, the address may not resolve), then E3 steps 1–4. This replaces today's block for multi-node etcd clusters. |
| any | **rsync with the same id** (E1/E2) | about 0.4 s plus the time the node is down (stop, final rsync, IP move, start) | One node down for that time | **Data loss (E7c) if the final rsync isn't from a fully stopped original, or if the original can come back (systemd restart, a partition with the IP moved).** No benefit over raft-native for multi-node. | Only if kept: stop **and disable** the original, check that the process is gone, final `rsync --delete` including `.raft_state`, then move the IP and start. Never start the copy while the original could still run. |

**Verdict:** replace raft nodes the raft-native way (learner, sync, promote, transfer, remove) for all cluster
sizes. Use rsync only as an optional pre-seed for large data dirs, with `.raft_state` deleted on the copy (E3h).
Drop the rsync-with-same-id method: its only gain over raft-native is skipping a sync, and if the procedure slips
(E7c) it loses confirmed messages. For single-node plans, raft-native replacement brings the downtime from "the
time it takes to rsync and move the IP" down to about one leader transfer (under 1 s at ≤300 MB in E5). It does
need `seeds` and `password` on the single node first, i.e. the etcd-to-raft migration, which is a restart. Before
pushing it to large instances, findings 2 and 3 should be fixed, or worked around with a temporarily higher
`election_timeout`, since a join with 3 GB already caused an 8–11 s outage on this setup.

## Not tested, or limited

- **5 GB**: measured for the join stall (E8, single node plus a learner), but not for the 3-node E3 flow. An early bug in my prefill script filled the session disk, so E3 stayed at ≤3 GB × 4 nodes.
- **Leader CPU during sync**: `ps %cpu` is a lifetime average, so it isn't meaningful. What was observed instead:
  confirms stopped and the HTTP API timed out on the leader during the hashing phases.
- Real VMs with separate disks and an IP move; nginx with PROXY protocol over unix sockets; mixed versions; etcd
  clusters (replacement assumes the raft backend).
- Two processes at literally the same IP at the same time can't be done on loopback. E7b, E7c and E7d cover the
  same failure modes: a partition with the copy elsewhere, and a stale copy at the same IP after the original
  died.
