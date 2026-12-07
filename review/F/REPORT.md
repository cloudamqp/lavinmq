# Workstream F: failover chaos and durability (raft vs etcd)

Branch under test: `raft-election` @ 4297c7e (top of the stack #2776 → #2777 → #2778 → #2613 → #2299).
Results branch: `review-f-failover-chaos`, directory `review/F/`.

## Setup

- One host, nodes on 127.0.0.{1..5} with the default ports, release build (Crystal 1.22.3).
  Each node runs as its own uid (100N), so iptables `owner` + `CONNMARK` rules can cut
  traffic between two specific nodes on loopback, per port (`net.sh`). No `tc`/`ip`/netns
  were available and package installs were blocked, so latency is injected with a userspace
  delay proxy (`delayproxy.py`) reached through owner-matched DNAT.
- Load: `dtool.cr` publishes persistent messages (ids as bodies) with publisher confirms
  (window 100) or `tx.commit` (20 per tx), rotating over all nodes on errors, and records
  every confirmed id plus a confirm-progress timeline; `mqttpub.cr` does the same for MQTT
  QoS1 (PUBACKed ids) into an `x-mqtt-topic` exchange bound to a durable queue. After each
  scenario the queue is drained and diffed (`diff.sh`): **lost** = confirmed but not consumed,
  **dup** = consumed more than once.
- "Downtime" below is the client-visible gap in confirm progress (`gaps.sh`, gaps > 0.5 s),
  which includes the client's own reconnect (0.1 s retry, 2-4 s stall watchdog).
- etcd: 3 local members, etcd **3.4.30** (3.5 not available here), each LavinMQ node uses its
  co-located member as only endpoint (as CloudAMQP does), default `etcd_lease_ttl` 10 s.

## Results

| Scenario | Result | Evidence |
|---|---|---|
| F1 raft kill -9 leader ×60 | PASS | 571,905 confirmed, 0 lost, 0 dup; downtime 1.4–2.9 s (avg 2.05) |
| F1 tx.commit + MQTT QoS1, kill -9 ×50 | PASS | tx 6,707,720 committed / MQTT 85,750 PUBACKed, 0 lost, 0 dup; 1.4–3.2 s |
| F2 raft SIGSTOP leader 1–5 s ×50 | PASS | 679,901 confirmed, 0 lost, 0 dup, 0 confirms on the stalled connection after SIGCONT; 45 leader changes (every stop ≥ 1.65 s, none ≤ 1.35 s) |
| F3 transfer_leadership ×50 | PASS | 531,202 confirmed, 0 lost; 0.52 s per `--wait`, client gap ≈ 0.1 s |
| F3 rolling graceful restart 1,2,3 ×10 | PASS | 822,322 confirmed, 0 lost; 1.9 leader changes per rolling restart (1 or 2), no gap > 0.5 s |
| F4 leader cut from both followers, raft port ×10 | PASS | 0 lost; 10 leader changes; gaps ≈ 2.2 s (one 4.8 s) |
| F4 … replication port only ×6 | PASS | 0 lost; no leader change; 3.1 s publish stall per cut, then ISR shrinks |
| F4 … both ports ×6 | PASS | 0 lost; gaps 2.1–5.0 s |
| F4 one-way (leader's packets dropped) ×6 | PASS (durability) / see finding 1 | 0 lost; one iteration had **no leader for 11 s** |
| F4 one-way (followers' packets dropped) ×6 | PASS | 0 lost; gaps 3.1–4.5 s |
| F4 partial (one follower cut from leader) ×6 | PASS | 0 lost; no leader change; 3.1 s stall per cut |
| F4 latency, raft port | FAIL above RTT ≈ 1 s | RTT 0.4/0.8 s stable; RTT 1.0 s never elects, also with ET 6000 (finding 2) |
| F4 latency, replication port 300 ms one-way | PASS | stable, every confirm waits ≈ 1 RTT |
| F5 slow `.raft_state` fsync (shim) | FAIL above ≈ 400 ms/fsync | see finding 3; 0 lost |
| F5 real write load on the same disk | FAIL | 2.5 GB follower full sync: election 4/4 (etcd 0/4); sustained dd + 1 follower restart: 113 s leaderless (etcd: none) |
| F6 etcd kill -9 leader ×50 | PASS | 1,493,301 confirmed, 0 lost, 0 dup; downtime **7.0–10.1 s** (avg 9.2) vs raft 1.4–2.9 s (avg 2.05) |
| F6 etcd SIGSTOP leader 1–5 s ×25 | PASS | 323,100 confirmed, 0 lost; **no** leader change (lease outlives the stop), gap = stop length (1.0–5.1 s). Raft instead fails over at stops ≥ 1.5 s |
| F6 etcd SIGSTOP leader 7–12 s ×25 | PASS | 1,025,100 confirmed, 0 lost, 0 confirms on the stalled connection; 15 leader changes; gaps 7.2–12.0 s |
| F6 etcd rolling restart 1,2,3 ×5 | PASS | 555,401 confirmed, 0 lost; no gap > 0.5 s; ≈ 2.8 leader changes per rolling restart (raft 1.9) |
| F7 5-node: kill 2, then a 3rd | PASS | 3/5: new leader in 1.5 s; 2/5: unavailable (leader steps down); back to 3/5: leader in 2 s; 359,600 confirmed, 0 lost |

## Findings

### 1. Election deadlock with two healthy nodes (liveness, blocker candidate)

A follower whose raft log is behind on ISR entries can make the remaining nodes unable to
elect a leader at all once the leader is gone, although the other follower is in the
committed ISR with all confirmed data. Seen first without any contrivance in the F4 one-way
loop (iteration 6: no leader for 11 s, until the old leader was reachable again), then
reproduced deterministically with `repro_isr_deadlock.sh` (2/2 runs, stuck ≥ 60 s, the term
never advances; leader elected 1 s after the old leader is restarted):

1. ISR {L,A,B}. Cut replication (5679) L–A and L–B until L commits ISR {L}.
2. Cut raft (5680) L–B only: B gets no more raft appends; A–B raft stays up.
3. Restore replication: L commits ISR {L,A} and {L,A,B} with A's ack. B's latest ISR is still {L}.
4. `kill -9` L.

Views (`results/isr_deadlock/view_stuck_*.json`): A has ISR {L,A,B}, B has {L}.
`Core#handle_request_vote` (src/lavinmq/clustering/raft/core.cr:714) requires the candidate
to be in the *voter's own* `latest_isr`, so B refuses A, and sends no `CatchUp` because that is
only sent when the candidate is in B's ISR (core.cr:727). B can't campaign itself either:
`may_campaign?` (core.cr:909) needs B in its own latest ISR. Nothing ever updates B's log, so
the cluster waits for L. If L is lost for good, only the manual "Recovering when no ISR member
can come back" procedure helps. A natural trigger is a follower whose raft connection to the
leader recovers more slowly than its replication connection (TCP retransmission backoff after
a partition heals, as in the F4 occurrence).

Possible directions: send `CatchUp` whenever the voter's log is behind an up-to-date
candidate (not only when the candidate is in the voter's ISR), or judge ISR membership by the
candidate's log when it is at least as up to date as the voter's.

### 2. Raft transport handshake times out at RTT ≥ ~1 s regardless of election_timeout (should-fix)

With 500 ms one-way delay on every raft connection (RTT 1.0 s, below the 1.5 s default election
timeout) no leader is ever elected; with `election_timeout = 6000`, `heartbeat_interval = 1000`
neither. The handshake uses a fixed `@connect_timeout = 1.second` as socket read timeout
(src/lavinmq/clustering/raft/transport.cr:90, applied at :169 outbound and :260 inbound), so
connections never complete. Tuning `election_timeout` for a slow network, the natural
remedy, can't help. RTT 0.8 s works. (`f4_latency.sh`, `results/f4_lat_5680_*`.)

### 3. Slow fsync of `.raft_state` gives a self-sustaining outage; real disk write bursts trigger it (should-fix, likely blocker for CloudAMQP's shared-disk setup)

`slowfsync.c` (LD_PRELOAD) delays `fsync` of `.raft_state*` and of the data dir on all three
nodes; one leader `kill -9`, then the time until a leader holds ≥ 10 s (`f5b.sh`):

| fsync delay | stable leader after | elections |
|---|---|---|
| 0 ms | 1.8 s | 1 |
| 100 ms | 2.5 s | 1 |
| 200 ms | 3.0 s | 1 |
| 300 ms | 3.2 s | 1 |
| 400 ms | never (120 s) | 24 |
| 500 ms | never (120 s) | 38 |
| 500 ms, ET 5000 / HB 1000 | 23 s | 1 |
| 1000 ms, ET 5000 / HB 1000 | 74 s | 2 |

**With real write load, no shim** (follow-up asked for by the coordinator after workstream E saw
a leader deposed during a 3 GB learner sync). Filesystem: `/dev/vda` ext4
`rw,relatime,discard,delalloc,barrier,commit=5`, and dmesg says it's mounted **without a
journal**. So the coupling here doesn't come from ext4 `data=ordered` journal commits: it comes
from writeback filling the shared device queue. `data=ordered` with a journal should only make
it worse. All 3 nodes share one disk, so the write volume per disk is 3× a real cluster's.
(`fsync_probe.py`, `f5c.sh`, `f5d_bulksync.sh`, `results/f5c_*`, `f5d_*`, `f5e_*`.)

- Raw `Storage#save` pattern (write, fsync, rename, dir fsync): idle p99 4.9 ms. During one
  6 GB dd: p99 510 ms, max 736 ms. During sustained overwriting dd: p50 3.2 s, max 4.2 s.
- In steady state raft barely saves (0–1 saves per 40–90 s), so write load alone causes no
  election. dd alone: 0 elections, confirm gaps up to 1.5 s from the message store's own fsyncs.
- **Sustained dd + one follower restart (ISR change): no leader for 113 s, 24 elections,
  until dd stopped**. Most raft saves took > 2 s (n1: 26 of 39, n2: 23 of 37).
- **Follower full sync of a 2.5 GB backlog (broker data wiped, `.raft_state` kept), ×4: an
  election in 4 of 4**. The leader steps down in its own term (check-quorum), leader changed in
  2; client gaps 4.3–5.4 s; voter saves > 1 s. This reproduces E.
- 1 MB persistent publishes (4 publishers, confirms, ~170–214 MB/s) with or without 10 follower
  restarts: 0 elections, saves mostly < 256 ms, confirm gaps ~1 s, worst 3.5 s. Steady,
  frequently fsync'ed broker traffic keeps the dirty backlog small; GB-sized bursts of dirty data
  (bulk sync, copies, backups) are what trigger it.
- **etcd backend, same loads** (3 co-located members on the same disk, lease 10 s): dd +
  follower restart gave 0 LavinMQ and 0 etcd leader changes, worst gap 9.2 s. 2.5 GB bulk sync ×4
  gave 0 leader changes, worst gap 2.7 s. etcd's raft keeps heartbeating while its WAL fsyncs,
  and the 10 s lease absorbs the stalls. LavinMQ's raft blocks its single event loop,
  heartbeats included, on every save.
- Seen once, unexplained: an etcd-backend node restarted during the dd load died right after
  startup without logging anything (last line "FD limit"). Not reproduced on restart.

With the shim, in a longer run at 500 ms the cluster was leaderless most of ~18 minutes (terms 357 → 600; a
leader appears for ≈ 0.15 s at a time) and recovered at once when the delay was removed.
Every save does two fsyncs (file and directory, src/lavinmq/clustering/raft/storage.cr:69,72)
on the single raft thread, and votes/appends are persisted before answering, so the cliff is
at ≈ 800 ms per save vs a 1500 ms election timeout: no graceful degradation. Durability was
unaffected (0 lost in every F5 run). docs/monitoring.md only says unstable leadership is
"often slow disks"; a stated budget (e.g. election_timeout ≥ 4–5× worst fsync latency) and/or
avoiding the directory fsync for saves that only change term/vote would help. Not compared
with etcd under the same shim (etcd has the same class of problem with its WAL fsync).

### 4. Publishers get `541 INTERNAL_ERROR "please report"` when a leader steps down (should-fix, cosmetic)

Raft F2: ~10 of 45 step-downs; etcd F6 (7–12 s stops): 2 of 15, so it isn't raft specific: `Coordinator::StaleLeadership` ("Replication is fenced, nothing
can be acknowledged", raised at src/lavinmq/clustering/server.cr:517 via `MessageStore#push`)
reaches the generic `rescue ex : Exception` in src/lavinmq/amqp/client.cr:217, which logs an
ERROR with stack trace and closes with INTERNAL_ERROR. No data issue (the publish isn't
confirmed), but it should close with CONNECTION_FORCED like the normal step-down path.

### Notes (observed, no action needed or docs only)

- The default user `guest` can't log in through a follower: proxied connections never count
  as loopback (src/lavinmq/connection_info.cr:25). By design; worth a line in clustering.md.
- `transfer_leadership` without `--target` always alternates between the same two nodes in a
  3-node cluster (node 2 was never chosen in 50 transfers, nor in 30 rolling-restart handovers).
  So a rolling restart in order 1,2,3 costs 1 or 2 leader changes depending on where it starts.
- A replication-port-only cut (or a follower lost to a partition) stalls confirms ~3.1 s
  before the ISR shrinks; a raft-only cut of the leader gives ≈ 2.2 s.
- During failover a follower that still forwards to the dead/old leader resets new client
  connections, and a new leader closes PROXY-headed connections forwarded before its
  followers reconnected (documented). Clients see "Invalid frame type 65" from that close.
- `raft_leader_changes_seen_total` resets on restart, so it under-counts in kill loops.
- With RTT > election timeout (800 ms one-way) raft can't work at all, as expected.

## Slow disk: standalone vs etcd vs raft (round 3, `g.sh`)

Same rig and filesystem (one ext4 disk without a journal, shared by all nodes). Each round:
publisher with confirms at 1000 msg/s plus a consumer; an AMQP `basic.qos` ping every 0.5 s on
a heartbeat-10 connection; `GET /api/overview` on node 1 every 0.5 s; leader timeline;
step-downs counted from node logs. Loads: **ddsus** = sustained overwriting dd (buffered,
~1 GB/s); **dd6g** = one 6 GB dd; **backlog** = the broker writes 2.5 GB of 1 MB persistent
messages, no consumer; **slowF/slowL** = one node (a follower / the leader) in a cgroup-v1
blkio throttle of 30 write IOPS, 4 MB/s with a direct-IO dd inside it, so its fsyncs take
1.4–1.9 s (measured with `fsync_probe.py`). The other nodes' disks are healthy and with etcd the
co-located member is throttled too. cgroup v2 `io.max` and device-mapper weren't available; v1
blkio throttling does slow that process's fsyncs (verified: 20 IOPS → 300 ms per save).
The message store exposes no fsync metric, so fsync latency comes from the probe. Raw output:
`results/g/`.

Columns: worst gap in confirm progress / leader step-downs / longest HTTP response (worst
AMQP ping). Normal confirm progress interval is 0.10–0.25 s.

| Load | Standalone | etcd 3-node | raft 3-node |
|---|---|---|---|
| idle | 0.15 s / – / 0.00 s | 0.15 s / 0 / 0.00 s | 0.15 s / 0 / 0.00 s |
| ddsus 90 s | 2.65 s / – / 2.0 s (1.6 s) | 11.3 s / 0 / 3.3 s (2.3 s) | **65.3 s / 1 step-down, ~53 s leaderless / 57.7 s** (3.0 s, then conn lost) |
| ddsus + 1–2 follower restarts (round 2) | – | 9.2 s / 0 | **113 s leaderless, 24 elections** |
| dd6g | 1.1 s / – / 0.0 s | 1.75 s / 0 / 1.35 s | 1.9 s / 0 / 1.15 s |
| backlog 2.5 GB | 0.25 s / – / 0.01 s | 1.45 s / 0 / 0.57 s | 1.25 s / 0 / 0.67 s |
| follower full sync of 2.5 GB, ×4 (round 2) | – | 2.7 s / 0 of 4 | 5.4 s / **election 4 of 4** |
| slowF (one follower's disk slow) | – | 2.05 s / 0 (LavinMQ only throttled); 1.0 s / 0 (with its etcd member) | 1.1 s / 0 / 1.0 s |
| slowL (the leader's disk slow) | – | 0.55 s / 0 / 0.45 s | 0.55 s / 0 / 0.46 s |
| slowL + 5 follower restarts | – | not run | 1.75 s / 0 / 1.5 s |

No server-side "Heartbeat timeout" closed a connection in any round. The worst AMQP ping
outside a raft outage was 3.0 s, far from a 10 s heartbeat's 20 s timeout. During the raft
outage, connections are closed by the step-down and new ones wait in the listen backlog
(HTTP took up to 57.7 s).

Why raft fell over under ddsus without any fault injected: a follower missed the ack deadline
and left the ISR (20:34:04). The ISR change needs a raft save on every voter, those took
seconds, and the leader stepped down via check-quorum (20:34:08). Then no election could finish
while every node's raft saves stayed slow. etcd went through the same ISR change without losing
its leader.

How realistic is it? The slow-one-node case (slowF/slowL) is the realistic production case: a
node's own volume out of burst credit, or busy with its own backup. There raft and etcd behave
the same, with no leader change. The all-nodes-slow case is harsher here than in production
because one disk serves all three nodes. But replication makes write load correlated by design
(every node writes the same message bytes, and a full sync writes GBs at once), and a fleet-wide
job (backup, log shipping, an upgrade copying files) hits every node together. 1–2 s fsyncs
during a GB-scale write burst are ordinary on cloud block storage (measured here: 0.5 s p99
during one 6 GB dd, 3.2 s p50 under sustained writeback).

Bottom line per situation:
- **One slow node** (follower or leader): raft = etcd. Both keep their leader, gaps ≤ 2 s.
  Compared with standalone, the cluster's confirm throughput drops to what the slowest ISR
  member can ack (≈ 170–200 msg/s vs 1000). That's synchronous replication, the same for both
  backends.
- **All nodes' disks slow at once** (sustained writeback, follower full sync of GBs): raft is
  **worse** than etcd. Raft loses its leader and stays leaderless for as long as the disks stay
  slow (53–113 s here); etcd keeps its leader (worst gap 9–11 s). The cluster is worse than
  standalone with both backends (standalone worst gap 2.65 s), and much worse with raft.
- **Short burst** (one 6 GB dd) and **broker's own backlog writes**: raft = etcd, ≤ 2 s gaps,
  slightly worse than standalone (≤ 1.1 s).
- **Node crash / pause**: raft is **better** (failover 1.4–2.9 s vs 7–10 s; F1/F6).

## Not tested / limitations

- etcd under the fsync shim: etcd is a Go binary using raw syscalls, so LD_PRELOAD can't slow
  its WAL fsync. Compared under real write load instead (finding 3).
- An ext4 filesystem with a journal (`data=ordered`): this container's root fs has none, and
  loop devices/mkfs weren't an option here.
- Network faults between LavinMQ and etcd (F4 for the etcd backend) and etcd member loss.
- etcd 3.4.30 instead of the 3.5 CloudAMQP runs; nginx/unix-socket front end not replicated
  (clients connect over TCP to any node and get forwarded).
- Everything ran on one 4-core host over loopback: absolute downtime numbers are indicative,
  the raft vs etcd difference is what matters. The F5 shim slows only the raft state fsyncs,
  not the message store's, so a real slow disk would be worse.
- Mixed-version clusters and upgrade paths are other workstreams.

## Files

- `cluster.sh`, `etcd.sh`, `net.sh`, `delayproxy.py`, `slowfsync.c`: harness.
- `dtool.cr`, `mqttpub.cr`, `diff.sh`, `gaps.sh`, `scenario.sh`, `mixed.sh`: load and verification.
- `f1_loop.sh`, `f1_loop_v2.sh` (waits for a different leader, needed for etcd), `f3_loop.sh`,
  `f4_loop.sh`, `f4_latency.sh`, `f5.sh`, `f5b.sh`, `f7.sh`: scenario drivers.
- `repro_isr_deadlock.sh`, `f4_repro_noleader.sh`: finding 1 repro scripts; failing spec
  `spec/clustering/raft/core_spec.cr` "elects an in-sync node when the other voter's log lags
  behind the ISR" (on this branch; passes the pre-crash assertions, then no leader in 50
  election timeouts).
- `results/<scenario>/`: summaries, fault loop logs, leader timelines, node views.
