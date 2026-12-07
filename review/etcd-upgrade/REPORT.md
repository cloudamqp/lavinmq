# Workstream B: rolling upgrade of etcd clusters (stays on etcd)

Tested `raft-election` @ 4297c7e ("new" below, `2.12.0-238-g4297c7e11`) against v2.12.0, v2.11.3 and v2.10.7, plus `deprecate-etcd-clustering` @ a66665a for B6.

## Setup

- One host. Node n uses loopback 127.0.0.n with the same client ports on every node. Each node has its own etcd member at 127.0.0.n:2379 (3-member etcd cluster; 1 member for single-node).
- etcd **3.4.30** (the version installed here). etcd 3.5 could not be fetched: the download and `pip install` were refused by this session's permission classifier.
- Config is CloudAMQP-like: `[clustering] enabled`, port 5679, `advertised_uri = tcp://127.0.0.n:5679`, no prefix and no password, `.clustering_id` = `0n`, TLS on 5671/8883/15671, unix sockets for AMQP/MQTT/HTTP. One deviation: `bind` is the node's own address, not `::`, because the three nodes share one host.
- Debug builds (`CRYSTAL_FLAGS=`) of every version.
- Load (`loadgen.cr`, amqp-client shard):
  - Publisher: persistent messages, batches of 50 with publisher confirms every 20 ms (~2k msg/s), connecting round-robin to all 3 nodes, so most traffic goes through follower forwarding.
  - Consumer: manual ack.
  - Every confirmed id is recorded. At the end the queue is drained, and `verify.sh` diffs confirmed against received (lost, duplicates, confirm gaps > 0.3 s).
- Upgrade procedure (`roll.sh`), matching CloudAMQP:
  - Node order 1, 2, 3, not leader-aware.
  - Before each step: wait until the etcd `lavinmq/isr` holds all 3 members.
  - Graceful SIGTERM, then start the new binary.
- `mixed.sh`: mixed-version steady state, a protocol probe through a follower (`probe.py`), then a soak.
- `single.sh`: single-node plan.

Results per run are in `results/<run>/` (`verify.txt`, `steps.log`, `leader.log`, `probes.txt`).

## Results

| Scenario | Result | Evidence |
|---|---|---|
| B1 v2.12.0 → new, rolling | PASS | 194,450 confirmed, **0 lost**, 147 dup deliveries; max confirm gap 0.27 s; 2 failovers (leader 2→3→1). Each restarted node back in the ISR in 0.6–1.6 s. New followers fall back v3→v2 ("Leader only supports replication protocol version 2, reconnecting with it"). |
| B2 v2.11.3 → new | PASS | 192,450 confirmed, 0 lost, 147 dups, max gap 0.26 s, 1 failover. Repeated twice more (rep1/rep2-plain): 0 lost; gaps ≤ 1.6 s. The 1.6 s gap came from a **v2.11.3** leader failing over (the new leader took ~1 s to load and bind). |
| B2 v2.10.7 → new (protocol v1) | PASS | 119,850 confirmed, 0 lost, 97 dups, max gap 0.32 s. Fallback v3→v1 OK. Lower throughput, as expected with v1's full-fs sync. |
| B3 mixed: new leader + v2.12.0 followers | PASS | Every protocol works through a follower (see below). 60 s soak: 125,000 confirmed, 0 lost, 0 dups. |
| B3 mixed: v2.12.0 leader + new followers | PASS | Same probes OK; 125,050 confirmed, 0 lost. |
| B3 mixed: v2.11.3 leader + new followers | PASS | Same probes OK; 127,550 confirmed, 0 lost. A new follower terminates TLS and sends PROXY v2 with an SSL TLV, and the v2.11.3 leader lists the connection as `ssl=true`. |
| B3 leader on other client ports | PASS / note | new or v2.12.0 leader with new or v2.12.0 followers: forwards to the advertised ports, all OK. v2.11.3 on either side: every forwarded connection is reset (see note N2). |
| B4 downgrade new → v2.12.0 | PASS | 189,200 confirmed, 0 lost, max gap 0.23 s, 3 failovers (the current leader was restarted at every step). |
| B5 kill -9 leader mid-roll | PASS | Node 2 stopped for its upgrade, then the current leader kill -9'd, leaving 1 node alive. 9.2 s confirm gap (etcd lease TTL 10 s); the surviving new node took over with ISR {itself}; 0 lost. Repeated 2× (8.8 s / 8.7 s gap, 0 lost). |
| No `advertised_uri`, specific bind (default change) | PASS | All-new cluster advertises `tcp://127.0.0.n:5679`: rolling restart, 0 lost. Rolling v2.12.0 → new with a distinct hostname per node (unshare UTS + bind-mounted hosts): the leader URI changed from `tcp://n1:5679` to `tcp://127.0.0.1:5679`; 195,250 confirmed, 0 lost. |
| Single-node plan (1-member etcd), in-place upgrade from v2.10.7 / v2.11.3 / v2.12.0 | PASS | 0 lost in all three; client confirm gap 1.6–1.7 s. |
| B6 deprecation warning | PASS | `deprecate-etcd-clustering` logs once at startup: `WARN lmq.clustering.runner The etcd clustering backend is deprecated and will be removed in LavinMQ 3.0. Migrate ...`. `raft-election` logs no such warning. |

Probe matrix through a follower, run in every B3 combo:
- AMQP over TCP, TLS, unix socket, and unix socket with an nginx-style `PROXY TCP4 203.0.113.7 ...` header.
- MQTT 3.1.1 (CONNECT + QoS1 PUBACK) over TCP, TLS, and unix socket with PROXY.
- HTTP, HTTPS and unix HTTP on `/api/overview`.

The same matrix was run directly against the leader. In every case the leader listed the connection with the right `ssl` flag and kept the PROXY client address (`203.0.113.7`).

## Findings

No blockers or should-fix items found for the etcd in-place upgrade path. Notes:

- **N1 (note): an operator can't tell that a node runs the etcd backend.**
  - On `raft-election` nothing names the backend: no startup log line, no metric or label (`raft_*` metrics are simply absent), and `GET /api/cluster` answers `400 {"reason":"Requires the raft clustering backend"}` (also through a follower).
  - `lavinmqctl cluster_status` on etcd falls back to `/api/nodes` and prints `followers: [JSON::Any({...})]`, Crystal inspect output (`src/lavinmqctl/cli.cr:683-689`, same in v2.12.0, so pre-existing).
  - On a follower's control socket it answers "This node is a follower and does not handle lavinmqctl commands".
  - Only the `deprecate-etcd-clustering` WARN tells the operator.
  - Suggestion: log the selected backend at startup, and/or give `cluster_status` and `/api/cluster` a minimal etcd answer.
- **N2 (note, documented): forwarding breaks in mixed versions with v2.11.x when the leader's client ports differ from the follower's.**
  - v2.11.3 advertises no ports, so a new follower forwards to its own port number.
  - A v2.11.3 follower ignores the advertised ports.
  - Every AMQP/MQTT/HTTP connection through the follower is reset until the roll completes.
  - Not relevant to the CloudAMQP layout (same ports on every node). Repro: `ALT_PORTS=1 ./mixed.sh x v2.11.3 new 5`.
- **N3 (observation): CloudAMQP's 1,2,3 order isn't leader-aware, so a roll costs 1–3 failovers.**
  - Each graceful leader stop on etcd gave a confirm gap of only ~0.25 s and redelivered ≤ ~150 messages.
  - The only multi-second gap seen was the kill -9 case, bounded by `etcd_lease_ttl`.
- **N4 (observation): the v3→v2/v1 fallback costs one reconnect per new leader and logs a WARN on both sides.**
  - Old leader: `Invalid start header: Bytes[82, 69, 80, 76, 73, 3, 0, 0]`.
  - New follower: `Leader only supports replication protocol version N`.
  - Harmless, but operators may ask about it during a roll.

## Not tested / caveats

- etcd 3.5 (used 3.4.30), real nginx (simulated its PROXY v1 on the unix socket with `probe.py`), multi-host networking, v2.9.x, and the 5-node layout.
- All nodes share one host. Each follower's replication connection and its forwarded client connections leave from 127.0.0.1, so the leader also treats local test clients from 127.0.0.1 as coming from a follower. Header trust by follower IP is therefore only weakly exercised.
- Release builds weren't used (debug builds), so absolute timings are pessimistic.
- `single.sh`'s "restart+serving took 126 s" line is a harness bug: its readiness check used a user without the admin tag. The client-visible gap is the confirm gap.

## Files

- `ctl.sh`: cluster harness (etcd, per-node config, start/stop/kill9, leader/ISR from etcd).
- `loadgen.cr`: confirm publisher, consumer, drain.
- `verify.sh`: loss, duplicate and gap analysis.
- `roll.sh`: B1/B2/B4/B5.
- `mixed.sh` + `probe.py`: B3.
- `single.sh`: single-node plans.
