# Workstream C: migrating etcd clusters to raft, rollback and downgrade hazards

Branch under test: `raft-election` @ 4297c7e (built `--release`). Pre-migration versions: v2.11.3 and
raft-election itself on the etcd backend. Downgrade target: v2.12.0.

Setup: all nodes on one host, loopback 127.0.0.N, one co-located etcd member per node (etcd **3.4.30**;
fetching 3.5 was blocked in this sandbox), each node's `etcd_endpoints` = its own member (CloudAMQP: localhost).
`.clustering_id` = `0N` like CloudAMQP. Load: `pub.py` (pika, publisher confirms, persistent, durable classic
queue), every confirmed id recorded; after each scenario `drain.py` consumes everything and diffs.
"gap" = longest interval between two confirms (client-visible downtime incl. reconnect).
No IPv6 in the container, so `bind = ::` was replaced by per-node IPs / `0.0.0.0`.

Scripts (all in this dir, `. lib.sh` harness): `c1.sh`, `c1_cloudamqp.sh`, `c2.sh` (C2/C4, env N, PRE, FIRST,
ORDER, SLOW, STOPORDER, NOLOAD_AT_STOP, BACKLOG), `c3.sh` (KILL=after1|after2), `c5.sh` (MODE),
`c6.sh` (CASE), `c7.sh` (CASE), `c7b_back.sh`, `c7_guard.sh`, `c8.sh` (output in `logs/c8.out`),
`c1_loss_isolate.sh`.

## Results

| Scenario | Result | Evidence |
|---|---|---|
| C1 1-node etcd -> raft (seeds = itself) | PASS | pre raft-election: gap 1.96 s, 14814 confirmed / 0 lost / 0 dup. pre v2.11.3: gap 2.6 s, 22537/0/0. CloudAMQP-style (bind all, advertised_uri tcp://hostname, seeds = hostname, default etcd endpoint): 3 runs 0 lost. Restart after stopping etcd and removing etcd_endpoints: up in 1.7-3.1 s. |
| C2 3-node stop-all | PASS (7 runs + backlog run) | pre raft-election and v2.11.3; start orders 123/321/231; etcd leader n1 or n2; leader started 20 s late; follower 15 s late; CloudAMQP non-leader-aware stop order 2,3,1 with n2 leading (two etcd failovers during stop). Raft always elected the node in the etcd ISR at stop (always `{last leader}` under load), others delta-synced (`Compared 80 files, 1 to sync` with a ~300 MB backlog, 0.43 s). gap 2.8-4.8 s; slow node: cluster waits (gap = delay + ~3 s). 0 lost, 0 dup in all. |
| C3 3-node rolling (followers one at a time, leader last) | PASS, with caveats | pre v2.11.3: gap 2.4 s, 31233 confirmed / 0 lost. etcd ISR {L,F} after 1st switch, {L} after 2nd: no redundancy from the 2nd follower switch until the leader is switched and followers re-sync (16 s here; in practice the operator's per-node interval). kill -9 of the etcd leader after both followers switched: no failover (documented), gap 22.7 s for 20 s outage, 0 lost. Kill after the 1st switch: etcd fails over to the remaining etcd follower, raft later elects it (ISR {3}), 0 lost. |
| C4 5-node | PASS | v2.11.3, etcd leader n4: raft elected n4, 4 followers delta-sync, gap 3.0 s, 13040/0/0. |
| C5 accidental seeds + rolling 1,2,3 | PASS (no loss) | seeds+password: n1 (etcd leader) and n2 wait as raft nodes while etcd fails over n1->n2->n3; n3 switched last; raft reads ISR {3}, n3 leads; gap 3.3 s, 33425/0 lost. The CloudAMQP in-sync gate (etcd ISR vs member count) would block before n2 (ISR 2/3). seeds without password: node refuses to start (`clustering requires a password shared by all nodes`), so an ungated rolling restart takes the cluster down node by node. `backend = etcd` pinned: stays on etcd, ISR stays 3/3, no impact -- it prevents the accidental migration. |
| C6 etcd ISR edge cases | PASS (as designed) | all etcd down: `Can't read the etcd backend's ISR`, retried, elected ~6 s after etcd back (gap 40 s, 0 lost). One node's local etcd down: other two elect, third follows (0 lost). ISR deleted / ISR node's `.clustering_id` deleted / ISR id on no node: no leader, WARN `No first leader: several seeds have broker data ... none was in the ISR` on all nodes. Forged stale ISR naming a follower that missed data: trusted, **5922 of 31324 confirmed lost** (by construction, shows the trust boundary). |
| C7 rollback per docs | PASS | same binary + `backend = etcd`, and v2.12.0: isr deleted, .raft_state deleted, former leader first: 8000/0 lost both. |
| C7a naive downgrade to v2.12.0 | **FAIL** | see F1: 4000 of 12000 confirmed lost. |
| C7b backend=etcd with .raft_state (log) present | **FAIL** | not refused. Same loss as C7a (4000/12000). Going back to raft after an etcd period reuses the stale raft log: 4000/7000 lost in 2 of 3 runs (F2). |
| C8 cluster_status / /api/cluster as in-sync gate | PARTIAL | Usable leader view from any node (`/api/cluster`, also over the mgmt unix socket, and `lavinmqctl --uri`). Blind spot: stopped or SIGSTOPped follower on an idle cluster shows `in_isr: true, caught_up: true` (F3). Follower control socket gives a local view (`local: true`, caught_up false, match_index null): don't use it for the gate. |

## Findings (ranked)

### F1 should-fix: stale etcd `lavinmq/isr` survives the migration and elects a stale node on downgrade / `backend = etcd`
After migrating, the old ISR stays in etcd (CloudAMQP's co-located etcd keeps running; docs step 4 "remove
etcd_endpoints" is a no-op there since the default is localhost). If a node then runs the etcd backend again
without the documented rollback (downgrade the package after a raft problem, or `backend = etcd` added),
any node in that old ISR may campaign and win, even one that has been out of the raft ISR for a while. The
others full-sync from it and delete newer data.
Repro: `CASE=naive212 ./c7.sh` (migrate, ISR at migration 2,3,1; n1 stopped, 4000 more confirmed on n2/n3;
stop all; start v2.12.0 in order 1,2,3 with the config unchanged): n1 elected, n2/n3 log `Deleting N files not
on leader` (their `.raft_state` goes too), verify `confirmed 12000, lost 4000`. `CASE=pin-keep ./c7.sh` gives the
same with raft-election + `backend = etcd`.
Code: the ISR is only read (`src/lavinmq/clustering/raft_runner.cr:64`), never cleared.
Guard (verified, `c7_guard.sh`): have the first raft leader of a migration (the ISR is read there anyway)
overwrite `{etcd_prefix}/isr` with a non-numeric tombstone, e.g. `migrated-to-raft`. v2.11.3, v2.12.0 and
raft-election with `backend = etcd` then refuse to start (`Unhandled exception: Invalid Int32:
"migrated-to-raft" (ArgumentError)` -- ugly but fail-closed; a clean message in the new etcd runner would be
better). The documented rollback deletes the key anyway, so it still works. raft's own reader uses `to_i?` and
would see an empty ISR (blocked, safe) if a later migration finds the tombstone.

### F2 should-fix: etcd backend starts while `.raft_state` with a log exists; returning to raft trusts that log
`backend = etcd` (or a downgrade) isn't refused with a raft log present (`etcd_runner.cr` has no
`.raft_state` check; `.raft_state` only appears in `NODE_LOCAL_FILES`, `clustering.cr:27`). If the operator
later goes back to raft, the old log's ISR is used even though the data changed under etcd.
Repro: `./c7b_back.sh` (raft -> backend=etcd keeping .raft_state, otherwise per docs -> n3 down while 4000
confirmed on etcd -> back to raft, n3 started first): n3 elected in 2 of 3 runs, `lost 4000` of 7000.
Guard: the etcd runner refuses to start while `.raft_state` exists ("delete .raft_state, see Migrating from
etcd to raft / roll back"), or moves it aside at start so a later raft start is a fresh migration.

### F3 should-fix (CloudAMQP ops): `/api/cluster` reports a dead follower as in sync while idle
On an idle cluster, a stopped or hung (SIGSTOP) follower stays `in_isr: true, caught_up: true` until the next
write (lazy ISR, by design). A gate of "leader && all in_isr && caught_up" passes with a node down; a rolling
restart of the next node then takes 2 of 3 down = raft quorum lost = full outage. With etcd the same blind
spot exists today (verified with v2.11.3 and raft-election on etcd: etcd ISR keeps 3 ids after stopping a
follower), but there the co-located etcd keeps quorum, so it only cost redundancy.
Evidence: `logs/c8.out`, sections "follower n1 stopped, idle cluster" and "SIGSTOPped". The leader's
`lavinmq_raft_peer_connected{peer=...}` shows 0 for it.
Suggestion: add a per-member `connected` (or last contact) to `/api/cluster` / `cluster_status`
(`src/lavinmq/clustering/raft/node.cr:63-65`, data already in `build_metrics`). Until then the gate should
also require every `raft_peer_connected` = 1 on the leader.

### F4 note: rolling migration vs CloudAMQP's tooling
The gate fails after the first follower is switched (ISR 2/3), and the window without redundancy runs from
the 2nd follower switch to the leader switch + resync. Downtime is the same as stop-all (one leader restart).
For CloudAMQP stop-all is the better fit.

### F5 note: the etcd ISR is consulted again whenever several seeds have data and no raft state
E.g. "Recovering when no ISR member can come back" if step 5 (empty the others) is skipped. With the default
`etcd_endpoints = localhost:2379` and etcd still running, a months-old ISR from the migration decides who leads.
F1's tombstone also covers this (empty ISR -> blocked). Docs could tell CloudAMQP-style setups to stop etcd or
delete the key after migration.

### F6 note: accidental migration guards
`seeds` without password: refused at start (good). `seeds` + password: migrates silently but safely if etcd
stays up. `backend = etcd` pinned before rolling out the new version prevents it (verified).

### F7 note: operational nits
- `lavinmqctl` over the control socket has no timeout; it hung indefinitely against a SIGSTOPped node.
- Single-node graceful stop logs `WARN Leadership transfer refused: NotEligible` (`raft_runner.cr:255`), noise for 450 single-node clusters.
- 1-4 `WARN Unexpected protocol "PROXY TC", closing socket` on every migration/failover (follower-forwarded
  connection before the follower re-authenticated, documented; client reconnects).
- `guest` is refused through follower forwarding (proxied => not loopback). Expected, but surprising in tests.
- With several nodes in the etcd ISR (no writes after followers stopped), the first raft leader is the
  lowest *raft* id among them (random): seen as ISR 2,3,1 -> n2. Fine, they all have the data.

## Unconfirmed
One run of `c1_cloudamqp.sh` (v2.11.3 single node, 3000 confirmed, graceful stop, start raft) loaded only 1271
messages (1729 "lost"). It ran right after an aborted, overlapping run of the same script on the same dirs;
not reproduced in 3 clean reruns nor 5 `c1_loss_isolate.sh` combinations (2.11.3->2.11.3, 2.11.3->new etcd,
2.11.3->new raft, new->new raft, 2.12.0->2.12.0). Treated as a harness artifact.

## Not tested
etcd 3.5 (3.4.30 used); `bind = ::` (no IPv6); nginx TLS + proxy_protocol in front of the unix sockets
(clients of raft nodes waiting for the first leader queue in the listen backlog); pre-migration 2.9/2.10;
node replacement (rsync) during a migration; multi-host latency; packaged downgrade.
