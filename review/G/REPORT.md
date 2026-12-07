# Workstream G: adversarial review of the raft core and leadership fencing

Branch reviewed: `raft-election` @ 4297c7e (Crystal 1.22.3). Static review of
`src/lavinmq/clustering/raft/{core,node,storage,messages,transport}.cr`,
`raft_runner.cr`, `runner.cr`, `launcher.cr`, `persister.cr`,
`clustering/server.cr`, `follower.cr`/`client.cr` (handshake), plus
deterministic Core repros and live fault injection on a 3-node loopback
cluster.

Files here:
- `raft_review_spec.cr`: deterministic Core scenarios (`crystal spec review/G/raft_review_spec.cr`)
- `tools/`: `cluster.sh` (3 nodes on 127.0.0.{1,2,3}), `part.sh` (iptables port cut),
  `confirm_pub.cr` (persistent publishes + confirms, logs every confirmed id),
  `drain.cr` + `verify.sh` (drain the queue, diff against confirmed ids),
  `scenario.sh` (load + fault + heal + verify)

## Spec suite flakiness

`crystal build spec/clustering_spec.cr spec/clustering/*.cr spec/clustering/raft/*.cr`,
binary run with `--order random`:

| run | conditions | result |
|-----|------------|--------|
| 1-5 | idle host, seeds 17667, 28887, 57960, 59773, 88554 | 340 examples, 0 failures each (~1:50) |
| 6 | 3 of 4 cores busy-looping, seed 83862 | 340 examples, 0 failures |

No flakiness observed in 6 runs.

## Live scenarios (3 nodes, release build, one publisher, 50 in flight, ~20-45k msg/s)

All verified by draining the queue and diffing against every confirmed id.

| # | Scenario | Result | Evidence |
|---|----------|--------|----------|
| S0 | baseline, no fault | PASS | 309950 confirmed, 0 lost, 0 dup |
| S1 | raft port (5680) of leader cut both ways, replication (5679) still up, 15 s | PASS | old leader stepped down 1.5 s after cut (check-quorum), new leader serving at +3.7 s; 247135 confirmed, 0 lost, 0 dup |
| S2 | SIGSTOP leader 10 s, then SIGCONT | PASS | new leader at +1.4 s; resumed old leader fenced on its first write, confirmed nothing; 540220 confirmed, 0 lost, 0 dup |
| S3 | kill -9 leader, restart after 10 s | PASS | new leader serving at +1.5 s; 1065489 confirmed, 0 lost, 0 dup |
| S4 | replication port (5679) of leader cut, then kill -9 leader while cut, restart after 17 s | PASS | ISR shrank to {leader} 3.1 s after cut; no other node was elected while the only ISR member was down (correct, ~16 s unavailable); 510305 confirmed, 0 lost, 0 dup |
| S5 | `POST /api/cluster/transfer-leadership` under load | PASS | new leader serving 40 ms after request; 648035 confirmed, 0 lost, 0 dup |
| S6 | SIGTERM leader under load, restart after 10 s | PASS | handed over in 3 ms, new leader serving at +16 ms; 1130349 confirmed, 0 lost, 0 dup |
| S7 | 12 leadership transfers 1.5 s apart (ping-pong) under load | PASS | 12/12 accepted (202), terms 1..13; 1093618 confirmed, 0 lost, 0 dup, 421 unconfirmed present; no FATAL/ERROR in logs |

Downtime figures are from the new leader's "Leader:"/"Finished startup" log
lines vs the fault time; not measured client-side.

## Findings

No blocker found. Severity: blocker / should-fix / note.

### F1 (should-fix, docs at least): data-dir copy + "trust moved" shortcut gives two leaders in the same term and permanently divergent committed raft state
`core.cr` `at_home?` (returns true for everyone while `@trust_moved`), set in
`tick` after `MOVED_TRUST_AFTER` election timeouts without a leader.
Deterministic repro: `review/G/raft_review_spec.cr` (3 examples, pass =
the bad outcome is reproduced). Voters 1,2,3; a copy of node 3's data dir
(same id, same `.raft_state`) runs at `n3copy`. Node 1 is connected to the
original 3, node 2 to the copy (the transport admits one address per id
*per receiving node*, so each node can see a different "3"). After 3+
election timeouts without a leader both sides elect a leader **in the same
term (5)**, each commits index 11 term 5 with a different membership (node 3
at `n3` vs `n3copy`). After the 1-2 link heals, both remain leaders of
term 5 and nodes keep the divergent committed entry (the AppendEntries
merge skips an entry whose index and term match). In a real deployment both
would serve and confirm: full broker split brain.
docs/clustering.md:206 says "both could be counted"; the consequence
(election safety violated, divergence that never heals) is not stated.
Relevance to CloudAMQP: the rsync node replacement is safe only if the new
VM's lavinmq is started after the original is stopped (and after the final
rsync). A VM that boots with lavinmq enabled before the IP move, during a
leaderless period of 3 x election_timeout (4.5 s default, e.g. during a
rolling restart), is exactly this case. Suggestion: say so in the
replacement/move docs; optionally only trust a moved voter whose listed
address no longer answers with that id (probe it).

### F2 (note): deposed leader closes clients with INTERNAL_ERROR 541 "Unexpected error, please report"
Observed in S2 (SIGSTOP/SIGCONT leader). On resume, the first publish hits
`Server#each_follower -> flush_isr -> update_isr -> raise_if_fenced`
(`clustering/server.cr:517/541/671`) via `MessageStore#push`
(`message_store.cr:553`) and the AMQP client read loop treats
`Coordinator::StaleLeadership` as unexpected: ERROR log with stack trace,
client gets 541 instead of CONNECTION_FORCED. No data impact (nothing
confirmed, 0 lost). The message was already written to the local segment
before the raise; harmless here because the node full-syncs from the new
leader.

### F3 (note): connections forwarded by a follower right after failover fail with "Invalid frame type 65"
S3, client side: connecting through follower 127.0.0.2 just after failover
gave `AMQP::Client::Error Invalid frame type 65` (65 = 'A', i.e. the
server answered with an AMQP protocol header). Consistent with the
documented "a connection forwarded before its follower has reconnected after
a failover is closed", but the client sees a protocol-header reply rather
than a close. Belongs to #2777's area; inferred, not traced.

### F4 (note): election safety relies on node-local `.raft_state` never regressing relative to broker data
A node whose broker data regresses while its `.raft_state` still says it is
in the ISR (restore from backup/VM snapshot, rsync of a running node without
the final pass) can win an election if no ISR change was committed since it
went down: a follower that leaves with lag 0 stays in the ISR until the next
replicated write (`server.cr` sync_and_serve ensure). Same as the etcd
backend; not a raft bug. Worth one sentence in docs next to the "never run a
copy" warning.

### Checked and found sound (with evidence)
- Election safety / log matching in normal operation: one vote per term,
  persisted (tmp + fsync + rename + dir fsync, CRC32, version byte) before any
  message is sent (`node.cr` flush: `save if dirty?` precedes outbox). A
  corrupt state refuses to start rather than reset. Loss of `.raft_state`
  => new clustering id, so no double vote under the old id.
- Commit: only current-term entries are committed by counting
  (`advance_commit`), followers commit min(leader commit, match).
- Membership: one uncommitted change at a time, only after the term's no-op
  is committed (`serving_leader?` in `propose_membership` and
  `manage_membership`); entries the leader adds in its no-op (seed membership,
  moved addresses) keep the voter set unchanged.
- CatchUp: only adopts a strictly more up-to-date log, never while a leader
  was heard recently; such a log contains every committed entry.
- Pre-vote and stickiness: no term inflation from rejoining/removed nodes;
  removed nodes are taken out of the ISR in the removal entry.
- Fencing (G2/G4): a confirm requires (a) every synced follower to ack past
  the fsync request and (b) any ISR change (shrink on follower loss, growth on
  join) to be committed in the leader's current term (`flush_isr` /
  `update_isr` under `@lock`, `Server#@dirty_isr` starts true so the first
  confirm of a term commits a fresh ISR; `lead()` commits `{self}` before
  serving). Votes require the candidate in the voter's latest ISR, so a new
  leader is always a node every confirm waited for. This is data-based, so it
  holds in the window between losing raft leadership and `fence` (S1, S2
  confirmed nothing after loss). Lost leadership: followers are fenced before
  clients are closed; handover: clients first, followers kept until the
  target won (S5, S6, S7).
- `ensure_in_isr!` can't trip without tampering (candidate's own latest ISR
  must include itself to campaign, and it is what its no-op commits).
- Transport auth (G3): raft MACs are `"client"|"server" || nonces || id ||
  address`, replication v3 is `"REPLI\x03\0\0" || "leader"|"follower" ||
  nonces`; distinct prefixes, so no reflection between ports or roles; fresh
  32-byte nonces per side; constant-time compares; self-connection detected
  via issued-nonce set (also defeats reflecting a node's own challenge);
  raft requires a non-empty password <= 255 bytes; raft followers refuse
  protocol downgrade. Notes: the stream after the handshake is neither
  authenticated nor encrypted (documented), so an on-path attacker can relay
  the handshake and inject frames; `from` in raft messages is not checked
  against the authenticated id (only matters for a malicious member); the
  replication leader still accepts v1/v2 plaintext-password followers (needed
  for etcd rolling upgrades); unauthenticated raft connections are held up to
  1 s each without a cap.
- Frame decoding is bounded (MAX_FRAME 1 MiB, counts/lengths checked).

## Not tested
- The 60 s exit-3 demotion/startup watchdog (needs a broker close or startup
  that hangs; not reproducible without code changes).
- Disk stalls in the raft fsync on the leader (no fault-injection FS here).
- Multi-host networks, TLS, MQTT PUBACK and tx commit under failover (only
  AMQP publisher confirms were measured; tx/MQTT share `Persister#drain`,
  verified by reading only).
