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

## Addendum: D4 data loss (seeds = self, state lost) and the etcd ISR tombstone

### Root cause
Two independent gaps; the spec `Raft core review: self-bootstrap after state loss (D4)` in `raft_review_spec.cr` shows both deterministically (passes = bad outcome reproduced).

1. **Instant, unconditional self-bootstrap.** With `seeds` = this node only, `@seed_addresses` is empty (`core.cr` initialize, `seeds.reject(@address)`), so `quorum` is 1 (`core.cr:476`, `@seed_addresses.size + 1`), `may_campaign?` allows campaigning with an empty log (`core.cr:915`, `last_index > 0 || @seed_addresses.empty? || ...`), `bootstrap_state` is skipped (`core.cr:697`), and `become_leader` seeds a one-voter membership (`core.cr:980`, `seeds_identified?` is `0 == 0`). Nothing distinguishes "first start of a single node" from "a member of a grown cluster that lost its state": both are an empty `.raft_state` (a new id from `Storage#load_or_create`) with `seeds = self`. Spec: the fresh node is leader in term 1 with membership {itself} and its no-op committed after one election timeout, i.e. serving and confirming.
   The "new IP, n2/n3 up => two leaders" variant is the same gap: the old cluster has no address for the new node and the new node has no peers to ask.
2. **Messages carry no destination and no cluster identity.** Raft messages only have `from` (`messages.cr`), the Node sends by address (`node.cr:520`, `address_of(to)` then `transport.send(address, msg)`), and the transport's handshake learns the peer's id (`transport.cr:393` `authenticate_client`) but only reports it as `Identified`, which the Core only uses for seeds (`core.cr:450`). So the old leader's AppendEntries/InstallSnapshot for "node 1 at n1" reach the new node (different id) at n1, and `handle_append_entries`/`handle_install_snapshot` (`core.cr:774`/`798`) accept any leader with term >= theirs via `accept_leader` (`core.cr:896`) and `install_snapshot` (`core.cr:825`) replaces the log. Accepting a higher-term leader with an empty or foreign log is normal Raft (that is how a learner joins), so the missing piece is identity, not term handling. Spec: after InstallSnapshot(term 7) from old leader 2 the fresh node follows 2, its one-node log is gone and its committed membership is the old one, which doesn't even include it. Its broker then full-syncs from the old leader: the confirmed messages are deleted.

### Fix options
- **Destination id check (smallest, fixes the silent absorption).** Add `to` to AppendEntries/InstallSnapshot/TimeoutNow/RequestVote (`messages.cr`, codec version bump) and drop `msg.to != @id` in `Core#step` (`core.cr` step); or have the Node drop outbound sends whose address the transport `Identified` with another id (`node.cr:520`, `transport.cr:185`). The old leader's messages for id 1 are then dropped by id 99. Doesn't stop the self-bootstrap or the split brain; it turns "silently lost" into "two clusters, both keep their data", which an operator can see (old leader logs the member as unreachable). Cheap, no config, no protocol risk beyond the version bump (raft is new, no mixed versions).
- **Cluster id** minted in the first leader's seed membership (`core.cr:980` / `seed_membership`), stored in the snapshot/`HardState` (`storage.cr`, VERSION bump), included in the raft handshake MAC (`transport.cr` `mac`) and in SeedInfo. A node without one adopts it from the first leader that adds it (learner join path); a node with one refuses peers with another, loudly. Covers absorption and also refuses a wrong-cluster join; needs a defined way to adopt (empty log) and a recovery path ("reset cluster id"). Still doesn't prevent the D4 bootstrap itself.
- **Explicit bootstrap** (`initial_cluster_state = new|existing` or a one-shot `lavinmqctl bootstrap`): the only option that prevents D4, because after losing the data dir and `.raft_state` no local evidence of the old membership remains. Tradeoff: ~450 single-node plans and every fresh install need it set; default `new` for seeds=self keeps today's behavior and the bug, default `existing` breaks zero-config single nodes. Workable: deploy tooling sets `existing` once a node has ever been grown; or config validation refuses seeds=self when the deploy says the plan has >1 node.
- **Refuse self-bootstrap on local evidence** (`raft_runner.cr:43-48`, where `has_data`/`no_log` are already computed): refuse when `no_log` and the data dir has broker data, a `.clustering_id`, or `checksums.sha1` (follower's replication checksums). Catches the "only `.raft_state` lost" variant and "followed a leader before"; useless for D4 as stated (whole data dir lost) and blocks the etcd->raft migration of single-node plans (they have broker data and `.clustering_id`), so it needs a carve-out for the migration (`etcd_id` set and etcd reachable).
- **Operational guard that already works:** with `seeds` = all members the fresh node waits (`SeedsSilent`/`SeedHasElectionState`, spec case 2). Today a grown cluster with seeds=self only gets an INFO log (`node.cr` `log_seeds_if_different`). Make that a WARN (or metric) and document "after growing, set seeds to all members"; CloudAMQP tooling should always render seeds = all nodes of the plan.

Recommendation: destination-id check now (small, kills the silent loss), seeds-mismatch WARN + docs, and explicit bootstrap or cluster id as the follow-up.

### etcd ISR tombstone (workstream C) and EtcdRunner vs `.raft_state`
- Where: `RaftRunner#lead` right after `update_isr(Set{@id})` (`raft_runner.cr:202`), i.e. once the raft ISR is committed on a majority, so every seed has either read the etcd ISR already or will get the raft log from the leader (a seed without a log ignores bootstrap once it has a membership, `core.cr:697`). Not in `node.cr`: etcd IO must stay off the raft execution context and never block or fail leadership; spawn it in the default context, best effort, retry with backoff, log once.
- Pitfalls: only write it when this cluster was migrated (a node had `etcd_id`, or `etcd_endpoints` explicitly configured), else every fresh raft cluster pokes localhost:2379; write with the configured `etcd_prefix`; the value must not parse as base36 in any old version (use e.g. `raft-migrated`, `-` is not a base36 digit; 2.11/2.12 verified by C, 2.9/2.10 not verified: must fail closed, not crash-loop silently); it blocks an intentional rollback to the etcd backend, so document `etcdctl del <prefix>/isr`; a concurrent etcd-backend leader still holding the lease could overwrite it, so it is not a fence on its own, only a guard against a later etcd start.
- EtcdRunner refusing when `.raft_state` has a log (snapshot_index > 0 or entries): yes, in `EtcdRunner` construction (`etcd_runner.cr:19`, or `Runner.create`), via `Raft::Storage#load`; a `.raft_state` without a log (never bootstrapped) must not block. Only protects 2.13+ binaries started with backend=etcd (e.g. `seeds` accidentally removed from the config); older binaries need the tombstone. Provide an explicit override/instruction for a deliberate rollback.

## Addendum 2: election deadlock with a stale voter ISR (workstream F)

**Repro:** spec `stale voter ISR deadlock (workstream F)` in `raft_review_spec.cr`. Node 2 has the committed ISR {1,2,3} at index 12, node 3 stopped at ISR {1} at index 10, and node 1 (the leader) is gone. This spec is written for the fixed behavior, so it **fails on raft-election** with no leader after 20 election timeouts and the term stuck at 4. It **passes with `isr_deadlock_fix.patch`**: 2 is elected in term 5.

**Cause:** `handle_request_vote` (`core.cr:714-731`) checks the candidate against the voter's own `latest_isr`, which can be stale. It sends a CatchUp only when `candidate_in_isr`. The stale voter can't campaign either (`may_campaign?`, `core.cr:909-915`). Confirmed.

**(1) Is "voter installs the candidate's newer log (CatchUp to the voter)" safe?** Yes for leader completeness and for the ISR rule, with the same argument `handle_catch_up` already relies on. A log is only adopted if it is strictly more up to date than the adopter's. Take the latest committed ISR entry C, committed in term T on a majority M. Every member of M has last term >= T. A log that is more up to date than such a member's has last term > T, or the same last term and is longer. Either way it contains C: an entry written by a leader of a term after T is in a log that holds every committed entry, and a same-term log extends the same leader's prefix. So members of M never lose C by adopting. Non-members may lose committed entries, but they were never needed for the majority intersection. Any winner needs a vote from a member of M. That member judges against C or an ISR entry after C. A later ISR entry either grows the set (its members were synced and acking before it was proposed) or shrinks it (the proposing leader confirms nothing until it commits). So nobody outside the committed ISR can be elected. Costs: an extra whole-log message per vote request, and the voter's log changes outside the leader's control.

**(2) Cleaner fix (recommended, prototyped):** a candidate campaigns only while its own latest ISR lists it (`may_campaign?`). When its log is strictly newer than the voter's, its ISR is at least as new as the voter's by the argument above. So the voter can accept the candidate on that basis, with no log transfer: `eligible = up_to_date && (candidate_in_isr || log_newer?) && ...`. Equal logs are identical (log matching), so the voter's own ISR check still applies there. An older candidate is still refused as not up to date. The patch is 1 condition plus a 3-line helper (`review/G/isr_deadlock_fix.patch`). It works for pre-vote and vote alike and adds no protocol change.
- Optional hardening: carry the candidate's latest ISR in RequestVote and check `msg.from` in it when the candidate's log is newer. This keeps a guard against a candidate whose own state is inconsistent; it needs a codec change.
- Verification with the patch: `raft_review_spec` + `core_spec` + `node_spec` gave 121 examples, 0 failures. The full clustering suite gave 340 examples, 0 failures (seed 2990). The existing "node outside the ISR can't win" specs still pass.
