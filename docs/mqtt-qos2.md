# MQTT QoS 2 recovery

LavinMQ implements the four-packet handshake in both directions. Each direction has its own packet ID space. Exactly-once handling applies to one exchange within a session. A second matching subscription, application retry under another ID or new clean session can produce another delivery. See [MQTT 3.1.1 with Errata 01, sections 4.3.3, 4.4 and 4.6](https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/errata01/os/mqtt-v3.1.1-errata01-os-complete.html).

## Publishing to the broker

LavinMQ uses receiver Method B. It routes the PUBLISH immediately, then remembers the ID. An authorized publisher receives PUBREC only after routing succeeds and the publisher-confirm mechanism has covered the affected durable data. Topic permission denials follow the existing acknowledge-and-drop rule and also hold the ID. A held ID suppresses a repeat even if DUP is clear.

The old reader finishes its current operation before another connection with that client ID takes over. The replacement can request another PUBREC before the original drain finishes. The persister processes these requests in order. A late reply stays with the old socket.

| Interruption | Result for a persistent session |
| --- | --- |
| Before routing or during a partial fan-out | No PUBREC. The sender must retry. Destinations reached before the interruption may see another copy. |
| After routing, before a complete Received record | Same retry window. Retained writes and counters can also be repeated. |
| After Received, before the drain | An intact receipt from the same boot suppresses a retry. Recovery first synchronizes prior writes, including files absent from the new process's dirty list. Power loss requires stronger evidence. |
| After the drain, before PUBREC reaches the sender | A process restart or promotion of a current ordered replica retains the ID. After a reboot, losing the latest evidence can allow a duplicate even when the data survived. |
| After PUBREC reaches the sender | The sender continues with PUBREL. The broker answers PUBCOMP even if the ID is unknown. It never needs the body again. |
| During Released | The ID may still be held. Repeated PUBREL works in either state. PUBCOMP waits for the release to be durable, so a legitimate reuse cannot collide with the old receipt. |

Routing has no distributed transaction. A later enqueue failure also withholds PUBREC, even if an earlier destination accepted the message. A clean publisher loses its ID set when disconnected. A durable destination still participates in the acceptance barrier of a clean publication.

### Why there is a durable prefix

On power loss a session log can reach disk before a different queue's segment. Suppressing a retry based on that log alone could lose a message. After each successful synchronized batch the reply writer appends a cumulative **DurableThrough** record for the confirmed receipts before writing PUBREC. It uses the sequence at the confirm boundary, even when newer publishes have arrived. This marker requests no additional drain. It normally becomes durable with subsequent work. Releasing and reusing a packet ID creates a new sequence.

The marker supplies extra evidence when the OS boot identity has changed or is unavailable. After such a restart, recovery keeps only proven inbound receipts, preserves outbound obligations, and atomically replaces the log before using the new identity. A failed replacement leaves that session unavailable. A missing marker can cause a duplicate when the sender missed PUBREC. This is the remaining cost of using a single drain.

A follower applies the ordered replication stream. Receiving the receipt means the preceding routing writes reached that replica. After full synchronization the follower records its own boot identity in the node-local file `.replica-boot`. On promotion in that boot it can trust the ordered stream even when the leader's last marker is missing. Requiring the marker for every promotion would weaken duplicate suppression. Linux supplies the boot identity. Without reliable boot evidence recovery takes the conservative path.

## Delivering to a subscriber

The session owns one outbound ID table. A queued resend reserves its ID without occupying the delivery window until sent again. An outstanding PUBREL still occupies a slot. The broker replays outstanding PUBREL packets before sending new data.

| Event | Persistent evidence and recovery |
| --- | --- |
| First delivery | Append Sent with ID, segment and position. Synchronize before sending PUBLISH. A recovered binding with a live message replays with the same ID and DUP, even if the first socket write never started. |
| PUBREC | Append the queue position acknowledgement once. The broker waits for durability before PUBREL. A surviving acknowledgement or normally retired segment requires PUBREL only. Without that evidence it resends PUBLISH. |
| Duplicate PUBREC | Repeat PUBREL without deleting another message. |
| PUBCOMP | Append Complete and free the ID. The next durable send covers the record. A QoS 1 delivery also waits if a completion is outstanding. Losing an unsynced Complete can repeat PUBREL. |
| Purge or length limit removes a queued resend | Discard the body under the normal queue policy. A QoS 2 ID still requires PUBREL and PUBCOMP. |

An acknowledgement file remains until its segment removal is durable locally and on the in-sync followers. This includes retirement by a later QoS 0 or 1 deletion. Deferred cleanup failure does not retry an already appended acknowledgement. A failed delete before append pauses delivery. Resuming retries outstanding PUBRECs in order. Disconnect instead restores the original queued resend. An ambiguous acknowledgement write fails the store.

## Storage, compatibility and limits

- Existing session directories need no migration. Only persistent sessions using QoS 2 create a `qos2` journal. An empty publisher session needs no message segment or delivery fiber. Subscriptions keep the existing metadata, binding and segment formats. QoS 1 ID recovery remains in memory.
- The journal is a sparse 4 MiB mapping per open QoS 2 session. Each checksummed record uses 16 bytes. At capacity the broker rewrites the live records through a temporary file and durable rename. The old and replacement logs describe the same live state. Compaction, initial session declaration, recovery and segment retirement have separate synchronization costs.
- Recovery discards an incomplete suffix. Unsupported formats, an interior gap, an inconsistent message position or an ambiguous journal write make that session unavailable. Inspect the error before deleting the session, since deletion discards its state. An append failure after routing can require recovery and a retry. A global persister failure retains the broker's existing failure behavior.
- Publisher confirms require synchronization on each participating node for power-loss protection. With `sync=false`, protocol ordering and replication waits still apply. A skipped synchronization produces no new durable prefix. After re-enabling synchronization the next MQTT barrier covers previously unmarked writes.
- Queue policies, permissions, explicit deletions and clean-session lifetime still apply. The retained store keeps only bodies, so a replay can exceed the original publication QoS. Will lifetime is unchanged. An unpublished Will can be lost when the process exits abruptly.
- Older brokers cannot resume the new QoS 2 exchanges. Drain these exchanges before downgrading. An existing subscription previously granted QoS 1 remains at that grant until the client subscribes again.
