# MQTT QoS 2 delivery and recovery

LavinMQ supports the MQTT 3.1.1 QoS 2 handshake in both directions. Each exchange uses PUBLISH, PUBREC, PUBREL and PUBCOMP. A persistent session can finish an exchange after retransmission, reconnection or takeover by another connection with the same client ID. The client must also preserve its side of the session. See [MQTT 3.1.1, sections 4.3.3, 4.4 and 4.6](https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/errata01/os/mqtt-v3.1.1-errata01-os-complete.html).

## What the guarantee covers

For live and retained messages, each matching subscription receives the lower of the publication QoS and its granted QoS. [Legacy retained entries](mqtt.md#retained-messages) use QoS 1 as the publication level. Overlapping filters can each produce a delivery. A second publication with a new packet ID is a separate exchange even if its payload is identical.

- **Publishing to LavinMQ.** The broker routes the message on PUBLISH. It waits for the durable destinations and persistent publisher state before sending PUBREC. While the ID awaits PUBREL, a repeated QoS 2 PUBLISH gets PUBREC without another delivery, even with DUP clear. The broker persists the release before PUBCOMP. An unknown or repeated PUBREL also gets PUBCOMP.
- **Receiving from LavinMQ.** For a persistent session the broker records the message and packet ID before sending PUBLISH. On PUBREC it waits for durable settlement before sending PUBREL. After reconnect it sends outstanding PUBREL packets first and resends unacknowledged PUBLISH packets with DUP and their original IDs. A repeated PUBREC gets another PUBREL. PUBCOMP frees the ID. If completion was lost in a crash, the client can receive another PUBREL.
- **Session lifetime.** Clean sessions discard unfinished exchanges when the connection ends. A persistent publisher creates a session on its first QoS 2 publish. Session Present stays set on reconnect even after that exchange finishes. A client that only publishes at QoS 0 or 1 and has no registered session gets Session Present cleared.

If a client sends PUBREC for an unknown ID, LavinMQ also replies with PUBREL and reserves the ID until PUBCOMP. A persistent session resends that PUBREL on reconnect while the session survives in memory. An unknown ID has no journal record, so this reservation ends on restart or failover.

The two directions have independent packet IDs. Reusing an inbound ID awaiting PUBREL for a QoS 1 PUBLISH, SUBSCRIBE or UNSUBSCRIBE closes the connection. A client that lost its state can repeatedly hit this error on reconnect. Recover the client state if possible. Starting a clean session discards the previous subscriptions, queued messages and pending exchanges.

[Permissions and session limits](mqtt.md) still apply. A topic permission denial acknowledges and drops the publication. Queue limits, purges and administrative deletion can remove messages. An offline session receives no QoS 0 messages. A Will that has yet to be published can be lost when the broker process exits abruptly.

## When a publisher retry can duplicate a delivery

The following assumes persistent sessions, synchronization enabled on every participating node, and intact storage. Routing to multiple destinations is not atomic.

| Interruption | What happens on retry |
| --- | --- |
| Routing stops partway through, or finishes before the broker records the receipt | No PUBREC. A retry can deliver another copy to destinations already reached. A destination error can have the same effect. |
| The broker process dies after recording the complete receipt, within the same OS boot | Recovery synchronizes earlier writes. The receipt suppresses another delivery even if PUBREC never arrived. |
| An in-sync follower is promoted in the same boot in which it synchronized | A complete receipt on that replica covers the earlier routing writes. If replication stopped during routing, the partial delivery window applies. |
| A host reboots or the broker cannot verify continuity of the writer or replica | A surviving receipt alone cannot prove that all destinations survived. If the publisher missed PUBREC and repeats PUBLISH, even a fully persisted message can be delivered again. |
| The publisher has received PUBREC | It continues with PUBREL. The broker answers PUBCOMP without routing again, including after a reboot. If PUBCOMP is lost, repeat PUBREL. |

## Storage failures and recovery

A failed enqueue to a required destination closes the QoS 2 publisher connection without PUBREC. Check broker logs and [session state](mqtt.md#pausing-a-session). Correct a temporary storage or capacity problem before resuming the session or reconnecting.

Before changing retained state or delivering any live copies, the broker checks for failed subscribers and for queues that would reject the QoS 2 publish through an `x-mqtt-topic` exchange. This includes copies from overlapping bindings. A known refusal leaves the prior retained value intact. An error opening the retained file stops delivery before the first live copy.

The checks do not reserve capacity. Bindings and queue contents can change, and a store can fail during delivery. For example, if A accepts a copy and B then fails, the broker has no receipt for the publication. After recovery a retry can leave two copies at A and one at B. The retained value may already have changed. A receipt written before B accepts the message could suppress the retry and lose B's copy.

An incomplete final journal write can be discarded. A corrupt complete record, an ambiguous write or a missing or unreadable message needed for an outstanding packet ID can make the affected session unavailable. A missing message might already have reached the client. Reassigning its ID could cause the client to discard a different message.

If LavinMQ cannot open an existing session's message store at startup, it keeps that session unavailable while other sessions can connect. This also applies to QoS 1 sessions. A queue count of zero in this state can mean the broker could not load the queue. Readable segments and acknowledgement files remain available for [replica synchronization](clustering.md#bulk-sync). A read error during transfer aborts the join. Correct the file permissions or storage fault and restart the broker to reopen the session.

Check the logs for the client ID. Preserve the affected files and correct the storage problem. A restart can recover an ambiguous write by replaying the journal. If the session remains unavailable, restore a consistent data directory with the broker stopped. Avoid editing individual message, acknowledgement or session files. Deleting the session discards queued messages, including messages already acknowledged to their publishers.

A failure of the shared persistence service can stop the broker. On a fatal sync error the broker tries to invalidate local evidence that receipts cover their destinations. A publisher retry may then deliver another copy even without a reboot. If the broker logs that it cannot invalidate this evidence, stop automatic restarts and check storage integrity before bringing the node back. An interrupted full replica synchronization must finish before the node can serve clients.

## Configuration and upgrades

| Setting | Default | Effect |
| --- | --- | --- |
| `[mqtt] max_awaiting_pubrel` | 65535 | Per-session limit on incoming QoS 2 IDs. At capacity, retransmissions and releases still work. A new ID closes the connection. |
| `[mqtt] max_inflight_messages` | 65535 | Per-session outgoing window. QoS 2 uses a slot until PUBCOMP. |
| `[main] sync` | true | Keep enabled on the leader and all followers for power-loss protection. |

Both MQTT limits accept values from 1 to 65535. With `sync=false`, reply ordering and replication waits still apply, but acknowledgements can precede disk persistence. A host failure can lose acknowledged messages or exchange state. After synchronization is re-enabled, the next MQTT persistence barrier also covers earlier unsynchronized writes on that broker. This cannot recover data already lost.

The retained topic index and raw payload files remain readable. QoS 0 and QoS 2 payloads have a companion `.msg.qos` file with the level and a payload checksum. Keep these files together when backing up the directory. An interrupted replacement can leave missing, incomplete or stale metadata. LavinMQ assumes QoS 1 if the metadata is absent, malformed or fails the checksum. An older writer replacing identical bytes at a different QoS cannot be detected.

Existing released data directories need no migration. An existing subscription granted QoS 1 keeps that grant until the client subscribes again.

### Downgrading

An in-place downgrade followed by an upgrade with persistent QoS 2 state is unsupported. Older brokers can leave journals and subscription data untouched. On returning to a newer version, an unsubscribe can be undone or a new message using an old packet ID can be acknowledged without delivery. LavinMQ cannot reliably detect that an older broker ran in between.

Before downgrading, stop new traffic, finish both directions of every exchange, drain the queues and back up the data directory. While still running the QoS 2 capable version, remove affected sessions, including persistent publishers, and reset the corresponding client state. Recreate subscriptions with supported QoS levels. If that is impractical, keep the backup isolated and use a separate data directory for the older broker. Never merge the directories.
