# MQTT

LavinMQ implements MQTT 3.1.0, 3.1.1 and 5.0 natively. MQTT clients connect directly to the dedicated MQTT port and use the protocol as-is; no plugin or external proxy is required. Internally, LavinMQ maps MQTT concepts onto its AMQP infrastructure (sessions become queues, subscriptions become bindings), but this is invisible to MQTT clients.

## Ports

| Protocol | Default Port | Config Key |
|----------|-------------|------------|
| MQTT | 1883 | `mqtt_port` |
| MQTTS | 8883 | `mqtts_port` |
| MQTT over WebSocket | via HTTP port (15672) | `http_port` |

Unix domain sockets are also supported via `unix_path` in the `[mqtt]` section. See [Configuration](#configuration) below.

## QoS Levels

| QoS | Supported | Behavior |
|-----|-----------|----------|
| 0 (at most once) | Yes | Fire and forget. Messages are not persisted for the session. |
| 1 (at least once) | Yes | Incoming publishes are acknowledged with PUBACK after the affected durable data is synced, unless synchronization is disabled. |
| 2 (exactly once) | Yes | Four-step handshake: PUBLISH, PUBREC, PUBREL, PUBCOMP. |

For incoming QoS 1 publishes, PUBACKs are sent in publish order after the broker finishes handling the publish and syncing its affected durable message and retained-message files. In a cluster, the broker also waits for the in-sync followers to acknowledge the replicated writes after synchronization. This uses the same persistence mechanism as [publisher confirms](publisher-confirms.md#durability-and-synchronization).

Waiting for disk synchronization makes QoS 1 throughput depend on disk latency and the number of publishes the client keeps in flight. QoS 0 does not wait for this synchronization. Setting `sync=false` in `[main]` (or using `--no-sync`) skips local disk synchronization; followers also skip synchronization if it is disabled in their own configuration. A PUBACK then provides no disk durability guarantee on those nodes.

A PUBACK acknowledges the broker's handling of a publish, not delivery to a subscriber. Session lifetime and subscriptions still determine whether messages are retained for later delivery; a publish denied by topic permissions is acknowledged and dropped as described below.

A PUBLISH with QoS 1 or 2, a SUBSCRIBE or an UNSUBSCRIBE must carry a non-zero packet ID. One with packet ID 0 closes the connection, and the Will is published.

A message is delivered at the lower of the QoS it was published with and the QoS of the subscription that matched it. Publishing at QoS 2 to a QoS 0 subscriber delivers at QoS 0, and publishing at QoS 0 to a QoS 2 subscriber delivers at QoS 0 as well. Retained messages follow the same rule, see [Retained Messages](#retained-messages).

### QoS 2 exactly-once

Exactly-once rests on remembering packet IDs, not messages. It applies per subscription: a client whose subscriptions overlap gets one copy of a message for each subscription that matches it, as MQTT 3.1.1 allows.

When a client publishes at QoS 2, LavinMQ records the packet ID, routes the message, and answers PUBREC once the message is persisted to disk, like a QoS 1 PUBACK. PUBACKs and PUBRECs are sent in the order the publishes arrived. A re-sent PUBLISH carrying an ID that is still recorded is answered with another PUBREC and is not routed a second time, which is what makes the delivery exactly-once. The client's PUBREL releases the ID and is answered with PUBCOMP. A PUBREL for an ID LavinMQ is not holding is answered with PUBCOMP as well, so a client whose PUBCOMP was lost can always complete the exchange.

When LavinMQ delivers at QoS 2, the packet ID stays outstanding across both round trips. The message itself is released at PUBREC, since the subscriber owns it from that point and it must never be sent again; the ID alone is held until PUBCOMP. `max_inflight_messages` therefore bounds outstanding *packet IDs* rather than outstanding messages, and a QoS 2 subscriber reaches that bound at a lower message rate than a QoS 1 one.

For durable sessions (`clean_session=false`) the QoS 2 packet IDs held in both directions are persisted in a per-session `packet_ids.log`, created the first time the session uses QoS 2, and replicated to followers, so an unfinished exchange resumes after a broker restart or a failover. The broker releases the log's memory mapping when the client disconnects and after loading the log at startup. It keeps outstanding packet IDs in memory and maps the file again on the next write. Each mapped log counts once towards `vm.max_map_count`. Clean sessions keep this state in memory only.

An inbound PUBREC waits for one persister sync covering both the routed message and its packet ID record. PUBCOMP waits for the release record. For a durable subscriber, an outbound PUBLISH waits for its packet ID record and PUBREL waits for the deletion recorded at PUBREC. QoS 0 and QoS 1 are unaffected. Outbound QoS 2 deliveries to a durable session share a single sync in batches of up to 128. With `sync = false` the broker still waits for the persister and the in-sync followers but skips local disk synchronization. After a restart or failover, the first sync covers the whole filesystem, so writes the previous broker process left in the page cache are durable before anything relies on them.

The inbound packet ID is recorded as soon as the message is routed, before the next packet from the client is read. If the broker process dies (for example `kill -9` or the OOM killer), both writes survive in the operating system's page cache, so a re-sent PUBLISH is answered without being routed again. A follower receives the writes in the same order, so after a failover it never holds an ID without its message. A re-send is routed a second time only if the broker crashes during the routing itself, before the ID is recorded, or, after a failover, if the follower received the message but not yet its ID record.

A power loss, kernel panic or hard reset of the host can drop the page cache, and with it the order of the two writes, until the PUBREC's sync makes both durable. So when LavinMQ starts after the host rebooted, it releases the inbound packet IDs held for persistent sessions instead of trusting them: a client that had its PUBREC sends PUBREL, which is answered with PUBCOMP either way, and one that did not re-sends the PUBLISH, which is routed. That can deliver a message twice but never loses one. LavinMQ tells a reboot from a restart by the kernel's boot ID, which it keeps in `.boot_id` in the data directory; when it cannot tell, for example on systems without `/proc/sys/kernel/random/boot_id` or when `.boot_id` is missing, it handles the start as a reboot.

A client with `clean_session=false` must keep its QoS 2 state across reconnects. If it loses it between PUBREC and PUBREL, for example on a reboot, its next PUBLISH under that packet ID is taken for a re-send and not routed, as [MQTT-4.3.3-2] requires. Clients that cannot keep their state should use `clean_session=true` or QoS 1.

A publisher may hold at most `max_awaiting_pubrel` QoS 2 packet IDs between PUBLISH and PUBREL. The default, 65535, is every packet ID, so a compliant client never reaches it. Each held ID costs up to about 32 bytes of memory, so at the default a publisher that never sends PUBREL can hold about 2 MB. A lower value bounds that; going over it closes the connection. MQTT 5.0 clients are told the limit as Receive Maximum and get a DISCONNECT with reason `0x93` (Receive Maximum exceeded). Set it no lower than the number of QoS 2 messages your clients keep in flight: a client re-sends its whole window on reconnect before it can send a PUBREL, so one with a larger window goes over the cap again on every reconnect and never gets back in.

### Acknowledging with the wrong packet type

A QoS 2 delivery is settled by PUBREC [MQTT-4.3.3-3] and a QoS 1 delivery by PUBACK. Acknowledging one with the other, or sending PUBCOMP before PUBREC, is a protocol violation, so the connection is closed [MQTT-4.13.1-1] and the client's Will is published, which [MQTT-3.1.2-8] requires for any close that does not follow a DISCONNECT. A client that cannot complete the QoS 2 handshake should subscribe at QoS 1 rather than QoS 2.

A PUBREC, PUBCOMP or PUBREL for a packet ID the session has no record of is treated differently: the connection stays open. A PUBREL is answered with PUBCOMP, as described above, and a PUBREC with PUBREL, the answers that let the client release the ID; a PUBCOMP is ignored. The ID of an unknown PUBREC is not reused until its PUBCOMP, but it does not count towards `max_inflight_messages`. A PUBREC for an ID that a requeued message is waiting to be re-sent under is not answered, since releasing that ID would make the client take the re-sent PUBLISH for a new message. For a durable session the QoS 2 IDs survive a broker restart, but the broker can still meet IDs it has no record of: for a clean session, for QoS 1 (whose IDs are not persisted), and for a session that no longer exists, for example one that was deleted. [MQTT-4.4.0-1] has a resuming client re-send its PUBLISH and PUBREL packets, so such a client legitimately arrives with IDs the broker has no record of. That is a limitation of the broker rather than an error by the client. PUBACK is not covered by this: nothing in the protocol re-sends one, so an unknown ID there closes the connection like any other protocol violation.

## Sessions

Each MQTT session is implemented as an internal AMQP queue named `mqtt.<client_id>`. The queue holds the session's pending QoS 1 and QoS 2 messages and tracks subscriptions as bindings. This is an implementation detail of how LavinMQ stores session state. MQTT clients never see the queue directly, but it explains why session names share the `mqtt.` prefix and why durability and lifetime follow the AMQP queue model.

Every connection has a session, which holds the client's inbound QoS 2 state as well as its subscriptions and pending messages. A session becomes a queue only when it needs one: at its first SUBSCRIBE, for a persistent session at its first QoS 2 PUBLISH, since its held packet IDs must survive a restart, or when a connection closes with a will that waits out a Will Delay Interval on a session that outlives the connection. A client that only publishes at QoS 0 or QoS 1, or a clean session that only publishes, creates no queue, files or memory mappings. Only a persistent session that became a queue is reported as present on reconnect [MQTT-3.2.2-2]; one that held no state is not. Deleting the session queue, for example over the HTTP API, closes the client's connection; a reconnect gets a new, empty session. A durable session that publishes at QoS 2 keeps its `packet_ids.log`, see [QoS 2 exactly-once](#qos-2-exactly-once).

### Clean Sessions

When a client connects with `clean_session=true`:

- Any existing session for the client ID is deleted
- A new transient (auto-delete) session is created
- Subscriptions and unacknowledged messages are discarded on disconnect

### Persistent Sessions

When a client connects with `clean_session=false`:

- The session persists across disconnections, once it is a queue, see [Sessions](#sessions)
- Subscriptions are preserved
- Unacknowledged QoS 1 and QoS 2 messages are requeued and redelivered on reconnect, under the packet IDs the client already holds and with the `dup` flag set
- QoS 2 deliveries that reached PUBREC but not PUBCOMP have no message left to resend, so their PUBREL is re-sent instead, under the original packet ID [MQTT-4.4.0-1]
- The session queue is durable

QoS 1 packet IDs are not persisted. A QoS 1 message is re-sent under its original ID across a reconnect within the same process, but after a broker restart it is redelivered under a new ID. For a durable session the QoS 2 IDs are restored after a restart: an unacknowledged QoS 2 message is re-sent under its original ID with `dup` set, and one that is past PUBREC has its PUBREL re-sent. See [QoS 2 exactly-once](#qos-2-exactly-once). If a `max-length` policy or a purge discards a message the session still owes, a QoS 1 packet ID is forgotten along with it, while a QoS 2 one stays held and its PUBREL is sent, since the client may hold that ID until then; the messages that remain keep theirs.

A persistent session whose state cannot be loaded at startup, for example an unreadable `packet_ids.log`, is closed and logged instead of stopping the rest of the vhost from loading. A persistent CONNECT to a closed session is answered with CONNACK return code 3 (server unavailable). A clean CONNECT, or deleting the session queue, replaces it with an empty session.

### Session Expiry (MQTT 5.0)

MQTT 5.0 splits `clean_session` in two. Clean Start decides whether an existing session is discarded at CONNECT, and the Session Expiry Interval decides how long the session outlives its connection:

- `0`, or no interval at all, ends the session when the connection closes (§3.1.2.11.2). A v5 client that wants a persistent session must send an interval, unlike a 3.1.1 client with `clean_session=false`
- A non-zero interval keeps the session for that many seconds after the connection closes. A reconnect within the interval resumes it and stops the clock; the next disconnect starts a new one
- `4294967295` (`0xFFFFFFFF`) never expires, like a 3.1.1 persistent session
- A reconnecting client's interval replaces the stored one, and a DISCONNECT may name a new interval. Changing `0` to non-zero on DISCONNECT is a protocol error (§3.14.2.2.2)

Clean Start 1 with a non-zero interval discards the old session and persists the new one. The interval is stored with the session, but the time left is not: after a broker restart a session gets its full interval again from boot.

### Session Takeover

If a client connects with a client ID that already has an active connection, the existing connection is closed and the new client takes over the session. An MQTT 5.0 client on the old connection gets a DISCONNECT with `0x8E` (Session taken over) first [MQTT-3.1.4-3]. The old connection's will is published as described in [Will Messages](#will-messages), so it is held back only when the new connection resumes the session within the will's delay.

### Deleting a Session

A session can be deleted like a queue, through the HTTP API, the management UI or `lavinmqctl`. This disconnects its client, and the client's Will is published. The session's subscriptions are deleted with it, so the client must subscribe again after it reconnects.

### Session Limits

Sessions that are queues count towards the vhost's `max-queues` [limit](vhosts.md#vhost-limits), together with AMQP queues: a clean one while its client is connected, a persistent one until it is deleted. A CONNECT is never refused for the limit. A SUBSCRIBE whose session would become a queue past it is answered with Failure (`0x80`) for every topic. A persistent session's first QoS 2 PUBLISH past the limit, or without that permission, closes the connection and publishes the client's Will, since MQTT 3.1.1 has no way to refuse a single publish. The client re-sends that PUBLISH when it reconnects [MQTT-4.4.0-1], so it is disconnected again, and its Will published again, on every reconnect until the limit or its permissions allow the session to become a queue. A persistent client reconnecting to its existing session, or a client taking over its own connection, consumes no new queue.

AMQP clients and the HTTP API cannot create queues with the `mqtt.` prefix, but a definitions import can. If a queue that is not an MQTT session already has the name `mqtt.<client_id>`, a CONNECT with that client ID is answered with a CONNACK carrying return code 2 (identifier rejected) and the socket is closed, until that queue is removed.

### Message Delivery

- QoS 0 messages are not enqueued if no consumer (client) is currently connected to the session
- QoS 1 and QoS 2 messages are stored in the session queue and tracked with packet IDs
- Unacknowledged messages are requeued when a persistent session client disconnects or a new client takes over, and keep their packet IDs for the redelivery. For clean sessions, unacknowledged messages are discarded.

### Pausing a Session

A session can be paused and resumed like a [queue](queues.md#queue-states), through `PUT /api/queues/:vhost/mqtt.<client_id>/pause` and `/resume`, the management UI and `lavinmqctl`. Both need `configure` permission on `mqtt.<client_id>`. A paused session delivers nothing, but its client stays connected and messages routed to it are still stored. The pause is kept when the broker restarts.

A session whose message store fails is handled like a [queue's](queues.md#message-store-errors). After a temporary error it's paused, with the `paused_reason` `store_error`: fix the cause and resume it. If its message data can't be read, its state is `failed` and a resume is refused. Messages routed to a failed session are dropped, and their publishers still get a PUBACK. [Delete the session](#deleting-a-session) to recover.

If the broker cannot record a deletion at PUBREC, resuming the session retries the deletion before sending PUBREL. If a purge or queue limit encounters the same error, the message stays in the queue. Resume the session to enforce the limit again or retry the purge.

If replication or segment cleanup fails after the broker has written the acknowledgement, it closes the affected session to avoid recording the same deletion twice. Fix the underlying problem and restart the broker to recover the persistent session.

### Downgrading

LavinMQ versions without QoS 2 support close the connection on a PUBREL. A persistent client in the middle of a QoS 2 publish re-sends its PUBREL on every reconnect [MQTT-4.4.0-1], so it is disconnected, and its Will published, each time. Before downgrading after clients used QoS 2, delete their persistent sessions, or have those clients connect once with `clean_session=true`. Those versions deliver messages stored for a QoS 2 subscription at QoS 1.

The older version ignores a session's `packet_ids.log`. If the session survives the downgrade, upgrading again restores the packet IDs it held then, unless the host rebooted in between. A client that no longer holds one of those IDs has its next QoS 2 publish under that ID acknowledged but not routed. A session deleted or cleaned on the older version leaves no such file.

## Will Messages

A client can register a will at CONNECT. LavinMQ publishes it when the connection closes without a DISCONNECT, for example on a network failure, a keepalive timeout or a protocol error [MQTT-3.1.2-8]. A DISCONNECT with reason `0x00` discards it; on MQTT 5.0, DISCONNECT with `0x04` (Disconnect with Will Message) or any error reason code publishes it.

On MQTT 5.0 the will can carry the same properties as a PUBLISH, and they reach the subscribers. It can also carry a Will Delay Interval. LavinMQ then waits that many seconds before publishing it, or until the session ends, whichever comes first. A connection that resumes the session within the delay cancels it [MQTT-3.1.3-9]. So:

- A session that ends with its connection (Session Expiry Interval `0`) publishes the will at once
- A will delay longer than the session expiry publishes the will when the session expires, which a client can use to be told about the expiry
- A takeover with Clean Start `1` ends the old session, so the old connection's will is published; a takeover with Clean Start `0` resumes it and cancels a delayed will

A will waiting out its delay is held in memory only, so a broker restart or a failover drops it.

## Connection Limits

The `max-connections` vhost limit applies to MQTT connections as well as AMQP ones. When the vhost is at its cap, a CONNECT is answered with a CONNACK carrying return code 3 (server unavailable) and the socket is closed. A client reconnecting with a client ID that already has an active connection is still accepted, because [session takeover](#session-takeover) replaces that connection instead of adding one. See [Connections](connections.md#connection-limits).

## Retained Messages

Retained messages are stored per topic and delivered to new subscribers upon subscription.

- When a message is published with the retain flag set, it is stored in the retain store, with its QoS, its MQTT 5.0 properties and its publish time
- When a client subscribes to a topic, any matching retained message is delivered immediately, at the lower of the QoS it was retained with and the QoS of the subscription [MQTT-3.8.4-8]
- A retained message's Message Expiry Interval counts down from when it was published, and an expired one is not delivered
- Publishing a retained message with an empty payload clears the retained message for that topic
- Retained messages are replicated across cluster nodes

The retain store files changed format in this version: each message is written as `<md5>.rmsg`. Files in the old payload-only `.msg` format are still read, as QoS 1, and are replaced the next time their topic is retained. A downgrade to an older version does not read `.rmsg` files, so it loses every message retained since the upgrade.

On MQTT 5.0 a subscription can also control retained messages, see [Subscription Options](#subscription-options).

## Topic Matching

MQTT topics use `/` as a level separator. LavinMQ supports the standard MQTT wildcards:

- `+` — matches exactly one topic level
- `#` — matches zero or more topic levels (must be the last character)

Examples:
- `sensor/+/temperature` matches `sensor/room1/temperature` but not `sensor/room1/sub/temperature`
- `sensor/#` matches `sensor/room1/temperature` and `sensor/room1/sub/anything`
- `sensor/#` also matches `sensor`, because `#` includes the parent level

A filter that starts with `#` or `+` does not match a topic that starts with `$`. To get messages on `$` topics, subscribe to a filter that starts with the `$` level, for example `$SYS/#`.

## MQTT 5.0

A client chooses the protocol version in its CONNECT, and versions can be mixed on the same broker. A message published by a 5.0 client reaches a 3.1.1 subscriber without its properties.

### Properties

The PUBLISH properties Payload Format Indicator, Message Expiry Interval, Content Type, Response Topic, Correlation Data and User Properties are passed through to 5.0 subscribers unchanged, with user properties in their original order. The Payload Format Indicator is passed on but not validated.

The Message Expiry Interval is enforced: a message that expires before delivery starts is dropped, and a delivered one carries the time it has left [MQTT-3.3.2-5] [MQTT-3.3.2-6]. Expired messages are removed when they reach the head of the session, so until then they still count towards the session's message count and `max-length`.

### Subscription Options

Each topic filter in a 5.0 SUBSCRIBE carries three options, which are kept with the subscription, also across a restart:

- **No Local**: the client does not receive its own publishes on this subscription [MQTT-3.8.3-3]
- **Retain As Published**: deliveries keep the retain flag they were published with, instead of having it cleared [MQTT-3.3.1-12]
- **Retain Handling**: `0` sends matching retained messages at every SUBSCRIBE, `1` only when the subscription is new, `2` never [MQTT-3.3.1-9] [MQTT-3.3.1-10] [MQTT-3.3.1-11]

### Reason Codes

Acknowledgements carry a reason code. PUBACK and PUBREC answer `0x10` (No matching subscribers) when nothing received the message and `0x87` (Not authorized) when a permission check denied it. The PUBCOMP and PUBREL answering a PUBREL or PUBREC for an [unknown packet ID](#qos-2-exactly-once) carry `0x92` (Packet Identifier not found), and a PUBREC with a failure reason code for an unknown ID is not answered. SUBACK and UNSUBACK carry one code per topic filter. On a protocol error, LavinMQ sends a DISCONNECT with the reason before closing the connection, for example `0x81` (Malformed Packet) or `0x82` (Protocol Error). A keepalive timeout closes with `0x8D` (Keep Alive timeout).

A CONNECT that is refused is answered with the 5.0 reason code, for example `0x88` (Server unavailable) where the [session](#session-limits) or [connection](#connection-limits) limits above say return code 3, and `0x85` (Client Identifier not valid) where they say return code 2.

### Flow Control and Packet Size

- **Receive Maximum**: LavinMQ sends a client no more unacknowledged QoS 1 and QoS 2 messages than the client's Receive Maximum, or `max_inflight_messages` if that is lower [MQTT-3.3.4-9]. LavinMQ advertises `max_awaiting_pubrel` as its own Receive Maximum. A client with more QoS 2 publishes awaiting PUBREL is disconnected with `0x93`; QoS 1 publishes count towards the client's quota but LavinMQ does not enforce that part
- **Maximum Packet Size**: LavinMQ never sends a client a packet larger than the client's Maximum Packet Size [MQTT-3.1.2-24]. A PUBLISH that is too large is dropped for that client only; any other packet that would be too large closes the connection, so a client with a limit below the size of the CONNACK (about 21 bytes) cannot connect. LavinMQ advertises `max_packet_size` as its own limit
- **Assigned Client Identifier**: a client that connects with an empty client ID gets one assigned, and it is returned in the CONNACK

### Unsupported Features

These optional features are advertised as unavailable in the CONNACK, and a client that uses one anyway is disconnected with the matching reason code:

| Feature | CONNACK advertises | Reason code when used |
|---------|--------------------|-----------------------|
| Topic aliases | `Topic Alias Maximum` 0 | `0x94` (Topic Alias invalid) |
| Shared subscriptions (`$share/`) | `Shared Subscription Available` 0 | `0x9E` (Shared Subscriptions not supported) |
| Subscription identifiers | `Subscription Identifiers Available` 0 | `0xA1` (Subscription Identifiers not supported) |
| Enhanced authentication (AUTH) | none | CONNACK `0x8C` (Bad authentication method) |

LavinMQ does not send Reason Strings, User Properties on acknowledgements, Server Keep Alive or a Server Reference.

## MQTT-AMQP Bridge

Internally, MQTT is implemented on top of LavinMQ's AMQP infrastructure:

- A dedicated MQTT exchange handles topic routing
- Each MQTT session is an AMQP queue
- MQTT subscriptions are bindings on the MQTT exchange
- The MQTT topic is used unchanged as the routing key: `/` is not translated to `.`, also not for messages delivered to AMQP consumers through an [`x-mqtt-topic` exchange](#consuming-mqtt-messages-over-amqp)
- Message properties are mapped between protocols (e.g., `delivery_mode` maps to QoS, `mqtt.retain` header tracks retain flag)
- MQTT 5.0 PUBLISH properties are carried as `mqtt.*` headers, not mapped onto AMQP properties, so an AMQP consumer sees them as headers. An AMQP queue bound to an MQTT topic does not apply the Message Expiry Interval

## Consuming MQTT Messages over AMQP

An exchange of type `x-mqtt-topic` makes MQTT publishes available to AMQP consumers. Declare one, then bind queues to it with MQTT topic filters as binding keys:

```
exchange.declare  name=sensors  type=x-mqtt-topic  durable=true
queue.declare     name=sensor-readings  durable=true
queue.bind        queue=sensor-readings  exchange=sensors  routing_key=sensors/+/temp
```

Every MQTT publish whose topic matches `sensors/+/temp` is delivered to `sensor-readings`. The AMQP message has the exchange's name as exchange, the MQTT topic as routing key with its `/` separators intact, the MQTT payload as body and `delivery_mode` 2. The MQTT publisher needs no change; a QoS 1 PUBACK or QoS 2 PUBREC is sent once the message is persisted in the AMQP queue as well.

- The exchange is always internal, so AMQP clients cannot publish into it
- It only routes MQTT publishes. A message dead-lettered into it, as into `mqtt.default`, is dropped, and the queue logs a warning
- It can't be delayed: MQTT publishes carry no `x-delay`, so `x-delayed-exchange` with any value but `false` is refused with `PRECONDITION_FAILED` over AMQP and `400` over the HTTP API, and a definitions import containing it is refused as a whole
- Binding keys use MQTT filter syntax and follow the same rules as a SUBSCRIBE: `#` only as the last level, `+` only as a whole level. A malformed filter is refused with `PRECONDITION_FAILED` over AMQP and `400` over the HTTP API
- An `x-mqtt-topic` exchange carries all MQTT traffic in the vhost, so declaring one also needs read permission on `mqtt.default`. Binding to it needs read permission on the exchange and write permission on the queue. [Topic permissions](#topic-permissions) are not applied to AMQP destinations: read on an `x-mqtt-topic` exchange gives all MQTT topics in the vhost, so grant it with care
- [Retained messages](#retained-messages) are not replayed when a binding is created
- Exchanges can be bound too, see [MQTT Topic Exchange](exchanges.md#mqtt-topic-exchange)
- `mqtt.default`, the exchange MQTT publishes go through, can't be the source or destination of an exchange-to-exchange binding. Such a bind, or an unbind with `mqtt.default` as source, is refused with `ACCESS_REFUSED` over AMQP, which closes the channel, and `403` over the HTTP API. Bind an `x-mqtt-topic` exchange instead

## Configuration

| Config Key | Section | Default | Description |
|-----------|---------|---------|-------------|
| `bind` | `[mqtt]` | `127.0.0.1` | Bind address for MQTT |
| `port` | `[mqtt]` | `1883` | MQTT listen port |
| `tls_port` | `[mqtt]` | `8883` | MQTT over TLS port |
| `unix_path` | `[mqtt]` | (empty) | Unix socket path |
| `max_inflight_messages` | `[mqtt]` | `65535` | Max outstanding packet IDs per session, must be at least `1`. A QoS 2 delivery holds its ID until PUBCOMP |
| `max_awaiting_pubrel` | `[mqtt]` | `65535` | Max QoS 2 packet IDs a publisher may hold between PUBLISH and PUBREL, must be at least `1`. The default is every packet ID, so only a lower value can be exceeded. Going over it closes the connection, as MQTT 3.1.1 has no way to reject a single publish. Advertised to MQTT 5.0 clients as Receive Maximum |
| `max_packet_size` | `[mqtt]` | `268435455` | Max MQTT packet size in bytes |
| `default_vhost` | `[mqtt]` | `/` | Default vhost for MQTT connections |
| `client_id_validation` | `[mqtt]` | `none` | Validate client_id against the username: `none` or `username` |

## Topic Permissions

Topic permissions restrict which topics a user's MQTT clients can publish to and receive from. They are defined as permission groups on a vhost.

- A client can only publish to or receive on topics granted by a matching rule
- Every vhost starts with a group named `default`. Its member is `*` and its single rule `#` grants read and write, so any authenticated client can publish and subscribe to any topic. A vhost created by a definitions import is the exception, see [Definitions](#definitions)
- To lock a vhost down, delete the `default` group or narrow its rule. Groups added next to an intact `default` group grant nothing new, because the `default` group already grants everything
- A vhost with no groups denies every topic
- There is no administrator bypass
- A user still needs a permission entry on the vhost to connect
- The `permission_check_enabled` option under `[mqtt]` adds the AMQP permission check in front of the topic check, see [Upgrading](#upgrading)

### Groups

A permission group has a name, a list of members and a list of rules.

```json
{
  "name": "devices",
  "vhost": "/",
  "members": ["alice"],
  "rules": [
    { "identifier": "own-chat", "pattern": "chat/{client_id}/#", "read": true, "write": true }
  ]
}
```

- Group names consist of alphanumerics, hyphens and underscores, at most 255 characters
- Members are usernames. Every connection that authenticates as a member gets the group's rules, so a user with many devices is one member
- The member `"*"` applies the group to every authenticated user
- A user in several groups gets the rules of all of them
- A member name must match the user name as shown in the connections list. For OAuth users that is the claim selected by `preferred_username_claims`
- Each rule has an identifier, a topic filter pattern and `read` and `write` flags
- Rule identifiers consist of alphanumerics and hyphens and are unique within the group. The HTTP API addresses a rule by its identifier

### Patterns

Patterns are MQTT topic filters. They use the `+` and `#` wildcards with subscription semantics, so a rule for `a/#` also grants `a`.

A pattern can contain `{client_id}` as a whole topic level. It is replaced with the client ID of the connection being checked, so one rule gives each of a user's devices its own subtree:

- `chat/{client_id}/#` grants `chat/thermo-1/#` to a device connected as `thermo-1`
- The same rule grants `chat/gate/#` to a device connected as `gate`
- A client ID that contains `/`, `+` or `#` never matches a topic level, so rules with `{client_id}` never match for that connection

The client ID has no other role. Membership is decided by the authenticated username, which the client cannot choose.

### Enforcement

- Publish: the connection needs a write rule for the topic. A denied publish is dropped, a QoS 1 publish is still acknowledged with PUBACK and a QoS 2 one with PUBREC (on MQTT 5.0 with reason `0x87`, Not authorized), and the connection stays open
- Subscribe: always accepted. Read is enforced when a message is accepted into the session, so a subscription to a filter the user cannot read receives no messages. This matches Mosquitto
- Will: the connection needs a write rule for the will topic, otherwise the will is dropped
- Denials are logged at debug level
- Changes to groups take effect immediately, also for connected clients

Read is checked once per message, when the message is accepted into the session, not when it is delivered to the client. A message accepted before read was revoked is still delivered after the revocation. Messages published after the revocation are not.

### Sessions

A session is checked with the username of the client that last attached to it. This also covers messages that arrive while the device is offline.

- The session stores that username on disk, so a session restored after a restart keeps its member rules until the device reconnects
- When another user takes over the session (see [Session Takeover](#session-takeover)), new messages are checked against the new user
- Messages already queued under the previous user are still delivered

### HTTP API

| Method | Path | Description |
|--------|------|-------------|
| GET | `/api/mqtt/permission-groups` | List group summaries on all vhosts |
| GET | `/api/mqtt/permission-groups/{vhost}` | List group summaries on a vhost |
| GET | `/api/mqtt/permission-groups/{vhost}/{name}` | Get one group summary |
| PUT | `/api/mqtt/permission-groups/{vhost}/{name}` | Create an empty group (no request body) |
| DELETE | `/api/mqtt/permission-groups/{vhost}/{name}` | Delete a group with all its members and rules |
| GET | `/api/mqtt/permission-groups/{vhost}/{name}/members` | List the members of a group |
| PUT | `/api/mqtt/permission-groups/{vhost}/{name}/members/{username}` | Add a member |
| DELETE | `/api/mqtt/permission-groups/{vhost}/{name}/members/{username}` | Remove a member |
| GET | `/api/mqtt/permission-groups/{vhost}/{name}/rules` | List the rules of a group |
| PUT | `/api/mqtt/permission-groups/{vhost}/{name}/rules/{identifier}` | Add or replace a rule; body `{"pattern": "...", "read": bool, "write": bool}` |
| DELETE | `/api/mqtt/permission-groups/{vhost}/{name}/rules/{identifier}` | Remove a rule |

- All routes require the administrator tag
- A group summary has `name`, `vhost`, `member_count` and `rule_count`
- The members route returns one object per member: `{"username": "..."}`
- The group list routes and the members route accept `page`, `page_size`, `name` with optional `use_regex=true`, `sort`, `sort_reverse` and `columns`, like the other list endpoints
- The rules route returns the full rule list with `identifier`, `pattern`, `read` and `write` per rule

Example: allow every user to use only its own device subtrees under `chat/`.

```sh
curl -u admin:pw -X PUT localhost:15672/api/mqtt/permission-groups/%2f/devices
curl -u admin:pw -X PUT localhost:15672/api/mqtt/permission-groups/%2f/devices/members/%2A
curl -u admin:pw -X PUT localhost:15672/api/mqtt/permission-groups/%2f/devices/rules/own-chat \
  -H 'Content-Type: application/json' \
  -d '{"pattern": "chat/{client_id}/#", "read": true, "write": true}'
```

Permission changes are saved to disk before becoming active. If saving fails, the request fails and the previous permissions remain active, including when attempting to revoke access.

### Definitions

Groups are stored per vhost in `mqtt_permissions.json` and are included in definitions export and import under the `mqtt_permissions` key. The file is written when the vhost is created, so it always holds the groups that are in effect, including the `default` group.

An import adds groups and replaces groups with the same name. It never deletes a group, like for users and policies, so importing definitions into an existing vhost keeps its `default` group. To lock that vhost down, delete or narrow its `default` group. `load_definitions` also skips groups whose name already exists on the vhost.

A vhost created by an import only gets the `default` group if the definitions have no `mqtt_permissions` key. With the key, which every export has, the vhost gets only the groups the definitions list for it, so a vhost exported without groups is imported locked down. Definitions from before topic permissions have no such key, and their vhosts stay open.

Definitions imports save and apply permission groups together per vhost; a failure on one vhost does not undo changes already saved for another.

Definitions generated from a data directory include the groups in `mqtt_permissions.json`. If the file is missing, the generator includes the `default` group, which the server creates when it loads the vhost.

### Upgrading

- A vhost without `mqtt_permissions.json` gets the `default` group, which is written to that file at once, so an upgraded server keeps every topic open until an operator locks a vhost down
- The `permission_check_enabled` option under `[mqtt]` is unchanged. When it is set, a publish needs write permission on the `mqtt.default` exchange, and a subscribe needs read permission on that exchange and write permission on the `mqtt.<client_id>` session queue. The topic check runs after this check. A client that fails it is disconnected, except on MQTT 5.0, where a denied QoS 1 or 2 publish is answered with reason `0x87` (Not authorized) and a denied subscribe with a SUBACK of `0x87`, and the connection stays open. A denied QoS 0 publish on MQTT 5.0 gets a DISCONNECT with `0x87`. A persistent session's first QoS 2 PUBLISH, which makes it a queue, needs the same write permission on `mqtt.<client_id>`, see [Session Limits](#session-limits)
- A persistent session that existed before the upgrade has no stored username until its device reconnects once. Until then it is checked against `"*"` rules only

## Authentication

MQTT clients authenticate using the CONNECT packet's username and password fields. These are validated against the same authentication chain as AMQP (local users, OAuth2). For OAuth2, the password field carries the JWT token.

The username field can include a vhost using the format `vhost:username`. If no colon is present, `default_vhost` is used.

### Client ID Validation

By default any client_id of at most 250 bytes is accepted. Since the client_id is chosen freely by the client, it cannot be trusted for identity purposes on its own. The `client_id_validation` setting ties it to the authenticated username:

- `username`: the client_id must be equal to the username

A CONNECT with a non-conforming client_id is rejected with return code 2 (identifier rejected) and the connection is closed. An empty client_id is automatically assigned a conforming one. When the username includes a vhost (`vhost:username`), the client_id is validated against the username part only.

Note that connecting with a client_id already in use takes over that session, so `username` mode limits each user to one connection at a time.

## Limitations

- MQTT 5.0 topic aliases, shared subscriptions, subscription identifiers and enhanced authentication are not supported, see [Unsupported Features](#unsupported-features).
- A will waiting out its Will Delay Interval, and the time left on a session's expiry, are not persisted: a broker restart drops the will and restarts the session's expiry clock.
- QoS 2 state of a clean session is held in memory only, so it is lost with the session. For a durable session the packet IDs are persisted and replicated, see [QoS 2 exactly-once](#qos-2-exactly-once). The state is gone for a clean session and for a deleted session. In that case a re-sent PUBLISH is routed a second time and that message degrades to at-least-once. A re-sent PUBREL is always answered with PUBCOMP and completes normally.
- A QoS 2 PUBLISH that was recorded but not yet sent when its subscriber reconnects is sent to the new connection with DUP=1, although it is its first send. Exactly-once still holds, since the subscriber dedupes on the packet ID. After a restart DUP=1 is correct: the broker cannot know whether a recorded PUBLISH went out.
- After the host reboots, a persistent publisher's QoS 2 messages that had not completed their PUBREC can be routed twice, see [QoS 2 exactly-once](#qos-2-exactly-once). A process crash can cause this only for a publish it interrupts between routing and recording the ID. A failover can cause it only for a publish whose ID record had not reached the follower. Where LavinMQ cannot tell a reboot from a restart, it treats every restart as a reboot.
- A subscriber that answers PUBREC and never PUBCOMP holds its packet ID indefinitely. Enough of them fill the session's in-flight window and delivery to that session stops until the client completes the exchanges or the session is deleted. Nothing times these out, and MQTT 3.1.1 mandates no timeout.
- Federation and shovels operate at the AMQP layer. There is no MQTT-level bridging between brokers.
- An AMQP publisher cannot reach MQTT subscribers within the same broker. The other direction is supported through the [`x-mqtt-topic` exchange](#consuming-mqtt-messages-over-amqp).
- MQTT topics are mapped to AMQP routing keys, so AMQP routing key constraints apply (length and encoding). Topics and topic filters can be at most 255 bytes, while MQTT allows 65535:
  - A PUBLISH to a longer topic closes the connection, with a warning in the broker log. Such a publish can never succeed, and MQTT 3.1.1 has no way to reject a single PUBLISH, so the disconnect is the only signal the client can get.
  - A CONNECT with a will topic longer than 255 bytes is refused: the connection is closed, with a warning in the broker log.
  - A SUBSCRIBE with a longer topic filter gets return code `0x80` (failure) for that filter.
- Client IDs can be at most 250 bytes, while MQTT allows 65535. A session is a queue named `mqtt.<client_id>`, and queue names can be at most 255 bytes. A CONNECT with a client ID of 251 to 255 bytes is refused with return code 2 (identifier rejected). A CONNECT with a client ID longer than 255 bytes is refused: the connection is closed without a CONNACK, with a warning in the broker log.
