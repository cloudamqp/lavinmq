# MQTT

LavinMQ implements MQTT 3.1.0 and 3.1.1 natively. MQTT clients connect directly to the dedicated MQTT port and use the protocol as-is; no plugin or external proxy is required. Internally, LavinMQ maps MQTT concepts onto its AMQP infrastructure (sessions become queues, subscriptions become bindings), but this is invisible to MQTT clients.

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

PUBLISH at QoS 1 or 2, SUBSCRIBE and UNSUBSCRIBE require a nonzero packet ID. While the broker is waiting for PUBREL, a repeated QoS 2 PUBLISH with that ID is a retry. Reusing the ID for a QoS 1 PUBLISH, SUBSCRIBE or UNSUBSCRIBE closes the connection. The two directions have independent sets of IDs.

Acknowledgement packets must have a remaining length of two bytes. PUBCOMP must use the fixed header byte `0x70`. A legacy client sending `0x72` will be disconnected. The outstanding PUBREL will be sent again when the persistent session resumes.

A message is delivered at the lower of the QoS it was published with and the QoS of the subscription that matched it. Publishing at QoS 2 to a QoS 0 subscriber delivers at QoS 0, and publishing at QoS 0 to a QoS 2 subscriber delivers at QoS 0 as well. This also applies to [retained messages](#retained-messages).

### QoS 2 exactly-once

Exactly-once rests on remembering packet IDs, not messages. It applies per subscription: a client whose subscriptions overlap gets one copy of a message for each subscription that matches it, as MQTT 3.1.1 allows.

When a client publishes at QoS 2, LavinMQ reserves its packet ID, routes the message and waits for persistence before sending PUBREC. PUBACKs and PUBRECs are sent in the order the publishes arrived. A re-sent PUBLISH carrying an ID that is still recorded is answered with another PUBREC and is not routed a second time, which is what makes the delivery exactly-once. The client's PUBREL releases the ID and is answered with PUBCOMP. A PUBREL for an ID LavinMQ is not holding is answered with PUBCOMP as well, so a client whose PUBCOMP was lost can always complete the exchange.

When LavinMQ delivers at QoS 2, the packet ID stays outstanding across both round trips. The message itself is released at PUBREC, since the subscriber owns it from that point and it must never be sent again; the ID alone is held until PUBCOMP. `max_inflight_messages` therefore bounds outstanding *packet IDs* rather than outstanding messages, and a QoS 2 subscriber reaches that bound at a lower message rate than a QoS 1 one.

A new durable session (`clean_session=false`) records outgoing QoS 1 packet IDs in each message segment's existing acknowledgement file. A reconnect reuses the recorded ID. The broker can delete the record with its segment once all messages in the segment have been acknowledged.

QoS 2 can outlive a message segment. The first incoming or outgoing QoS 2 exchange that needs persistence creates a separate `packet_ids.log` for the session. Once the file exists, it also records subsequent outgoing QoS 1 IDs. The broker can use this log when resuming after a storage error. Both kinds of file are replicated. Each mapped log counts once towards `vm.max_map_count`. After startup or disconnect, the broker retains outstanding IDs in memory and releases the separate log mapping until the next write. Clean sessions hold packet IDs in memory only.

For a persistent publisher, LavinMQ first syncs the routed data. It then writes the packet ID to the log and syncs the log before sending PUBREC. Several publishes can share both syncs. If PUBREC is lost, the recorded ID survives a reboot and prevents a second delivery when the publisher retries. PUBCOMP waits for the release record. This second sync applies only to inbound QoS 2 from persistent clients.

If the publisher disconnects, the broker can still finish writing the receipt. If the broker crashes before recording the ID, a retry is routed again. This recovers a missing message but can produce a duplicate if the first copy survived. A change of leader before the receipt reaches the new leader has the same risk.

For a durable subscriber, outgoing QoS 1 and 2 PUBLISH packets wait for the broker to persist their IDs in batches of up to 128. This adds a disk wait to QoS 1 delivery. PUBREL waits for the deletion recorded at PUBREC. In a cluster, each sync waits for the in-sync followers. With `sync = false` the broker still waits for replication but skips local disk synchronization. A publisher's new inbound IDs stay in memory when the destination sync is skipped. A restart can then cause duplicate routing even if the broker already sent PUBREC.

A client with `clean_session=false` must keep its QoS 2 state across reconnects. If it loses it between PUBREC and PUBREL, for example on a reboot, its next PUBLISH under that packet ID is taken for a re-send and not routed, as [MQTT-4.3.3-2] requires. Clients that cannot keep their state should use `clean_session=true` or QoS 1.

A publisher may hold at most `max_awaiting_pubrel` QoS 2 packet IDs between PUBLISH and PUBREL. The default, 65535, is every packet ID, so a compliant client never reaches it. The broker keeps these IDs in memory until PUBREL. A lower value bounds that; going over it closes the connection. Set it no lower than the number of QoS 2 messages your clients keep in flight: a client re-sends its whole window on reconnect before it can send a PUBREL, so one with a larger window goes over the cap again on every reconnect and never gets back in.

### Acknowledging with the wrong packet type

A QoS 2 delivery is settled by PUBREC [MQTT-4.3.3-1] and a QoS 1 delivery by PUBACK. Acknowledging one with the other, or sending PUBCOMP before PUBREC, is a protocol violation, so the connection is closed [MQTT-4.8.0-1] and the client's Will is published, which [MQTT-3.1.2-8] requires for any close that does not follow a DISCONNECT. A client that cannot complete the QoS 2 handshake should subscribe at QoS 1 rather than QoS 2.

For an unknown packet ID, the broker answers PUBREL with PUBCOMP and PUBREC with PUBREL. It ignores an unknown PUBCOMP. These replies let a client finish after a session reset. The ID of an unknown PUBREC stays reserved until PUBCOMP and does not count towards `max_inflight_messages`. The broker ignores a late PUBREC for a requeued PUBLISH until it resends the PUBLISH under the same ID. An unknown PUBACK closes the connection.

## Sessions

A persistent CONNECT records the name `mqtt.<client_id>` in the vhost definitions before CONNACK. This lets the broker set Session Present on reconnect even after restart and even if the client never subscribed [MQTT-3.2.2-2]. A clean CONNECT clears the previous session, including an empty one.

The first SUBSCRIBE or the first persistent QoS 2 publish creates an internal queue with that name. Subscriptions are bindings on the queue. A client that only publishes at QoS 0 or 1 needs no queue, message files or packet log. Every distinct persistent client ID still takes space in the definitions and in memory. Use stable IDs or clean sessions for short-lived clients.

### Clean Sessions

When a client connects with `clean_session=true`:

- Any existing session for the client ID is deleted
- A new transient (auto-delete) session is created
- Subscriptions and unacknowledged messages are discarded on disconnect

### Persistent Sessions

When a client connects with `clean_session=false`:

- The session persists across disconnections from the first accepted CONNECT
- Subscriptions are preserved
- Unacknowledged QoS 1 and QoS 2 messages are requeued and redelivered on reconnect, under the packet IDs the client already holds and with the `dup` flag set
- QoS 2 deliveries that reached PUBREC but not PUBCOMP have no message left to resend, so their PUBREL is re-sent instead, under the original packet ID [MQTT-4.4.0-1]
- The session queue is durable once created

On restart, the broker restores the original ID and sets DUP for outstanding QoS 1 and 2 deliveries. After a purge or a queue limit removes a requeued message, the broker frees the QoS 1 ID. For QoS 2 it sends PUBREL and holds the ID until PUBCOMP.

The broker can recover a truncated final packet record. Ambiguous corruption or an unknown log version closes only the affected session and preserves the file for inspection. Persistent CONNECT then returns code 3 (server unavailable). Restore the session from a consistent backup or deliberately reset it. A reset discards subscriptions and queued messages.

### Session Takeover

If a client connects with a client ID that already has an active connection, the existing connection is closed and the new client takes over the session.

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

A session whose message store fails is handled like a [queue's](queues.md#message-store-errors). After a temporary error it's paused, with the `paused_reason` `store_error`: fix the cause and resume it. If its message data can't be read, its state is `failed` and a resume is refused. A failed session drops new messages. Publishers can still receive PUBACK or PUBREC and other subscribers can still receive their copies. [Delete the session](#deleting-a-session) to recover.

If the broker cannot record a deletion at PUBREC, resuming the session retries the deletion before sending PUBREL. If a purge or queue limit encounters the same error, the message stays in the queue. Resume the session to enforce the limit again or retry the purge.

If replication fails while the broker records an acknowledgement, the broker can close the affected session to avoid recording the same deletion twice. Fix the underlying problem and restart the broker to recover the persistent session.

LavinMQ removes empty segments from persistent sessions in the background. If cleanup fails, the broker logs the error and the session can still receive messages. Check the storage error in the broker log. Leftover files may use disk space until recovery.

### Downgrading

**Do not carry active persistent sessions through a downgrade to a broker without QoS 2.** Older brokers cannot restore the QoS 1 IDs in segment acknowledgement files. A broker without QoS 2 ignores `packet_ids.log` and disconnects a client sending PUBREL. If the broker later upgrades with a held ID intact, it can acknowledge the client's next publish under that ID as a retry without routing it.

1. Stop new publishes, drain pending deliveries and finish the handshakes. Back up the data directory and record subscriptions and retained values.
2. Before downgrading, reset affected clients and their sessions with a clean CONNECT or delete the session queues. This discards any remaining messages and subscriptions.
3. Resubscribe on the older broker. After upgrading again, republish retained values at their desired QoS.

## Connection Limits

The `max-connections` vhost limit applies to MQTT connections as well as AMQP ones. When the vhost is at its cap, a CONNECT is answered with a CONNACK carrying return code 3 (server unavailable) and the socket is closed. A client reconnecting with a client ID that already has an active connection is still accepted, because [session takeover](#session-takeover) replaces that connection instead of adding one. See [Connections](connections.md#connection-limits).

## Retained Messages

Publishing with the RETAIN flag replaces the retained message for that topic. An empty payload clears it. A new subscription receives each matching retained message at the lower of the original publish QoS and the granted subscription QoS. Existing subscribers receive the live update with RETAIN cleared.

LavinMQ keeps the payload in the original `.msg` file. For QoS 1 and 2, a small `.msg.qos.msg` file stores the level and a checksum covering the level and payload. The broker replicates both files to followers.

Older releases did not record the publish QoS. After an upgrade, retained messages without matching QoS data are replayed at QoS 0. This can also happen if a replacement is interrupted before acknowledgment. Republish those messages at the desired QoS to restore their delivery guarantees.

Older brokers recognize the raw payload and may log a warning when removing the unindexed QoS files. This prevents a stale QoS from being applied after the older broker rewrites an identical payload. An upgrade after that cleanup uses QoS 0 until the retained value is republished.

## Topic Matching

MQTT topics use `/` as a level separator. LavinMQ supports the standard MQTT wildcards:

- `+` — matches exactly one topic level
- `#` — matches zero or more topic levels (must be the last character)

Examples:
- `sensor/+/temperature` matches `sensor/room1/temperature` but not `sensor/room1/sub/temperature`
- `sensor/#` matches `sensor/room1/temperature` and `sensor/room1/sub/anything`
- `sensor/#` also matches `sensor`, because `#` includes the parent level

A filter that starts with `#` or `+` does not match a topic that starts with `$`. To get messages on `$` topics, subscribe to a filter that starts with the `$` level, for example `$SYS/#`.

## MQTT-AMQP Bridge

Internally, MQTT is implemented on top of LavinMQ's AMQP infrastructure:

- A dedicated MQTT exchange handles topic routing
- Each MQTT session is an AMQP queue
- MQTT subscriptions are bindings on the MQTT exchange
- The MQTT topic is used unchanged as the routing key: `/` is not translated to `.`, also not for messages delivered to AMQP consumers through an [`x-mqtt-topic` exchange](#consuming-mqtt-messages-over-amqp)
- Message properties are mapped between protocols (e.g., `delivery_mode` maps to QoS, `mqtt.retain` header tracks retain flag)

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
| `max_awaiting_pubrel` | `[mqtt]` | `65535` | Max QoS 2 packet IDs a publisher may hold between PUBLISH and PUBREL, must be at least `1`. The default is every packet ID, so only a lower value can be exceeded. Going over it closes the connection, as MQTT 3.1.1 has no way to reject a single publish |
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

- Publish: the connection needs a write rule for the topic. A denied publish is dropped, a QoS 1 publish is still acknowledged with PUBACK and a QoS 2 one with PUBREC, and the connection stays open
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
- The `permission_check_enabled` option under `[mqtt]` is unchanged. When it is set, a publish needs write permission on the `mqtt.default` exchange, and a subscribe needs read permission on that exchange and write permission on the `mqtt.<client_id>` session queue. A client that fails this check is disconnected. The topic check runs after it. A persistent session's first QoS 2 PUBLISH, which makes it a queue, needs the same write permission on `mqtt.<client_id>`, see [Session Limits](#session-limits)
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

- Only MQTT 3.1.0 and 3.1.1 are supported. MQTT 5 features (session expiry interval, shared subscriptions, topic aliases, message expiry, user properties, response topics) are not available.
- QoS 2 state of a clean session is held in memory only, so it is lost with the session. For a durable session the packet IDs are persisted and replicated, see [QoS 2 exactly-once](#qos-2-exactly-once). The state is gone for a clean session and for a deleted session. In that case a re-sent PUBLISH is routed a second time and that message degrades to at-least-once. A re-sent PUBREL is always answered with PUBCOMP and completes normally.
- If the connection drops between recording an outbound ID and sending the PUBLISH, the subscriber may see DUP=1 on the first copy it receives. This applies to QoS 1 and 2.
- A QoS 2 PUBLISH can be routed twice if the broker crashes or fails over before the packet ID is recorded. With synchronization enabled, the broker waits for this record before sending PUBREC. See [QoS 2 exactly-once](#qos-2-exactly-once).
- A subscriber that answers PUBREC and never PUBCOMP holds its packet ID indefinitely. Enough of them fill the session's in-flight window and delivery to that session stops until the client completes the exchanges or the session is deleted. Nothing times these out, and MQTT 3.1.1 mandates no timeout.
- Federation and shovels operate at the AMQP layer. There is no MQTT-level bridging between brokers.
- An AMQP publisher cannot reach MQTT subscribers within the same broker. The other direction is supported through the [`x-mqtt-topic` exchange](#consuming-mqtt-messages-over-amqp).
- MQTT topics are mapped to AMQP routing keys, so AMQP routing key constraints apply (length and encoding). Topics and topic filters can be at most 255 bytes, while MQTT allows 65535:
  - A PUBLISH to a longer topic closes the connection, with a warning in the broker log. Such a publish can never succeed, and MQTT 3.1.1 has no way to reject a single PUBLISH, so the disconnect is the only signal the client can get.
  - A CONNECT with a will topic longer than 255 bytes is refused: the connection is closed, with a warning in the broker log.
  - A SUBSCRIBE with a longer topic filter gets return code `0x80` (failure) for that filter.
- Client IDs can be at most 250 bytes, while MQTT allows 65535. A session is a queue named `mqtt.<client_id>`, and queue names can be at most 255 bytes. A CONNECT with a client ID of 251 to 255 bytes is refused with return code 2 (identifier rejected). A CONNECT with a client ID longer than 255 bytes is refused: the connection is closed without a CONNACK, with a warning in the broker log.
