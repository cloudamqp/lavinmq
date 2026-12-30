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

A PUBLISH with QoS 1 or 2, a SUBSCRIBE or an UNSUBSCRIBE must carry a non-zero packet ID. One with packet ID 0 closes the connection, and the Will is published.

A message is delivered at the lower of the QoS it was published with and the QoS of the subscription that matched it. Publishing at QoS 2 to a QoS 0 subscriber delivers at QoS 0, and publishing at QoS 0 to a QoS 2 subscriber delivers at QoS 0 as well. The same rule applies to [retained messages](#retained-messages).

### QoS 2 exactly-once

LavinMQ tracks packet IDs separately for each direction of a QoS 2 exchange. A client with overlapping subscriptions gets one copy per matching subscription, as MQTT 3.1.1 allows.

When a client publishes at QoS 2, LavinMQ reserves the packet ID in memory before it routes the message. LavinMQ sends PUBACKs and PUBRECs in publish order. Until PUBREL arrives, LavinMQ answers a repeated QoS 2 PUBLISH with another PUBREC without routing the message again [MQTT-4.3.3-2]. LavinMQ answers PUBREL with PUBCOMP even for an unknown ID, so a client can recover from a lost PUBCOMP.

When LavinMQ delivers at QoS 2, the packet ID stays outstanding across both round trips. The message itself is released at PUBREC, since the subscriber owns it from that point and it must never be sent again; the ID alone is held until PUBCOMP. `max_inflight_messages` therefore bounds outstanding *packet IDs* rather than outstanding messages, and a QoS 2 subscriber reaches that bound at a lower message rate than a QoS 1 one.

For durable sessions (`clean_session=false`) the QoS 2 packet IDs held in both directions are persisted in a per-session `packet_ids.log`, created the first time the session uses QoS 2, and replicated to followers, so an unfinished exchange resumes after a broker restart or a failover. The broker releases the log's memory mapping when the client disconnects and after loading the log at startup. It keeps outstanding packet IDs in memory and maps the file again on the next write. Each mapped log counts once towards `vm.max_map_count`. Clean sessions keep this state in memory only.

For a persistent publisher, LavinMQ waits for the routed data to sync before recording the packet ID on disk. A second sync covers the ID before the broker sends PUBREC. Each sync can cover many publishes. This ordering prevents a recovered packet ID from suppressing a retry when the destination write was lost. PUBCOMP waits for the release record. Clean sessions need only the first sync.

For a persistent subscriber, the broker syncs up to 128 packet ID records per batch before sending PUBLISH. PUBREL waits for the deletion recorded at PUBREC.

If the broker crashes or leadership changes after routing a message but before the packet ID record is durable, a publisher retry can deliver a duplicate. Once the record is durable, a retry gets PUBREC without repeating delivery.

With `sync=false`, LavinMQ still writes the packet ID log and can resume exchanges after an orderly restart. It skips local disk synchronization. A power loss can lose messages or leave stale packet IDs. An in-sync follower uses its own sync setting.

A publisher may hold at most `max_awaiting_pubrel` QoS 2 packet IDs between PUBLISH and PUBREL. The default, 65535, is every packet ID, so a compliant client never reaches it. A lower value bounds that; going over it closes the connection. Set it no lower than the number of QoS 2 messages your clients keep in flight: a client re-sends its whole window on reconnect before it can send a PUBREL, so one with a larger window goes over the cap again on every reconnect and never gets back in.

### Recovering from lost client state

A client with `clean_session=false` must keep its QoS 2 state across reconnects. LavinMQ keeps the packet ID until it receives PUBREL, even across a broker restart.

- A QoS 1 PUBLISH, SUBSCRIBE or UNSUBSCRIBE with that ID causes a disconnect on every attempt. LavinMQ also publishes the client's Will, if configured.
- LavinMQ treats a new QoS 2 PUBLISH with that ID as a retry and skips delivery.

If the client still has its state, resume the session with `clean_session=false`. If PUBREC never arrived, resend the original PUBLISH with the same ID and `DUP=1`. After PUBREC, send or resend PUBREL. Wait for PUBCOMP before reusing the ID.

If the client lost its state, reconnect with the same client ID and `clean_session=true`. **This deletes the old session, including its subscriptions and queued messages.** To restore persistence, disconnect, reconnect with `clean_session=false` and subscribe again.

### Acknowledging with the wrong packet type

A QoS 2 delivery is settled by PUBREC [MQTT-4.3.3-1] and a QoS 1 delivery by PUBACK. Acknowledging one with the other, or sending PUBCOMP before PUBREC, is a protocol violation, so the connection is closed [MQTT-4.8.0-1] and the client's Will is published, which [MQTT-3.1.2-8] requires for any close that does not follow a DISCONNECT. A client that cannot complete the QoS 2 handshake should subscribe at QoS 1 rather than QoS 2.

A PUBREC, PUBCOMP or PUBREL for a packet ID the session has no record of is treated differently: the connection stays open. A PUBREL is answered with PUBCOMP, as described above, and a PUBREC with PUBREL, the answers that let the client release the ID; a PUBCOMP is ignored. The ID of an unknown PUBREC is not reused until its PUBCOMP, but it does not count towards `max_inflight_messages`. A PUBREC for an ID that a requeued message is waiting to be re-sent under is not answered, since releasing that ID would make the client take the re-sent PUBLISH for a new message. For a durable session the QoS 2 IDs survive a broker restart, but the broker can still meet IDs it has no record of: for a clean session, for QoS 1 (whose IDs are not persisted), and for a session that no longer exists, for example one that was deleted. [MQTT-4.4.0-1] has a resuming client re-send its PUBLISH and PUBREL packets, so such a client legitimately arrives with IDs the broker has no record of. That is a limitation of the broker rather than an error by the client. PUBACK is not covered by this: nothing in the protocol re-sends one, so an unknown ID there closes the connection like any other protocol violation.

## Sessions

Each MQTT session is implemented as an internal AMQP queue named `mqtt.<client_id>`. The queue holds the session's pending QoS 1 and QoS 2 messages and tracks subscriptions as bindings. This is an implementation detail of how LavinMQ stores session state. MQTT clients never see the queue directly, but it explains why session names share the `mqtt.` prefix and why durability and lifetime follow the AMQP queue model.

Every connection has a session, which holds the client's inbound QoS 2 state as well as its subscriptions and pending messages. A session becomes a queue only when it needs one: at its first SUBSCRIBE, or for a persistent session at its first QoS 2 PUBLISH, since its held packet IDs must survive a restart. A client that only publishes at QoS 0 or QoS 1, or a clean session that only publishes, creates no queue, files or memory mappings. Only a persistent session that became a queue is reported as present on reconnect [MQTT-3.2.2-2]; one that held no state is not. Deleting the session queue, for example over the HTTP API, closes the client's connection; a reconnect gets a new, empty session. A durable session that publishes at QoS 2 keeps its `packet_ids.log`, see [QoS 2 exactly-once](#qos-2-exactly-once).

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

A session whose message store fails is handled like a [queue's](queues.md#message-store-errors). After a temporary error it's paused, with the `paused_reason` `store_error`: fix the cause and resume it. If its message data can't be read, its state is `failed` and a resume is refused. Messages routed to a failed session are dropped, and their publishers still get a PUBACK. [Delete the session](#deleting-a-session) to recover.

If the broker cannot record a deletion at PUBREC, resuming the session retries the deletion before sending PUBREL. If a purge or queue limit encounters the same error, the message stays in the queue. Resume the session to enforce the limit again or retry the purge.

If a message segment cannot be removed, LavinMQ keeps its acknowledgements for recovery. A failure to remove obsolete metadata is logged and does not disconnect the subscriber.

### Upgrading to QoS 2

A message is now delivered at the lower of its publish QoS and the subscription QoS. Older versions delivered at the subscription QoS: a QoS 0 publish to a QoS 1 subscription arrived at QoS 1 and was stored while the session was offline. It now arrives at QoS 0 and is not stored for an offline session. Publish at QoS 1 if offline sessions must get the message.

Retained messages written by older versions have no recorded publish QoS. LavinMQ replays them at QoS 0 until the publisher replaces them. New retained files store the QoS and payload together.

Downgrading a data directory after using this version is unsupported. Older brokers cannot read the new retained files or complete pending QoS 2 exchanges. Reusing an old packet ID during a downgrade can cause a subsequent upgrade to suppress a new publish.

## Connection Limits

The `max-connections` vhost limit applies to MQTT connections as well as AMQP ones. When the vhost is at its cap, a CONNECT is answered with a CONNACK carrying return code 3 (server unavailable) and the socket is closed. A client reconnecting with a client ID that already has an active connection is still accepted, because [session takeover](#session-takeover) replaces that connection instead of adding one. See [Connections](connections.md#connection-limits).

## Retained Messages

Retained messages are stored per topic and delivered to new subscribers upon subscription.

- When a message is published with the retain flag set, it is stored in the retain store
- When a client subscribes to a topic, any matching retained message is delivered immediately
- Publishing a retained message with an empty payload clears the retained message for that topic
- Retained messages are replicated across cluster nodes

### Upgrading a cluster from 2.12 or older

Versions 2.12 and older cannot read the retained messages that 2.13 and newer store. This matters in a cluster during a rolling upgrade: if a node that still runs the old version takes over after an upgraded node has led, it drops every retained message that was published or updated under the upgraded leader. The earlier value of an updated topic is lost too, and upgrading the last node doesn't bring the messages back. To avoid this:

- Upgrade the followers first and the leader last, so that leadership moves to an upgraded node only once
- Upgrade all nodes without long pauses. If an upgraded node already leads, don't restart it until every other node is upgraded
- If an old node did take over from an upgraded leader, publish the affected retained messages again when all nodes are upgraded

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

### Management UI

The management UI manages groups under **MQTT permissions** in the Administration menu. The group list links to a group page with its members and rules, where you can add or remove members, add, edit or remove rules, and delete the group. The Edit button on a rule fills the rule form. Topic permissions are separate from the AMQP configure, write and read permissions on the user page. The pages use the HTTP API below, so they require the administrator tag.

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
| GET | `/api/mqtt/permission-groups/{vhost}/{name}/rules/{identifier}` | Get one rule |
| PUT | `/api/mqtt/permission-groups/{vhost}/{name}/rules/{identifier}` | Add or replace a rule; body `{"pattern": "...", "read": bool, "write": bool}` |
| DELETE | `/api/mqtt/permission-groups/{vhost}/{name}/rules/{identifier}` | Remove a rule |

- All routes require the administrator tag
- A group summary has `name`, `vhost`, `member_count` and `rule_count`
- The members route returns one object per member: `{"username": "..."}`
- The group list routes, the members route and the rules route accept `page`, `page_size`, `name` with optional `use_regex=true`, `sort`, `sort_reverse` and `columns`, like the other list endpoints
- A rule has `identifier`, `pattern`, `read` and `write`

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
- A QoS 2 PUBLISH that was recorded but not yet sent when its subscriber reconnects is sent to the new connection with DUP=1, although it is its first send. Exactly-once still holds, since the subscriber dedupes on the packet ID. After a restart DUP=1 is correct: the broker cannot know whether a recorded PUBLISH went out.
- A crash or failover between routing and persisting the incoming packet ID can cause a duplicate on retry. See [QoS 2 exactly-once](#qos-2-exactly-once).
- A subscriber that answers PUBREC and never PUBCOMP holds its packet ID indefinitely. Enough of them fill the session's in-flight window and delivery to that session stops until the client completes the exchanges or the session is deleted. Nothing times these out, and MQTT 3.1.1 mandates no timeout.
- [Retained messages](#retained-messages) from versions that did not record the publish QoS replay at QoS 0 until replaced.
- Federation and shovels operate at the AMQP layer. There is no MQTT-level bridging between brokers.
- An AMQP publisher cannot reach MQTT subscribers within the same broker. The other direction is supported through the [`x-mqtt-topic` exchange](#consuming-mqtt-messages-over-amqp).
- MQTT topics are mapped to AMQP routing keys, so AMQP routing key constraints apply (length and encoding). Topics and topic filters can be at most 255 bytes, while MQTT allows 65535:
  - A PUBLISH to a longer topic closes the connection, with a warning in the broker log. Such a publish can never succeed, and MQTT 3.1.1 has no way to reject a single PUBLISH, so the disconnect is the only signal the client can get.
  - A CONNECT with a will topic longer than 255 bytes is refused: the connection is closed, with a warning in the broker log.
  - A SUBSCRIBE with a longer topic filter gets return code `0x80` (failure) for that filter.
- Client IDs can be at most 250 bytes, while MQTT allows 65535. A session is a queue named `mqtt.<client_id>`, and queue names can be at most 255 bytes. A CONNECT with a client ID of 251 to 255 bytes is refused with return code 2 (identifier rejected). A CONNECT with a client ID longer than 255 bytes is refused: the connection is closed without a CONNACK, with a warning in the broker log.
