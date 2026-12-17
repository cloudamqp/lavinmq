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
| 2 (exactly once) | Yes | Both publishers and subscribers can use the PUBLISH, PUBREC, PUBREL and PUBCOMP handshake. |

LavinMQ delivers at the lower of the published QoS and the granted subscription QoS. This applies to live and retained messages. Publish and subscribe at QoS 2 to use it on both connections. Resubscribe at QoS 2 if an older broker granted QoS 1.

**Upgrading**

Earlier versions upgraded a QoS 0 publish to QoS 1 for a QoS 1 subscription. Such messages now stay at QoS 0 and are skipped while the subscriber is offline. Publishers that need offline delivery should use QoS 1 or 2.

LavinMQ routes an incoming QoS 2 message on the first PUBLISH and remembers its packet ID until PUBREL. Repeating PUBLISH during that exchange produces another PUBREC without routing the message again. Repeating PUBREL produces another PUBCOMP. The publisher can reuse the ID after PUBCOMP. These acknowledgements cover the exchange with the broker. Subscribers acknowledge their own deliveries independently.

The broker sends PUBACK for QoS 1 and PUBREC for QoS 2 in publish order after syncing the affected durable data. For a persistent QoS 2 publisher, the broker first syncs the routed data, then records and syncs the confirmed packet IDs before sending PUBREC. In a cluster, the broker also waits for in-sync followers to acknowledge the replicated writes. This uses the same persistence mechanism as [publisher confirms](publisher-confirms.md#durability-and-synchronization). Keeping multiple messages in flight helps amortize synchronization costs. Setting `sync=false` in `[main]` or using `--no-sync` disables the local disk durability guarantee.

PUBLISH at QoS 1 or 2, PUBACK, PUBREC, PUBREL, PUBCOMP, SUBSCRIBE and UNSUBSCRIBE must carry a non-zero packet ID. An ID of zero closes the connection and triggers the Will.

## Sessions

LavinMQ creates an internal queue named `mqtt.<client_id>` when a session first needs one. The queue holds the session's pending QoS 1 and 2 messages and tracks subscriptions as bindings. This is an implementation detail of how LavinMQ stores session state — MQTT clients never see the queue directly, but it explains why session names share the `mqtt.` prefix and why durability and lifetime follow the AMQP queue model.

### Clean Sessions

When a client connects with `clean_session=true`:

- Any existing session for the client ID is deleted
- A subscription creates a transient (auto-delete) session queue. A publisher that never subscribes keeps its QoS 2 packet IDs in memory
- Subscriptions and unacknowledged messages are discarded on disconnect

### Persistent Sessions

When a client connects with `clean_session=false`:

- The broker records the client ID in the durable definitions before it sends CONNACK. A reconnect sets Session Present even if the client never subscribed or published. The record survives a broker restart and uses no queue slot. A clean connection removes it.
- Subscriptions are preserved
- The broker resends unacknowledged QoS 1 and 2 PUBLISH packets with their original packet IDs and the DUP flag set, including after a broker restart
- The session queue is durable

LavinMQ syncs each persistent QoS 1 or 2 delivery and its packet ID before sending PUBLISH. PUBACK frees a QoS 1 packet ID. At QoS 2, PUBREC lets the broker remove the payload. On reconnect the broker then resends only PUBREL. The packet ID still occupies an in-flight slot until PUBCOMP.

The session's packet ID journal also records incoming QoS 2 publishes awaiting PUBREL. If the broker cannot read the journal on startup, it refuses to resume that session with CONNACK code 3 (server unavailable). Other sessions continue to work. A clean connection discards the old session, including queued messages and pending handshakes.

If a broker stops before PUBREC, a publisher can retry a message that already reached a subscriber. LavinMQ records the packet ID as soon as routing finishes. It can use that provisional record after a process restart on the same host boot on Linux and macOS. After a reboot, or when the boot ID is unavailable, LavinMQ only trusts confirmed records. A retry in that window can deliver a duplicate if the message survived but its confirmation did not. This protects against skipping a message that never reached disk.

Purging a session or reaching a queue length limit can discard a requeued payload. If the subscriber has already seen that QoS 2 packet ID, LavinMQ still finishes the exchange with PUBREL before reusing the ID.

### Session Takeover

If a client connects with a client ID that already has an active connection, the broker closes the existing connection before reporting the session state in CONNACK. If the new client resumes a session, queued deliveries follow CONNACK.

### Deleting a Session

A session can be deleted like a queue, through the HTTP API, the management UI or `lavinmqctl`. This disconnects its client, and the client's Will is published. The session's subscriptions are deleted with it, so the client must subscribe again after it reconnects.

### Session Limits

MQTT session queues share the vhost's [`max-queues` limit](vhosts.md#vhost-limits) with AMQP queues. LavinMQ creates the queue on the first SUBSCRIBE or the first QoS 2 publish with `clean_session=false`. At the limit, clients can still connect and reuse existing sessions. If a new queue is required, SUBSCRIBE returns failure (`0x80`) for every filter and a QoS 2 PUBLISH closes the connection before routing the message.

With `permission_check_enabled=true`, a persistent QoS 2 publisher needs write access to its session queue as well as the MQTT exchange. A clean publisher needs no queue to publish.

Use `max_awaiting_pubrel` to limit how many QoS 2 publishes a client can leave unfinished. At the limit, LavinMQ continues to accept retransmissions and PUBREL packets. It disconnects a client that starts another QoS 2 publish before freeing a slot.

### Message Delivery

- QoS 0 messages are not enqueued if no consumer (client) is currently connected to the session
- QoS 1 and 2 messages are stored in the session queue and tracked with packet IDs
- Unacknowledged messages are requeued when a persistent session client disconnects or a new client takes over, and keep their packet IDs for the redelivery. For clean sessions, unacknowledged messages are discarded.

### Pausing a Session

A session can be paused and resumed like a [queue](queues.md#queue-states), through `PUT /api/queues/:vhost/mqtt.<client_id>/pause` and `/resume`, the management UI and `lavinmqctl`. Both need `configure` permission on `mqtt.<client_id>`. A paused session delivers nothing, but its client stays connected and messages routed to it are still stored. The pause is kept when the broker restarts.

A session whose message store fails is handled like a [queue's](queues.md#message-store-errors). After a temporary error it's paused, with the `paused_reason` `store_error`: fix the cause and resume it. If its message data can't be read, its state is `failed` and a resume is refused. Messages routed to a failed session are dropped, and their publishers still receive the usual acknowledgements. [Delete the session](#deleting-a-session) to recover.

## Connection Limits

The `max-connections` vhost limit applies to MQTT connections as well as AMQP ones. When the vhost is at its cap, a CONNECT is answered with a CONNACK carrying return code 3 (server unavailable) and the socket is closed. A client reconnecting with a client ID that already has an active connection is still accepted, because [session takeover](#session-takeover) replaces that connection instead of adding one. See [Connections](connections.md#connection-limits).

## Retained Messages

LavinMQ stores the published QoS with each retained message. Older retained messages have no recorded QoS, so they are replayed at up to QoS 1. This also applies if an older broker replaces the payload and its checksum no longer matches the stored QoS metadata. The payload files remain readable by older brokers. A downgrade loses QoS 2 protocol support, so finish outstanding exchanges first.

- When a message is published with the retain flag set, it is stored in the retain store
- When a client subscribes to a topic, any matching retained message is delivered immediately
- Publishing a retained message with an empty payload clears the retained message for that topic
- Retained messages are replicated across cluster nodes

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
- An MQTT session uses a queue for subscriptions and persistent QoS 2 publishes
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

Every MQTT publish whose topic matches `sensors/+/temp` is delivered to `sensor-readings`. The AMQP message has the exchange's name as exchange, the MQTT topic as routing key with its `/` separators intact, the MQTT payload as body and `delivery_mode` 2. LavinMQ includes the AMQP queue in the synchronization before sending PUBACK or PUBREC.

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
| `max_inflight_messages` | `[mqtt]` | `65535` | Max unacknowledged messages per session, must be at least `1` |
| `max_awaiting_pubrel` | `[mqtt]` | `65535` | Maximum inbound QoS 2 packet IDs awaiting PUBREL per session, at least `1` |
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

- Publish: the connection needs a write rule for the topic. A denied publish is dropped, the broker still completes any QoS 1 or 2 handshake, and the connection stays open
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
- The `permission_check_enabled` option under `[mqtt]` is unchanged. When it is set, a publish needs write permission on the `mqtt.default` exchange, and a subscribe needs read permission on that exchange and write permission on the `mqtt.<client_id>` session queue. A client that fails this check is disconnected. The topic check runs after it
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
- Federation and shovels operate at the AMQP layer. There is no MQTT-level bridging between brokers.
- An AMQP publisher cannot reach MQTT subscribers within the same broker. The other direction is supported through the [`x-mqtt-topic` exchange](#consuming-mqtt-messages-over-amqp).
- MQTT topics are mapped to AMQP routing keys, so AMQP routing key constraints apply (length and encoding). Topics and topic filters can be at most 255 bytes, while MQTT allows 65535:
  - A PUBLISH to a longer topic closes the connection, with a warning in the broker log. Such a publish can never succeed, and MQTT 3.1.1 has no way to reject a single PUBLISH, so the disconnect is the only signal the client can get.
  - A CONNECT with a will topic longer than 255 bytes is refused: the connection is closed, with a warning in the broker log.
  - A SUBSCRIBE with a longer topic filter gets return code `0x80` (failure) for that filter.
- Client IDs can be at most 250 bytes, while MQTT allows 65535. A session is a queue named `mqtt.<client_id>`, and queue names can be at most 255 bytes. A CONNECT with a client ID of 251 to 255 bytes is refused with return code 2 (identifier rejected). A CONNECT with a client ID longer than 255 bytes is refused: the connection is closed without a CONNACK, with a warning in the broker log.
