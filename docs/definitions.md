# Definitions

Definitions are the complete declarative state of a LavinMQ server: vhosts, users, permissions, MQTT permission groups, exchanges, queues, bindings, policies, and parameters.

## Export

Export all definitions as JSON. Exclusive queues, internal queues (e.g. delayed exchange queues, which are recreated by their exchange) and the `mqtt.default` exchange are not included. Internal exchanges with user-given names, such as `x-mqtt-topic` exchanges and the `x-federation-upstream` exchanges a downstream broker creates on its upstream, are included so that their bindings can be imported:

```
# Via API
GET /api/definitions

# Via CLI
lavinmqctl export_definitions

# Via CLI (offline, from data directory)
lavinmqctl definitions /var/lib/lavinmq
```

Per-vhost export:
```
GET /api/definitions/<vhost>
```

## Import

Import definitions from a JSON file:

```
# Via API
POST /api/definitions
Content-Type: application/json
<json body>

# Via CLI
lavinmqctl import_definitions definitions.json
```

Import is additive: new resources are created and bindings/policies/parameters/users with the same name are replaced. Re-declaring an existing queue or exchange with mismatching properties (durable, auto-delete, arguments) returns a `precondition_failed` error rather than overwriting.

MQTT permission groups are imported additively too. A vhost that the import creates gets no automatic `default` group when the definitions have an `mqtt_permissions` key. See [MQTT topic permissions](mqtt.md#definitions).

## Load on startup

Set `load_definitions` in the `[main]` section of the config file to import a JSON definitions file every time the broker boots:

```ini
[main]
load_definitions = /etc/lavinmq/definitions.json
```

Behavior:

- The file is imported before listeners start accepting connections.
- Existing users, permissions, vhosts, policies, and parameters are preserved. The file only adds to or updates state, never deletes. Queues and exchanges with mismatching properties return `precondition_failed` and skip without overwriting.
- On a fresh data directory, the default vhost (`/`) and default user are not seeded if `load_definitions` is set; the file is expected to declare the desired bootstrap state.
- A new user whose `password_hash` isn't valid for its `hashing_algorithm` is skipped, along with its permissions, and a warning names the user. Correct the hash in the file and restart the broker to create the user. List the user's permissions explicitly in `permissions`: a vhost created while the user was skipped doesn't grant it any.
- If the file is missing, unreadable, or contains invalid JSON, the broker logs an error and exits with a non-zero status instead of starting.

## JSON Format

```json
{
  "lavinmq_version": "2.x.x",
  "vhosts": [
    { "name": "/" }
  ],
  "users": [
    {
      "name": "guest",
      "password_hash": "...",
      "hashing_algorithm": "SHA256",
      "tags": "administrator"
    }
  ],
  "permissions": [
    {
      "user": "guest",
      "vhost": "/",
      "configure": ".*",
      "read": ".*",
      "write": ".*"
    }
  ],
  "exchanges": [...],
  "queues": [...],
  "bindings": [...],
  "policies": [...],
  "parameters": [...]
}
```
