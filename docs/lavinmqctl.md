# lavinmqctl

`lavinmqctl` is the command-line tool for managing a running LavinMQ server. It communicates with the server via the HTTP management API.

## Connection

By default, `lavinmqctl` connects to `http://127.0.0.1:15672`. Override with:

```
lavinmqctl --uri http://host:port ...
```

Or set the `LAVINMQCTL_HOST` environment variable.

When no connection flag is given, `lavinmqctl` talks to the server over its local control socket (default `/tmp/lavinmqctl.sock`). If the server was started with a custom `--control-unix-path`, point `lavinmqctl` at it with `--control-unix-path` or the `LAVINMQCTL_CONTROL_UNIX_PATH` environment variable.

Authentication uses `--user` and `--password` flags (default: `guest`/`guest`).

## Commands

### User Management

| Command | Description |
|---------|-------------|
| `add_user <username> [password]` | Create a new user |
| `delete_user <username>` | Delete a user |
| `change_password <username> [password]` | Change user password |
| `list_users` | List all users and their tags |
| `set_user_tags <username> <tags>` | Set user tags |
| `set_permissions <user> <configure> <write> <read>` | Set vhost permissions |
| `hash_password [password]` | Hash a password |

When the password is left out, `add_user`, `change_password` and `hash_password` read it from stdin, which keeps it out of the process list, the shell history and sudo's log: `echo "$PASSWORD" | lavinmqctl change_password admin`. In a terminal they prompt for it without echoing.

### Vhost Management

| Command | Description |
|---------|-------------|
| `list_vhosts` | List all vhosts |
| `add_vhost <vhost>` | Create a vhost |
| `delete_vhost <vhost>` | Delete a vhost |
| `set_vhost_limits <json>` | Set vhost limits (max-connections, max-queues) |

### Queue Management

| Command | Description |
|---------|-------------|
| `list_queues` | List all queues |
| `create_queue <name>` | Create a queue (supports `--durable`, `--auto-delete`, `--expires`, `--max-length`, `--message-ttl`, `--delivery-limit`, `--reject-on-overflow`, `--dead-letter-exchange`, `--dead-letter-routing-key`, `--stream-queue`) |
| `delete_queue <queue>` | Delete a queue |
| `purge_queue <queue>` | Purge all messages from a queue |
| `pause_queue <queue>` | Pause all consumers on a queue |
| `resume_queue <queue>` | Resume consumers on a queue |

### Exchange Management

| Command | Description |
|---------|-------------|
| `list_exchanges` | List all exchanges |
| `create_exchange <type> <name>` | Create an exchange (supports `--auto-delete`, `--durable`, `--internal`, `--delayed`, `--alternate-exchange`, `--persist-messages`, `--persist-ms`) |
| `delete_exchange <name>` | Delete an exchange |

### Connection Management

| Command | Description |
|---------|-------------|
| `list_connections` | List all AMQP connections |
| `close_connection <pid> <reason>` | Close a specific connection |
| `close_all_connections <reason>` | Close all connections |

### Policy Management

| Command | Description |
|---------|-------------|
| `list_policies` | List all policies |
| `set_policy <name> <pattern> <definition>` | Create/update a policy (supports `--priority`, `--apply-to`) |
| `clear_policy <name>` | Delete a policy |

### Shovel and Federation

| Command | Description |
|---------|-------------|
| `list_shovels` | List all shovels |
| `add_shovel <name>` | Create a shovel (supports `--src-uri`, `--dest-uri`, `--src-queue`, `--src-exchange`, `--src-exchange-key`, `--dest-exchange`, `--dest-exchange-key`, `--dest-queue`, `--src-prefetch-count`, `--ack-mode`, `--src-delete-after`, `--reconnect-delay`) |
| `delete_shovel <name>` | Delete a shovel |
| `list_federations` | List federation upstreams |
| `add_federation <name>` | Create a federation upstream (supports `--uri`, `--expires`, `--message-ttl`, `--max-hops`, `--prefetch-count`, `--reconnect-delay`, `--ack-mode`, `--queue`, `--exchange`) |
| `delete_federation <name>` | Delete a federation upstream |

### Definitions

| Command | Description |
|---------|-------------|
| `export_definitions` | Export all definitions as JSON |
| `import_definitions <file>` | Import definitions from a JSON file |

### Cluster (builtin backend)

Run `bootstrap_cluster` and `join_cluster` on the node being configured. Both use the local control socket and reject `--uri` and `--host`. Use `--control-unix-path` to select the socket. Cluster addresses take the form `host[:port]` and default to port `5679`. See [Forming a cluster](clustering.md#forming-a-cluster).

| Command | Description |
|---------|-------------|
| `bootstrap_cluster [--use-existing-data]` | Create a cluster on exactly one pending node. Use `--use-existing-data` only when this node holds the authoritative copy of the broker data. |
| `join_cluster <address> [--learner] [--timeout=<seconds>]` | Join through an existing member. Joining can overwrite local data. The node becomes a voter once synchronized unless you specify `--learner`. The timeout defaults to 60 seconds. Rerun to resume an interrupted join or [reconnect existing members](clustering.md#changing-a-nodes-address). |

For membership changes and transfers, use the leader's control socket or `--uri` with any node. Followers forward management HTTP requests to the leader. See [Changing the cluster membership](clustering.md#changing-the-cluster-membership).

| Command | Description |
|---------|-------------|
| `cluster_status` | Show [cluster status](clustering.md#checking-cluster-status). Only the leader reports member progress. With etcd, list followers. |
| `add_cluster_member <address>` | Add a running node, by its cluster address, as a non-voting learner |
| `promote_cluster_member <address\|node_id>` | Promote a learner once it joins the ISR and catches up with the Raft log. |
| `remove_cluster_member <address\|node_id>` | Remove a node from the cluster |
| `transfer_leadership [--target=<address\|node_id>] [--wait] [--timeout=<seconds>]` | Use `--wait` to wait until the target serves clients. With `--uri`, choose a node that stays up. |

### Server Control

| Command | Description |
|---------|-------------|
| `status` | Display server status |
| `stop_app` | Stop the AMQP broker |
| `start_app` | Start the AMQP broker |
| `definitions` | Generate definitions JSON from a data directory (offline, does not use API) |

## Global Options

| Flag | Description |
|------|-------------|
| `-U`, `--uri=URI` | Management API URI |
| `--hostname=HOST` | Management API hostname |
| `-P`, `--port=PORT` | Management API port |
| `--scheme=SCHEME` | URI scheme (http/https) |
| `--control-unix-path=PATH` | Control socket to use when not connecting via `--uri`/`--hostname` (default `/tmp/lavinmqctl.sock`, env `LAVINMQCTL_CONTROL_UNIX_PATH`) |
| `-p`, `--vhost=VHOST` | Target vhost (default: `/`) |
| `--user=USER` | API username |
| `--password=PASS` | API password |
| `-s`, `--silent` | Suppress informational messages and table formatting |
| `-q`, `--quiet` | Suppress output |
| `-f`, `--format=FORMAT` | Output format (`text` or `json`) |
| `--host=URL` | Deprecated, use `--uri` or `--hostname` |
| `-h`, `--help` | Show help and exit |
| `-v`, `--version` | Print version and exit |
| `--build-info` | Print build information and exit |
