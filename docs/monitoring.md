# Monitoring

## Prometheus Metrics

LavinMQ exposes metrics in Prometheus format on a dedicated HTTP endpoint at `http://<bind>:<port>/metrics`.

| Config Key | Section | Default | Description |
|-----------|---------|---------|-------------|
| `metrics_http_bind` | `[main]` | `127.0.0.1` | Bind address for the metrics endpoint |
| `metrics_http_port` | `[main]` | `15692` | Port for the metrics endpoint |

The endpoint is served as soon as the node holds the data directory lock,
whatever its role: a follower and a node without a leader report runtime and
clustering metrics, and the leader adds the broker's once it serves clients.

Metrics are prefixed with `lavinmq_`. Both `/metrics` and `/metrics/detailed` accept a `prefix` query parameter (defaults to `lavinmq`) and a `vhost` parameter (repeatable) to filter by vhost.

### `/metrics`

Aggregate broker, queue, runtime, and clustering metrics.

#### Broker

| Metric | Type | Description |
|--------|------|-------------|
| `identity_info` | gauge | Server version, hostname and clustering backend (`etcd`, `builtin` or `none`) as labels |
| `connections_opened_total` | counter | Total number of connections opened |
| `connections_closed_total` | counter | Total number of connections closed or terminated |
| `channels_opened_total` | counter | Total number of channels opened |
| `channels_closed_total` | counter | Total number of channels closed |
| `queues_declared_total` | counter | Total number of queues declared |
| `queues_deleted_total` | counter | Total number of queues deleted |
| `process_open_fds` | gauge | Open file descriptors |
| `process_open_tcp_sockets` | gauge | Open TCP sockets |
| `process_resident_memory_bytes` | gauge | Resident memory in bytes |
| `process_max_fds` | gauge | File descriptor limit |
| `resident_memory_limit_bytes` | gauge | Memory available to the broker in bytes: the cgroup memory limit, or physical memory if no limit is set |
| `disk_space_available_bytes` | gauge | Disk space available in bytes |

#### Queues

| Metric | Type | Description |
|--------|------|-------------|
| `connections` | gauge | Connections currently open |
| `mqtt_connections` | gauge | MQTT connections currently open, also counted in `connections`. Exported once an MQTT client has connected since startup |
| `channels` | gauge | Channels currently open |
| `consumers` | gauge | Consumers currently connected |
| `queues` | gauge | Queues available |
| `bindings` | gauge | Bindings currently configured |
| `queue_messages_ready` | gauge | Messages ready to be delivered to consumers |
| `queue_messages_unacked` | gauge | Messages delivered to consumers but not yet acknowledged |
| `queue_messages` | gauge | Sum of ready and unacknowledged messages (total queue depth) |

#### Global message stats

| Metric | Type | Description |
|--------|------|-------------|
| `global_messages_published_total` | counter | Total messages published by clients (all protocols) |
| `global_messages_delivered_total` | counter | Total messages delivered to consumers |
| `global_messages_redelivered_total` | counter | Total messages redelivered to consumers |
| `global_messages_acknowledged_total` | counter | Total messages acknowledged by consumers |
| `global_messages_confirmed_total` | counter | Total messages confirmed to publishers |
| `global_messages_unroutable_returned_total` | counter | Total unroutable messages returned to publishers |
| `global_mqtt_messages_published_total` | counter | Total messages published by MQTT clients, will messages included (labeled by `qos`: `0`, `1` or `2`; QoS 2 is acknowledged like QoS 1). Exported once an MQTT client has connected since startup |
| `global_messages_dead_lettered_delivery_limit_total` | counter | Total messages dead-lettered because the queue's delivery limit was exceeded (labeled by `dead_letter_strategy`) |
| `global_messages_dead_lettered_expired_total` | counter | Total messages dead-lettered because their TTL expired (labeled by `dead_letter_strategy`) |
| `global_messages_dead_lettered_maxlen_total` | counter | Total messages dead-lettered by `max-length` or `max-length-bytes` with `drop-head` overflow (labeled by `dead_letter_strategy`) |
| `global_messages_dead_lettered_rejected_total` | counter | Total messages dead-lettered by `basic.reject` or `basic.nack` without requeue (labeled by `dead_letter_strategy`) |

The `dead_letter_strategy` label is `at_most_once` when the message was published to a dead letter exchange, and `disabled` when there was no dead letter exchange and the message was discarded.

#### Runtime and clustering

| Metric | Type | Description |
|--------|------|-------------|
| `uptime` | counter | Server uptime in seconds |
| `cpu_system_time_total` | counter | Total CPU system time |
| `cpu_user_time_total` | counter | Total CPU user time |
| `stats_collection_duration_seconds_total` | gauge | Total time to collect metrics (`stats_loop`) |
| `stats_rates_collection_duration_seconds` | gauge | Time to update stats rates |
| `stats_system_collection_duration_seconds` | gauge | Time to collect system metrics |
| `total_connected_followers` | gauge | Number of follower nodes connected |
| `follower_lag_in_bytes` | gauge | Bytes not yet synchronized to a follower (labeled by `id`) |
| `follower_bytes_sent_total` | counter | Bytes streamed to a follower since it started streaming (labeled by `id`), served on the leader |
| `follower_bytes_acked_total` | counter | Bytes a follower acknowledged since it started streaming (labeled by `id`), served on the leader |
| `cluster_received_bytes_total` | counter | Bytes streamed from the current leader, served on a follower |
| `mfile_count` | gauge | Number of memory-mapped files (`MFile` instances) currently open |

The three replication byte counters measure the ongoing replication stream: the
changes a leader sends a follower that has caught up. They reset at different
points. On the leader, `follower_bytes_sent_total` and
`follower_bytes_acked_total` count per connection and start over when the
follower reconnects. On the follower, `cluster_received_bytes_total` keeps
counting across reconnects and starts over only when the follower switches to a
new leader or restarts, so it does not show whether the follower reconnected.
Use `rate()` and `increase()` to query all three.

A joining follower first copies files in bulk and starts streaming once it is
caught up. That phase is reported per follower by `GET /api/nodes`, where
`uncompressed_bytes` and `compressed_bytes` cover every byte written to the
follower, bulk transfer included.

#### Clustering

Leader election state, on every node of a cluster that uses the builtin backend
(`backend = builtin`), also while there's no leader, so a cluster that can't elect
one can still be monitored.

| Metric | Type | Description |
|--------|------|-------------|
| `clustering_has_leader` | gauge | 1 if this node knows of a leader. A node forgets a leader it hasn't heard from for an election timeout, also when it can't elect another |
| `clustering_is_leader` | gauge | 1 if this node is the leader |
| `clustering_leader_changes_seen_total` | counter | Leader changes this node has seen since it started, including the same node elected again in a later term |
| `clustering_term` | gauge | Current election term |
| `clustering_leader_last_contact_seconds` | gauge | Time since this node last heard from the leader, 0 on the leader. Absent until it has heard from one |
| `clustering_proposals_pending` | gauge | Log entries (ISR and membership changes) the leader has appended but not yet committed, 0 on other nodes |
| `clustering_isr_size` | gauge | Nodes in the committed in-sync replica set |
| `clustering_peer_connected` | gauge | 1 if this node is connected to the cluster member `peer` (its clustering id) |
| `clustering_storage_save_duration_seconds` | histogram | Time to persist the election state (term, vote and log) to disk, with an fsync |

Alert on `clustering_has_leader == 0`, and on a fast-growing
`clustering_leader_changes_seen_total`, which means unstable leadership, often slow
disks (see `clustering_storage_save_duration_seconds`) or a network that delays
heartbeats past the election timeout.

#### Socket buffer pool

Client connections take their socket read and write buffers from a pool and
return them when idle. Each thread caches up to 4 MiB of idle buffers per
buffer size. The metrics are labeled by `buffer_size` in bytes, so after a
config reload that changes `socket_buffer_size` there is a series for each
size still in use.

| Metric | Type | Description |
|--------|------|-------------|
| `socket_buffer_pool_available` | gauge | Buffers cached for reuse |
| `socket_buffer_pool_allocated_total` | counter | Buffers allocated because none was cached |
| `socket_buffer_pool_reused_total` | counter | Buffers taken from the cache |
| `socket_buffer_pool_released_total` | counter | Buffers returned to the cache |
| `socket_buffer_pool_dropped_total` | counter | Buffers left to the GC because the cache was full |

A steadily increasing `socket_buffer_pool_dropped_total` means more connections
are busy at once than the cache holds, so buffers are reallocated.

#### Garbage collection

Crystal GC stats, prefixed with `<prefix>_gc_`.

| Metric | Type | Description |
|--------|------|-------------|
| `gc_heap_size_bytes` | gauge | Heap size in bytes (including the area unmapped to OS) |
| `gc_free_bytes` | gauge | Total bytes contained in free and unmapped blocks |
| `gc_unmapped_bytes` | gauge | Amount of memory unmapped to OS |
| `gc_since_recent_collection_allocated_bytes` | gauge | Bytes allocated since the recent GC |
| `gc_before_recent_collection_allocated_bytes_total` | counter | Bytes allocated before the recent GC (value may wrap) |
| `gc_non_candidate_bytes` | gauge | Bytes not considered candidates for GC |
| `gc_cycles_total` | counter | Garbage collection cycle number (value may wrap) |
| `gc_marker_threads` | gauge | Marker threads (excluding the initiating one) |
| `gc_since_recent_collection_reclaimed_bytes` | gauge | Approximate reclaimed bytes after recent GC |
| `gc_before_recent_collection_reclaimed_bytes_total` | counter | Approximate reclaimed bytes before the recent GC (value may wrap) |
| `gc_since_recent_collection_explicitly_freed_bytes` | counter | Bytes freed explicitly since the recent GC |
| `gc_from_os_obtained_bytes_total` | counter | Total memory obtained from OS, in bytes |
| `gc_pause_seconds` | histogram | Stop-the-world GC pause durations in seconds (buckets 1 ms to 5 s) |

#### Scrape telemetry

Self-metrics about the metrics endpoint itself, always prefixed with `telemetry_` regardless of the `prefix` query parameter.

| Metric | Type | Description |
|--------|------|-------------|
| `telemetry_scrape_duration_seconds` | gauge | Duration of metrics collection in seconds |
| `telemetry_scrape_mem` | gauge | Memory used for metrics collection in bytes |

### `/metrics/detailed`

Per-resource metrics selected via the `family` query parameter (repeatable). Without a `family` parameter the response is empty.

| Family | Description |
|--------|-------------|
| `connection_churn_metrics` | Connection open/close totals |
| `connection_coarse_metrics` | Per-connection bytes in/out and channel count (also accepted as `connection_metrics`) |
| `channel_metrics` | Per-channel metrics |
| `queue_coarse_metrics` | Per-queue ready, unacked, and total message counts; deduplication cache size; delivered and acknowledged message totals |
| `queue_consumer_count` | Per-queue consumer count |
| `exchange_metrics` | Per-exchange deduplication cache size |

## Event Types

LavinMQ tracks the following internal events:

| Event | Description |
|-------|-------------|
| `ChannelCreated` | A channel was opened |
| `ChannelClosed` | A channel was closed |
| `ConnectionCreated` | A client connected |
| `ConnectionClosed` | A client disconnected |
| `QueueDeclared` | A queue was declared |
| `QueueDeleted` | A queue was deleted |
| `ClientPublish` | A message was published |
| `ClientPublishConfirm` | A publish was confirmed |
| `ClientDeliver` | A message was delivered to a consumer |
| `ClientDeliverNoAck` | A message was delivered (auto-ack) |
| `ClientGet` | A message was fetched via basic.get |
| `ClientGetNoAck` | A message was fetched via basic.get (auto-ack) |
| `ClientAck` | A message was acknowledged |
| `ClientReject` | A message was rejected |
| `ClientRedeliver` | A message was redelivered |
| `ConsumerAdded` | A consumer was registered |
| `ConsumerRemoved` | A consumer was cancelled |

When `log_exchange` is enabled, server log entries are published to an internal topic exchange named `amq.lavinmq.log`, with the log severity (e.g., `Info`, `Warn`, `Error`) as the routing key. The events listed above are tracked internally for statistics and the management API; they are not published to `amq.lavinmq.log`.

## Statistics

LavinMQ collects rate statistics at a configurable interval:

| Config Key | Section | Default | Description |
|-----------|---------|---------|-------------|
| `stats_interval` | `[main]` | `5000` | Collection interval (ms) |
| `stats_log_size` | `[main]` | `120` | Number of samples to retain (10 min at 5s interval), must be at least `1`. A stat only keeps a history buffer while its value changes, so idle queues and connections cost almost nothing |

The HTTP API exposes the retained samples as `*_log` arrays and `*_details.log` arrays, one sample per interval with the most recent last and no timestamps. An object's history starts with its second sample, as the first spans a partial interval. Every API response carries the `LavinMQ-Stats-Interval` header with the configured interval in milliseconds, so a client can place the samples on a time axis without knowing the server configuration. The management UI uses it to space its charts.

`GET /api/queues/{vhost}/{name}` also carries the queue's message count history as `messages_ready_details.log` and `messages_unacknowledged_details.log`, which the queue and stream pages chart above the rates. List endpoints leave these logs out.

## Logging

| Config Key | Section | Description |
|-----------|---------|-------------|
| `log_level` | `[main]` | Log level: `trace`, `debug`, `info`, `notice`, `warn`, `error`, `fatal`, `none` |
| `log_file` | `[main]` | Log file path (stdout if not set) |

## Log Streaming

The management API provides live log streaming via Server-Sent Events at `GET /api/livelog`. The `GET /api/logs` endpoint downloads recent server logs as a plain text file.

## Signal Handling

| Signal | Behavior |
|--------|----------|
| `SIGTERM` / `SIGINT` | Graceful shutdown: stop accepting connections, close existing connections, flush to disk, exit |
| `SIGUSR1` | Print GC statistics, a fiber dump with stack usage per fiber, and socket buffer pool statistics (buffer size, threads, and buffers available, allocated, reused, released to the pool, and dropped when a thread's cache is full) to stdout |
| `SIGUSR2` | Run garbage collection |
| `SIGHUP` | Reload server configuration |
