# Configuration

LavinMQ can be configured through three methods, listed in order of precedence (highest first):

1. **CLI flags** — passed to the `lavinmq` binary
2. **Environment variables** — prefixed with `LAVINMQ_`
3. **INI configuration file** — specified with `-c` / `--config`
4. **Built-in defaults**

## INI File Format

The configuration file uses INI format with sections. Specify it with:

```
lavinmq --config /etc/lavinmq/lavinmq.ini
```

Alternatively, set the `LAVINMQ_CONFIGURATION_DIRECTORY` environment variable (or the systemd-standard `CONFIGURATION_DIRECTORY`) to a directory; LavinMQ will load `lavinmq.ini` from that directory. Defaults to `/etc/lavinmq`.

## Boolean Values

Settings of type Bool accept `1`, `true`, `yes`, `on` or `y` for true and `0`, `false`, `no`, `off` or `n` for false, in any case. This applies in the INI file, including `[sni:]` sections, in environment variables and in CLI flags that take a value. Any other value stops LavinMQ from starting, or fails a reload, with an error naming the setting. This includes an empty value and a value followed by a comment on the same line, e.g. `sync = false # note`. The exception is `tcp_proxy_protocol`, which also accepts `2` and reads any other value as false.

## Reloading

Send `SIGHUP` (or `systemctl reload lavinmq`) to re-read the configuration file without restarting. The reload is atomic: if the new file is missing, unreadable, or invalid, LavinMQ logs a warning and keeps running with the configuration it already had. The configuration is rebuilt the same way as at startup: a setting removed from the file goes back to its default (unless it's only read at startup, see below), and command line arguments and environment variables take precedence over the file. A removed `[sni:...]` section removes that SNI host. A removed `[oauth] issuer` keeps its current value for verifying tokens, and a warning is logged. Management UI SSO login is turned off until it's set again.

Not every setting takes effect on reload. The log level, TLS certificates, `auth_backends`, `memory_pressure_gc_max_pause`, `memory_pressure_gc_min_reclaim`, and the `[oauth]` settings (see [OAuth2 / OIDC Authentication](authentication.md#oauth2--oidc-authentication)) are applied to the running broker (see [Reloading certificates](tls.md#reloading-certificates) for the TLS details and limits). Settings that are only read at startup require a full restart: the listener ports, bind addresses and unix socket paths, `data_dir`, `data_dir_lock`, `pidfile`, `control_unix_path`, `metrics_http_bind`, `metrics_http_port`, `load_definitions`, `log_exchange`, `default_user`, and the `[clustering]` settings except `on_leader_elected` and `on_leader_lost`. A reload keeps their running values, also when they are changed in or removed from the file, and logs a warning that a restart is required.

## [main] Section

| INI Key | CLI Flag | Env Var | Type | Default | Description |
|---------|----------|---------|------|---------|-------------|
| `data_dir` | `-D`, `--data-dir` | `LAVINMQ_DATADIR`, `STATE_DIRECTORY` | String | `/var/lib/lavinmq` | Data directory |
| `log_level` | `-l`, `--log-level` | — | String | `info` | Log level: `trace`, `debug`, `info`, `notice`, `warn`, `error`, `fatal`, `none` |
| `log_file` | — | — | String | (none) | Log file path |
| `pidfile` | `--pidfile` | — | String | (empty) | PID file path |
| `control_unix_path` | `--control-unix-path` | `LAVINMQ_CONTROL_UNIX_PATH` | String | `/tmp/lavinmqctl.sock` | UNIX socket that `lavinmqctl` connects to. Use a unique path per instance to run multiple servers on one host. |
| `tls_cert` | `--cert` | `LAVINMQ_TLS_CERT_PATH` | String | (empty) | TLS certificate path (including chain) |
| `tls_key` | `--key` | `LAVINMQ_TLS_KEY_PATH` | String | (empty) | TLS private key path |
| `tls_ciphers` | `--ciphers` | `LAVINMQ_TLS_CIPHERS` | String | (empty) | Allowed TLS ciphers, TLS 1.2 and below |
| `tls_ciphersuites` | `--ciphersuites` | `LAVINMQ_TLS_CIPHERSUITES` | String | (empty) | Allowed TLS 1.3 ciphersuites |
| `tls_prefer_server_ciphers` | `--tls-prefer-server-ciphers` | `LAVINMQ_TLS_PREFER_SERVER_CIPHERS` | Bool | `false` | Use the server's cipher order instead of the client's preference |
| `tls_min_version` | `--tls-min-version` | `LAVINMQ_TLS_MIN_VERSION` | String | (empty) | Minimum TLS version. When empty, the TLS library default (1.2) is used. |
| `tls_keylog_file` | — | — | String | (empty) | TLS key log file (for debugging) |
| `tls_ktls` | `--tls-ktls` | — | Bool | `false` | Enable kernel TLS offloading |
| `stats_interval` | — | — | Int | `5000` | Statistics collection interval (ms) |
| `stats_log_size` | — | — | Int | `120` | Number of stats samples to retain, must be at least `1` |
| `set_timestamp` | — | — | Bool | `false` | Set timestamp on received messages |
| `socket_buffer_size` | — | — | Int | `16384` | Socket buffer size (bytes) |
| `tcp_nodelay` | — | — | Bool | `true` | Disable Nagle's algorithm |
| `tcp_keepalive` | — | — | String | `60:10:3` | TCP keepalive (idle:interval:probes, colon-separated) |
| `tcp_recv_buffer_size` | — | — | Int | (system) | TCP receive buffer size |
| `tcp_send_buffer_size` | — | — | Int | (system) | TCP send buffer size |
| `tcp_send_timeout` | — | — | Int | `15` | Seconds a client may go without reading what the server sends before it's disconnected (must be positive) |
| `memory_pressure_gc_max_pause` | — | — | Int | `5` | Most of the time, in percent, that garbage collections triggered by systemd memory pressure events may stop the broker: after a collection that paused for 100 ms, the next waits at least 2 s. The kernel sends at most one event per pressure window, 2 s with systemd's default. `0` turns these collections off. Applied on reload. |
| `memory_pressure_gc_min_reclaim` | — | — | Int | `67108864` | A memory pressure event only collects when at least this many bytes of the heap are free or allocated since the last collection (64 MiB). Applied on reload. |
| `segment_size` | — | — | Int | `8388608` | Message store segment size (bytes, 8MB) |
| `sync` | `--no-sync` | `LAVINMQ_SYNC` | Bool | `true` | Sync (fsync/msync/syncfs) data to disk before confirming publishes. Disabling leaves durability to the OS (unsafe). See [Publisher Confirms](publisher-confirms.md#durability-and-synchronization) |
| `syncfs_threshold` | — | — | Int | `64` | Files a publish confirm depends on above which the whole filesystem is synced (syncfs) instead of each file individually |
| `free_disk_min` | — | — | Int | `0` | Minimum free disk space (bytes). Publishing is blocked when free space drops below this value. |
| `free_disk_warn` | — | — | Int | `0` | Free disk space warning threshold (bytes) |
| `max_deleted_definitions` | — | — | Int | `8192` | Deleted definitions before compaction |
| `consumer_timeout` | — | — | UInt64 | (none) | Consumer idle timeout (ms) |
| `consumer_timeout_loop_interval` | — | — | Int | `60` | Consumer timeout check interval (s) |
| `log_exchange` | — | — | Bool | `false` | Enable the log exchange |
| `auth_backends` | — | — | Array | `[]` | Authentication backends |
| `default_consumer_prefetch` | `--default-consumer-prefetch` | `LAVINMQ_DEFAULT_CONSUMER_PREFETCH` | UInt16 | `65535` | Default consumer prefetch |
| `default_user` | `--default-user` | `LAVINMQ_DEFAULT_USER` | String | `guest` | Default user name |
| `default_password_hash` | `--default-password-hash` | `LAVINMQ_DEFAULT_PASSWORD` | String | (guest hash) | Hashed password for default user |
| `default_user_only_loopback` | `--default-user-only-loopback` | — | Bool | `true` | Restrict default user to loopback |
| `load_definitions` | — | — | String | (empty) | Path to a JSON definitions file imported on startup. See [Definitions](definitions.md#load-on-startup). |
| `data_dir_lock` | `--no-data-dir-lock` | — | Bool | `true` | File lock on data directory |
| `default_consistent_hash_algorithm` | — | — | String | `ring` | Consistent hash algorithm (ring, jump) |
| `metrics_http_bind` | `--metrics-http-bind` | — | String | `127.0.0.1` | Prometheus metrics bind address |
| `metrics_http_port` | `--metrics-http-port` | — | Int | `15692` | Prometheus metrics port |

## [amqp] Section

| INI Key | CLI Flag | Env Var | Type | Default | Description |
|---------|----------|---------|------|---------|-------------|
| `bind` | `--amqp-bind` | `LAVINMQ_AMQP_BIND` | String | `127.0.0.1` | AMQP bind address |
| `port` | `-p`, `--amqp-port` | `LAVINMQ_AMQP_PORT` | Int | `5672` | AMQP port |
| `tls_port` | `--amqps-port` | `LAVINMQ_AMQPS_PORT` | Int | `5671` | AMQPS port |
| `unix_path` | `--amqp-unix-path` | — | String | (empty) | AMQP Unix socket path |
| `tcp_proxy_protocol` | — | — | Bool | `false` | Enable PROXY protocol on TCP (auto-detects v1/v2) |
| `proxy_protocol_trusted_sources` | — | — | String | (empty) | Comma-separated IPs/CIDR blocks allowed to send PROXY headers |
| `heartbeat` | — | — | UInt16 | `300` | Heartbeat interval (seconds) |
| `frame_max` | — | — | UInt32 | `131072` | Maximum frame size (bytes) |
| `channel_max` | — | — | UInt16 | `2048` | Maximum channels per connection |
| `max_message_size` | — | — | Int | `134217728` | Maximum message size (bytes, 128MB) |
| `max_consumers_per_channel` | — | — | Int | `0` | Max consumers per channel (0 = unlimited) |
| `amqp_systemd_socket_name` | — | — | String | `lavinmq-amqp.socket` | SystemD socket name |

## [mqtt] Section

| INI Key | CLI Flag | Env Var | Type | Default | Description |
|---------|----------|---------|------|---------|-------------|
| `bind` | `--mqtt-bind` | — | String | `127.0.0.1` | MQTT bind address |
| `port` | `--mqtt-port` | — | Int | `1883` | MQTT port |
| `tls_port` | `--mqtts-port` | — | Int | `8883` | MQTTS port |
| `unix_path` | `--mqtt-unix-path` | — | String | (empty) | MQTT Unix socket path |
| `max_inflight_messages` | — | — | UInt16 | `65535` | Max outstanding packet IDs per session, must be at least `1`. A QoS 2 delivery holds its ID until PUBCOMP |
| `max_awaiting_pubrel` | - | - | UInt16 | `65535` | Max QoS 2 packet IDs a publisher may hold between PUBLISH and PUBREL, must be at least `1`. The default is every packet ID. Going over a lower value closes the connection |
| `max_packet_size` | — | — | UInt32 | `268435455` | Max MQTT packet size (bytes) |
| `default_vhost` | — | — | String | `/` | Default vhost for MQTT connections |
| `permission_check_enabled` | — | — | Bool | `false` | Apply the user's AMQP permissions to the MQTT exchange and session queue |
| `client_id_validation` | — | — | String | `none` | Validate client_id against the username: `none` or `username` |

## [mgmt] Section

| INI Key | CLI Flag | Env Var | Type | Default | Description |
|---------|----------|---------|------|---------|-------------|
| `bind` | `--http-bind` | `LAVINMQ_HTTP_BIND` | String | `127.0.0.1` | HTTP bind address |
| `port` | `--http-port` | `LAVINMQ_HTTP_PORT` | Int | `15672` | HTTP port |
| `tls_port` | `--https-port` | `LAVINMQ_HTTPS_PORT` | Int | `15671` | HTTPS port |
| `unix_path` | `--http-unix-path` | — | String | (empty) | HTTP Unix socket path |
| `http_systemd_socket_name` | — | — | String | `lavinmq-http.socket` | SystemD socket name |

## [clustering] Section

| INI Key | CLI Flag | Env Var | Type | Default | Description |
|---------|----------|---------|------|---------|-------------|
| `enabled` | `--clustering` | `LAVINMQ_CLUSTERING` | Bool | `false` | Enable clustering |
| `bind` | `--clustering-bind` | `LAVINMQ_CLUSTERING_BIND` | String | `127.0.0.1` | Clustering bind address |
| `port` | `--clustering-port` | `LAVINMQ_CLUSTERING_PORT` | Int | `5679` | TCP port for replication and, with the builtin backend, Raft elections and membership changes |
| `advertised_uri` | `--clustering-advertised-uri` | `LAVINMQ_CLUSTERING_ADVERTISED_URI` | String | `tcp://hostname:port` when bound to all interfaces, else `tcp://bind:port` | Advertised URI for peers. The node adds the client ports it listens on to the query, e.g. `?amqp=5672&http=15672`; ports given here take precedence (see [Clustering](clustering.md)) |
| `backend` | `--clustering-backend` | `LAVINMQ_CLUSTERING_BACKEND` | String | `etcd` | Leader election backend, `etcd` or `builtin`. |
| `etcd_endpoints` | `--clustering-etcd-endpoints` | `LAVINMQ_CLUSTERING_ETCD_ENDPOINTS` | String | `localhost:2379` | etcd endpoints (comma-separated), etcd backend only |
| `etcd_prefix` | `--clustering-etcd-prefix` | `LAVINMQ_CLUSTERING_ETCD_PREFIX` | String | `lavinmq` | etcd key prefix, etcd backend only |
| `password` | `--clustering-password` | `LAVINMQ_CLUSTERING_PASSWORD` | String | (empty) | Shared secret authenticating nodes to each other, at most 255 bytes. Either this or `password_file` is required, builtin backend only |
| `password_file` | `--clustering-password-file` | `LAVINMQ_CLUSTERING_PASSWORD_FILE` | String | (empty) | File with the shared secret, overrides `password`. Mode `0600` recommended; group or other access produces a warning. Builtin backend only |
| `election_timeout` | `--clustering-election-timeout` | `LAVINMQ_CLUSTERING_ELECTION_TIMEOUT` | Int | `1500` | Milliseconds without a leader heartbeat before an election starts, builtin backend only |
| `heartbeat_interval` | `--clustering-heartbeat-interval` | `LAVINMQ_CLUSTERING_HEARTBEAT_INTERVAL` | Int | `250` | Milliseconds between leader heartbeats, builtin backend only |
| `etcd_lease_ttl` | `--clustering-etcd-lease-ttl` | `LAVINMQ_CLUSTERING_ETCD_LEASE_TTL` | Int | `10` | etcd lease duration in seconds. Set it above three times the etcd election time. Increasing it tolerates longer GC pauses but delays [failover](clustering.md#etcd-elections). |
| `max_unsynced_actions` | `--clustering-max-unsynced-actions` | `LAVINMQ_CLUSTERING_MAX_UNSYNCED_ACTIONS` | Int | `8192` | **Deprecated:** still accepted but has no effect; how far a follower may lag is governed by the leader's ack deadline |
| `on_leader_elected` | `--clustering-on-leader-elected` | — | String | (empty) | Shell command on leader election |
| `on_leader_lost` | `--clustering-on-leader-lost` | — | String | (empty) | Shell command on losing leadership |

## [oauth] Section

| INI Key | Type | Default | Description |
|---------|------|---------|-------------|
| `issuer` | URI | (none) | OAuth2/OIDC issuer URL |
| `client_id` | String | (none) | OAuth2 client ID. Required to enable management UI SSO login |
| `mgmt_base_url` | URI | (none) | Public base URL of the management UI. Setting it together with `issuer` and `client_id` enables the SSO login button. Must use `https://`, or `http://` with a `localhost`, `127.0.0.1`, or `[::1]` host. When `verify_aud` is true, SSO tokens must match `audience` or `resource_server_id` |
| `mgmt_scopes` | String | `openid profile` | Space-separated scopes requested in the management UI SSO authorization request. Override to match the requirements of your identity provider |
| `resource_server_id` | String | (none) | Resource server identifier |
| `preferred_username_claims` | Array | `["sub", "client_id"]` | JWT claims for username extraction |
| `additional_scopes_keys` | Array | `[]` | Additional JWT claims to check for scopes |
| `scope_prefix` | String | (none) | Prefix to strip from scope strings |
| `verify_aud` | Bool | `true` | Verify JWT audience claim |
| `audience` | String | (none) | Expected JWT audience. Also sent as the `audience` parameter in the SSO authorization request |
| `jwks_cache_ttl` | Int (seconds) | `3600` | JWKS cache TTL |

## [experimental] Section

| INI Key | Type | Default | Description |
|---------|------|---------|-------------|
| `yield_each_received_bytes` | Int | `131072` | Bytes received before yielding to other fibers |
| `yield_each_delivered_bytes` | Int | `1048576` | Bytes delivered before yielding to other fibers |

## [sni:hostname] Sections

Per-hostname TLS configuration. Create a section for each hostname.

| Key | Description |
|-----|-------------|
| `tls_cert` | Certificate file (host is dropped with a warning if this is missing) |
| `tls_key` | Private key file. If empty, the cert file is expected to contain both. |
| `tls_verify_peer` | Require client certificate (mTLS) |
| `tls_ca_cert` | CA bundle for verifying client certs (mTLS) |
| `tls_keylog_file` | TLS key log file for debugging |

Each key can be prefixed with `amqp_`, `mqtt_`, or `http_` to apply only to that protocol. For example, `amqp_tls_cert` overrides the certificate for AMQP connections to that hostname only.

The TLS version and cipher settings (`tls_min_version`, `tls_ciphers`, `tls_ciphersuites`, `tls_prefer_server_ciphers`) cannot be set per hostname; the `[main]` values apply to every SNI host. LavinMQ logs a warning for those keys in an SNI section.

```ini
[sni:example.com]
tls_cert = /path/to/example.com.crt
tls_key = /path/to/example.com.key
tls_verify_peer = true
tls_ca_cert = /path/to/ca.pem
```

## Global CLI-Only Flags

| Flag | Description |
|------|-------------|
| `-b`, `--bind` | Bind address for AMQP, MQTT, and HTTP |
| `-c`, `--config` | Path to config file |
| `-d`, `--debug` | Verbose logging (sets log_level to debug) |
| `--build-info` | Print build information and exit |
| `--raise-gc-warn` | Raise on GC warnings |

## Garbage Collector

The packages and Docker images link libgc from [cloudamqp/bdwgc](https://github.com/cloudamqp/bdwgc), which grows the GC mark stack when thousands of connections and queues overflow it and lets the parallel markers share the fiber stacks. The startup log shows the libgc release and whether growth is on:

```
libgc 8.2.12-lavinmq.1, mark stack growth: on
```

Set the environment variable `GC_DISABLE_GROW_MARK_STACK=1` to switch growth off. libgc reads it at startup, like its other [environment variables](https://github.com/cloudamqp/bdwgc/blob/lavinmq/doc/README.environment) such as `GC_MARKERS`. To link the system libgc instead, build from source with `make GC=system`.

### Experimental collector

`make GC=lavinmq` builds LavinMQ without libgc, with a collector written in Crystal for LavinMQ (`src/stdlib/gc_lavinmq.cr`). It runs on Linux on x86-64 and arm64, and on macOS on Apple silicon, and isn't in the packages or Docker images. Like libgc it's a conservative, non-moving mark and sweep collector that stops all threads while it marks, with parallel marker threads. The startup log shows it:

```
GC: lavinmq, markers: 4, generational: on
```

It's generational where the kernel can tell it which memory was written (Linux 6.7 or later, on arm64 Linux 6.10 or later, with userfaultfd allowed, which the default seccomp profiles of some container runtimes don't): most collections are then minor ones, that only look at the objects made or changed since the last full collection, and usually pause for a shorter time. How much shorter depends on the heap: finding the changed memory takes longer the bigger the heap is, so with several GiB of mostly pointer-free data, such as buffers, a minor collection can pause for as long as a full one. Where the kernel can't tell, as on macOS, every collection is a full one.

The GC metrics and `lavinmqctl gc_collect` work as with libgc. After each pause the collector sweeps the heap while the other threads run, but a thread that needs a new block of memory waits until that's done. The pause histogram doesn't include this time, the metric `gc_sweep_seconds` does.

The collector reads these environment variables at startup:

| Variable | Default | Description |
| --- | --- | --- |
| `GC_MARKERS` | CPU cores, at most 16 | Threads that mark during a collection |
| `LAVINMQ_GC_GROWTH` | `50` | A collection starts when this percentage of what the last one kept has been allocated since, and at least 4 MiB. A higher value collects less often and uses more memory. |
| `LAVINMQ_GC_GENERATIONAL` | `1` | Set to `0` for full collections only |
| `LAVINMQ_GC_LOG` | unset | Set to print a line to stderr for each collection, whether it was minor or full, with its pause, split in stopping the threads and marking, the sweep time, the live and heap sizes, and how much old memory a minor collection scanned again |

For debugging the collector, a build with `-Dgc_stress` reads `LAVINMQ_GC_STRESS=N`, collects on every Nth allocation and overwrites freed objects. With `LAVINMQ_GC_VERIFY=1` it also keeps a copy of the old objects, and aborts if memory changed that the kernel did not report as written.

## Deprecated Options

| Deprecated | Replacement |
|-----------|-------------|
| `tls_cert` in `[amqp]` | `tls_cert` in `[main]` |
| `tls_key` in `[amqp]` | `tls_key` in `[main]` |
| `tls_cert` in `[mgmt]` | `tls_cert` in `[main]` |
| `tls_key` in `[mgmt]` | `tls_key` in `[main]` |
| `set_timestamp` in `[amqp]` | `set_timestamp` in `[main]` |
| `consumer_timeout` in `[amqp]` | `consumer_timeout` in `[main]` |
| `default_consumer_prefetch` in `[amqp]` | `default_consumer_prefetch` in `[main]` |
| `--default-password` | `--default-password-hash` |
| `default_password` in `[main]` | `default_password_hash` in `[main]` |
| `--guest-only-loopback` | `--default-user-only-loopback` |
| `guest_only_loopback` in `[main]` | `default_user_only_loopback` in `[main]` |
| `[http]` section | `[mgmt]` section |
| `[replication]` section | `[clustering]` section |

## Example Configuration

```ini
[main]
data_dir = /var/lib/lavinmq
log_level = info
tls_cert = /etc/lavinmq/cert.pem
tls_key = /etc/lavinmq/key.pem

[amqp]
bind = ::
port = 5672
tls_port = 5671

[mqtt]
bind = ::
port = 1883
tls_port = 8883

[mgmt]
bind = ::
port = 15672
tls_port = 15671

[clustering]
enabled = false
```
