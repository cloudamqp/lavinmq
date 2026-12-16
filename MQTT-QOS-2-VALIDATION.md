# MQTT QoS 2 implementation review

The [recovery guide](docs/mqtt-qos2.md) describes the wire guarantees and crash boundaries. The implementation started at `bf21fddbe`. The reference branch supplied behavioral tests and a separately built executable for comparison. Its production source and history were excluded from the design and code review.

## Decisions since proposal 2

- **Queue recovery.** The previous position acknowledgement was replicated but absent from the dirty set. A mixed-segment regression failed before the fix. For stores tracking QoS 2, the persister now includes the acknowledgement, keeps the successor segment number durable, and waits for directory synchronization before retiring the acknowledgement file. Other stores retain their normal unlink behavior.
- **DurableThrough.** This is a separate recovery decision in `QoS2Journal#open` and `#confirm`. The writer records the highest received sequence associated with the actual cumulative confirm. The marker adds 16 bytes per synchronized batch advancing the prefix and no second drain. A current ordered replica retains *all* complete receipts, even without the marker. Only a host reboot or missing evidence makes the prefix decisive. This differs from forgetting every receipt on a reboot. A test promotes a real follower's files after removing the final marker and changing the recorded writer.
- **Failures.** Open the journal before inbound fan-out. A failure at open can retry safely because routing has not started. An ambiguous append quarantines the session until recovery. The design originally suggested retrying such an append in memory. An exception can occur after writing locally but before replication finishes, so retrying the same transition without reconciliation is unsafe. A later crash and retry can duplicate partial fan-out. A temporary outbound journal open failure keeps the message available for resume.
- **Cleanup.** The persister performs segment cleanup asynchronously. A failure to remove old metadata after a successful acknowledgement is a cleanup error. It cannot cause the position acknowledgement to be appended again. A reference assertion expecting immediate closure at that point depends on synchronous cleanup. A failed or ambiguous acknowledgement itself still blocks delivery.
- **Session resources.** The existing metadata file remains even for persistent QoS 2 publishers. They allocate no message segment or delivery fiber until needed. Journal mappings remain registered while offline. This trades an additional sparse mapping per persistent QoS 2 session for simple replication and lifetime rules. The 4 MiB capacity is virtual size, with physical pages allocated as written.
- **Concurrency.** The connection registry serializes replacement by client ID. A shared tree lock protects only matching into reusable publisher scratch space. Delivery takes the session lock to book positions and IDs, then uses mapping leases across persistence and socket waits. Sender and receiver use independent confirm targets. A single client reply writer orders PUBACK, PUBREC, PUBREL and PUBCOMP.
- **Compatibility.** Live deliveries now respect both QoS ceilings, including a QoS 0 publisher with a higher subscription grant. Earlier QoS 1 tests that implicitly depended on an upgrade now send QoS 1. The raw retained format, Will lifetime and per-filter delivery behavior are unchanged. The pinned packet codec needs local PUBCOMP flags and length fixes.

## Verification scope

The full `make test` run with seed 8318 reported 3,350 examples, 0 failures, 0 errors and 15 pending. No MQTT example was pending. Ameba inspected 456 files with no failures. The lint target used the installed dependency via `make -o lib/ameba lint` because refreshing the shard cache was unavailable. The release build, Crystal format check and Git whitespace check also passed.

The tests use packet bytes, held persister drains, reconnects and takeovers, failed writes, policy eviction, partial purges, queue limits, topic permissions, overlapping filters, retained messages, Wills and both ID directions. Recovery tests reopen an image copied while a drain is held, exercise prefix evidence on a simulated boot change, and check partial journal tails, compaction, corrupt schema isolation and repeated startup. A clustering test starts a new broker on files transferred by the real replication client. The tests do not cut physical power, kill a live production broker, or drive a complete Raft election.

## Release comparison

Both executables used Crystal 1.22.3, the repository's release build with patched libgc, synchronization enabled, loopback TCP and fresh data directories on the same local filesystem. The comparison used the reference branch at `d0bfe2fe4` as a black box. The runs alternated executable order. Each value is the median of three separate broker processes. Rates include both acknowledgement stages for QoS 2.

A persistent subscriber first subscribed at QoS 2 and went offline. A persistent publisher warmed up with 2,048 messages, then sent 400 serial QoS 2 messages, 25,600 QoS 2 messages in windows of 128, and 25,600 QoS 1 messages in windows of 128. Each body was 128 bytes. After the publisher disconnected the subscriber resumed, acknowledged all 53,648 messages in batches, and waited for PINGRESP. The backlog measurement includes reconnect and excludes publisher time.

| Phase | Reference msg/s | New msg/s | Reference / new CPU ms | Reference / new write MiB | Reference / new peak RSS KiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| QoS 2, window 1 | 812 | 743 | 130 / 150 | 79.4 / 79.9 | 17,472 / 17,432 |
| QoS 2, window 128 | 44,161 | 41,915 | 280 / 220 | 74.6 / 96.7 | 22,136 / 23,196 |
| QoS 1, window 128 | 93,150 | 127,318 | 150 / 90 | 37.8 / 38.2 | 26,364 / 27,428 |
| Mixed backlog | 251,740 | 308,349 | 130 / 100 | 26.0 / 25.5 | 26,588 / 28,412 |

CPU and write bytes are per-phase deltas from the broker's Linux process counters. CPU resolution was 10 ms. RSS is the process high-water mark by the end of each phase. File descriptor counts were identical at the sampling points, 19 during ingress and 18 after delivery. Write bytes include filesystem effects and are not the journal's logical length.

The clearest cost was about 30% more reported write traffic for pipelined QoS 2 ingress. The 16-byte checksummed records, prefix markers and drain timing are plausible contributors. Page-sized write advice alone did not remove the difference. Throughput varied substantially. At window 128, new QoS 2 rates ranged from 29,821 to 49,385 msg/s and reference rates from 38,056 to 44,735 msg/s. These measurements do not establish a general throughput advantage or characterize large numbers of idle sessions, QoS 0 traffic or clustered performance.
