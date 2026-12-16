# Storage

LavinMQ uses a disk-first persistence model. Messages are written directly to disk and served from the OS page cache, avoiding the overhead of maintaining an in-memory copy.

## Segment-Based Storage

Messages are stored in fixed-size segment files. New messages are appended to the current write segment; when it fills, a new segment is created. Segments are named sequentially (`msgs.0000000000`, `msgs.0000000001`, etc.).

| Config Key | Section | Default | Description |
|-----------|---------|---------|-------------|
| `segment_size` | `[main]` | `8388608` | Segment file size in bytes (8MB) |

## Memory-Mapped Files

Segment files are accessed via `mmap(MAP_SHARED)` rather than `read`/`write` syscalls. When a segment is created, the file is pre-grown to `segment_size` with `ftruncate` and the entire range is mapped into the process address space. Reads and writes then go through normal pointer access, and the kernel's page cache transparently handles which pages are resident in RAM.

This avoids the syscall and copy overhead of buffered I/O — hot data is served straight from the page cache as a memory access — and lets LavinMQ keep its memory footprint small while still benefiting from all the RAM the OS chooses to use as cache.

Only the segments in use stay mapped: for a queue the segment being written and the one being read, for a stream the segment being written and those a consumer is positioned in. The other segments are unmapped when the writer or the reader moves on to the next segment. A queue therefore normally uses two memory map areas (`vm.max_map_count`) for its segments however long it is, plus one for each acknowledgment file in use.

An unmapped segment is mapped again when a message is read from it, for example a message that is requeued or redelivered, or a delayed message of a delayed exchange, which are read in the order they expire. It stays mapped for as long as messages keep being read from it, and is unmapped when the reader or the writer has changed segment twice without a message being read from it. A segment that a delivery is still reading from stays mapped until the delivery is done. If a segment can't be mapped, as when the process has reached `vm.max_map_count`, the message stays in the queue and the queue is paused; it is delivered once the queue is resumed and the segment can be mapped.

Nothing is mapped for a queue that isn't used. When a queue or stream is loaded at startup all its segments and acknowledgment files are left unmapped, and when a queue goes idle all of them are unmapped. A queue is idle when nothing has been published to it, delivered from it or acknowledged in it for two to three statistics intervals (`stats_interval`, 5 seconds by default), whether it has consumers or not. Any other read maps a file again too, for example redelivering unacknowledged messages on `basic.recover`, and it is unmapped again at a following statistics interval if the queue is still idle. The first publish, delivery or acknowledgment after that maps the file it needs again. The messages of an MQTT session are stored the same way, and are unmapped by the same rule: when nothing has been published to the session, delivered from it or acknowledged in it for two to three statistics intervals, whether its client is connected or not.

A mapping is advised `MADV_RANDOM`, also when a segment is mapped again: the kernel then reads and syncs single pages instead of its readahead window. Readahead is only given to the segment being written, until a publish to the queue is synced, and to a reader that got through its previous segment at 1 MiB/s or faster.

Streams release a segment as soon as its last reader leaves, for example when a consumer advances to another segment or is cancelled. Unmapping does not delete the segment or its messages; a later reader can load them again from disk. This keeps memory usage during a stream replay from accumulating across all the segments already read.

Every segment and acknowledgment file keeps a file descriptor open, mapped or not. An unmapped segment is mapped again from it, which also works for the segments of non-durable queues, whose files are unlinked when they are created. A queue therefore uses one file descriptor for each of its segments, about one per `segment_size` of messages it holds, so the file descriptor limit has to allow for the size of the queues as well as for the number of connections.

### Read Ahead

The first write to a new segment makes the kernel read ahead up to the block device's `read_ahead_kb` of the empty segment. This happens synchronously, in the publish path. With a large read ahead and a page cache full of retained data, for example streams, that can stall publishers for tens of milliseconds at every segment rollover. At startup LavinMQ logs the read ahead of the data directory's block device, and warns if it is above 1 MiB. The kernel default of 128 KiB is a good value:

```sh
echo 128 > /sys/block/<device>/queue/read_ahead_kb
```

## Acknowledgment Tracking

For standard and priority queues, each segment has a corresponding ack file (`acks.{segment_id}`) that tracks which messages have been acknowledged (deleted):

- When a message is acked, its position is recorded in the ack file
- The ack file is a compact list of deleted message positions within the segment

Streams do not record individual message deletions in ack files. Acknowledgments can persist consumer offsets, while retention determines when messages are removed. Any leftover stream ack files are discarded when the stream loads. See [Streams](streams.md) for offset tracking and retention.

## Segment Garbage Collection

For standard and priority queues, when all messages in a segment have been acknowledged, the segment and its ack file are deleted. This happens automatically as consumers process messages. Streams instead delete whole segments according to their retention settings.

## Data Directory Layout

```
<data_dir>/
  .lock                      # Data directory lock file
  users.json                 # User definitions
  vhosts.json                # Vhost list
  <vhost_sha1>/              # Per-vhost directory (SHA1 of vhost name)
    definitions.amqp         # Exchange, queue, binding, policy definitions
    <queue_sha1>/            # Per-queue directory (SHA1 of queue name)
      msgs.0000000000        # Message segment files
      acks.0000000000        # Ack tracking files
      meta.0000000000        # Metadata files (used by some queue types)
```

## Data Directory Locking

LavinMQ acquires an exclusive file lock on the data directory to prevent multiple instances from corrupting data. The lock is taken at startup, before the server or the clustering follower touches the data directory, and held until shutdown. If another process holds the lock, LavinMQ logs which process holds it and exits with status 1. This is enabled by default and can be disabled with `--no-data-dir-lock` (not recommended).

## Disk Space Monitoring

| Config Key | Section | Default | Description |
|-----------|---------|---------|-------------|
| `free_disk_min` | `[main]` | `0` | Minimum free disk space (bytes). Publishing is blocked when free space drops below this value. |
| `free_disk_warn` | `[main]` | `0` | Warning threshold (bytes). Emits warnings when free space drops below this value. |

Publishing is blocked when free disk space drops below `3 * segment_size` or below `free_disk_min` (whichever is higher). With the default `free_disk_min = 0`, the `3 * segment_size` threshold (default ~24 MB) is the active trigger. When publishing is blocked, the server returns `precondition_failed` channel errors on `basic.publish`, `412 Precondition Failed` on `POST /api/exchanges/:vhost/:name/publish`, and closes MQTT connections that send a `PUBLISH` (MQTT 3.1.1 has no way to refuse a single publish). A client with a persistent session (`clean_session=0`) resends its unacknowledged QoS 1 publishes when it reconnects. A client with a clean session loses its session, including any messages queued for it, and its in-flight publishes. Last will messages aren't published either. Publishing resumes once free disk space is at least `3 * segment_size` above that threshold, so that the burst of writes when publishing resumes doesn't exhaust the disk again.

## Definitions Compaction

Definitions (exchanges, queues, bindings, etc.) are stored in an append-only file. Deletions are also appended. When the number of delete operations exceeds the configured threshold, the file is compacted by rewriting only the current state.

| Config Key | Section | Default | Description |
|-----------|---------|---------|-------------|
| `max_deleted_definitions` | `[main]` | `8192` | Delete operations before the definitions file is compacted |
