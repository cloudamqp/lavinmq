# Segment format v5: CRC32C per message and in-segment metadata

Checked against `main` at `22e14a3` (66 commits after the first research).

Working plan for the implementation. Remove this file before the pull request.

## Context

Two open issues need a new segment format, so they share one schema bump:

- cloudamqp/lavinmq#2751: nothing tells whether a stored message is complete on disk after a power loss, or was damaged later.
- cloudamqp/lavinmq#2845: startup reads every queue's write segment in full (350 s on a server with 10k streams), and `meta.<seg>` files are written before their segment is synced.

Instead of 2845's separate meta file, the metadata goes into the segment itself as a **checkpoint record**. It is replicated as an append, so a follower applies and fsyncs it in order with the data, and there is no second file to keep consistent. The replication protocol is not changed.

Outcome: after a clean stop nothing of any segment is read at start, on the leader or on a promoted follower. After a crash, only segments without a trailing checkpoint are read, and every message read is CRC-verified.

## Format

Segment header: `u32 version`, 5 for new segments. Records follow, told apart by their first `i64`:

| First i64 | Record |
|---|---|
| > 0 | message (the timestamp) |
| 0 | end of data, or a message cut off by a crash (as today) |
| `CHECKPOINT_MARKER` (a negative constant) | checkpoint |

**Message (v5)**: today's layout plus `u32 crc32c` after the body. The CRC covers timestamp through body. The timestamp is still written last.

**Checkpoint**, fixed 44 bytes, same for every store type:

```
i64 marker
u32 count        # messages before it, acked ones included
u32 msg_bytes    # bytes of message records before it
i64 first_offset # streams, else 0
i64 first_ts     # streams, else 0
i64 last_ts      # streams, else 0
u32 crc32c       # of the fields above
```

Rules:

- A checkpoint is appended **only after the bytes before it are synced** (here and on in-sync followers). So a valid checkpoint at the end of a file means the whole segment is durable and needs no read.
- It is appended when a segment is finished (rollover) and when the broker shuts down cleanly.
- A reopened write segment keeps it and appends after it. Followers can only append, so it can't be overwritten without resending the segment. Readers skip it.
- `msg_bytes` keeps the byte stats exact when earlier checkpoints are in the segment.
- It is only ever looked for at `file size - 44`, never searched for, since publishers control body bytes.
- No checkpoint is written when nothing was written since the last one, or for non-durable queues.
- `mfile.size` stays the end of records, so the many `pos == size` checks keep working.

## Design decisions

- **v4 segments are read in place**, not rewritten. They keep their `meta.<seg>` files and today's load path. Each store rolls its v4 write segment over once at first load, so writes only go to v5 segments. A `Set` of v4 segment ids per store (empty once they age out) tells readers which format a segment has.
- **`sp.bytesize` and `Message#bytesize` include the 4 CRC bytes** for v5, so every seek and advance stays `sp.bytesize`. Queue byte stats grow by 4 per message.
- **CRC mismatch during a load scan ends that segment's data there**: erased in the write segment, logically cut in a finished one, logged with the bytes dropped. Same as a torn message today. Dropping just the one message and continuing is left for the scrub work in 2751.
- **CRCs are verified only when a segment is scanned at load.** Not on delivery.
- **No periodic checkpoint.** After a crash the write segment is read in full, as today. See Follow-ups.
- **Data dir `schema_version` goes 4 to 5.** A v4 data dir is accepted and bumped at start; older versions refuse a v5 dir. No downgrade.

## Steps

Each step is a commit that passes its specs.

### 1. CRC32C (`src/lavinmq/crc32c.cr`, new)

- `CRC32C.update(bytes : Bytes, crc : UInt32) : UInt32`, no allocation.
- Software slicing-by-8 as the baseline. Builds use generic CPU targets (no `--mcpu` in `Makefile`), so a hardware path (SSE4.2, ARMv8 CRC) needs runtime detection. Spike it first; ship software-only if it doesn't work cleanly on both architectures.
- Spec against the known vectors (`"123456789"` gives `0xE3069283`), and chained updates equal one update.

### 2. Schema versions (`src/lavinmq/schema.cr`)

- `Schema::VERSION = 5`; `Schema.verify` gets a `when 4` branch that rewrites the file to 5 with `FileSystem.replace`. The new missing-file and pre-v4 checks on `main` stay as they are.
- `SchemaVersion::VERSIONS[:message] = 5`; `verify(MFile, :message)` accepts 4 and 5 and returns the version.
- `MessageStore#create_segment` writes the message version, not `Schema::VERSION` (`message_store.cr:667,670`).

### 3. Message record (`src/lavinmq/message.cr`, `segment_position.cr`)

- `Message#to_io(MFile)` and `BytesMessage#to_io(MFile)`: after the body, compute the CRC over the 8 timestamp bytes (from the value) then over the mapping from `pos + 8`, append it, then write the timestamp. `write_message`'s erase on failure is unchanged.
- `BytesMessage.skip(io, crc : Bool)` and `from_bytes(bytes, crc : Bool)`; `BytesMessage` remembers its trailer size for `bytesize`. `Message#bytesize` adds 4.
- `BytesMessage.valid_crc?(record : Bytes)` for the load scan.
- Keep `MIN_BYTESIZE` as the v4 minimum (used for ack file capacity and sanity checks, smaller is safe).

### 4. Checkpoint record and readers

- New `src/lavinmq/segment_checkpoint.cr`: a struct with `to_io`, `from_bytes?` (nil unless marker and CRC match), `BYTESIZE`, and `at?(mfile, pos)` (marker check).
- Every loop that walks records skips a checkpoint and passes the segment's format to `skip`/`from_bytes`:
  - `message_store.cr`: `first?`, `shift?`, `produce_metadata`, the acked-message skip in the load path, requeued reads (`[]`, `envelope`).
  - `stream_message_store.cr`: `offset_at`, `find_offset_in_segments`, `shift?`, `scan_last_ts`, first-timestamp read. The end-of-segment checks there are `while` loops on `main` now, which fits.
  - `delayed_message_store.cr`: `build_index`.
- Byte stats that use `size - 4` take `msg_bytes` instead: `message_store.cr:887`, `stream_message_store.cr:366,394`. The store tracks `msg_bytes` per segment next to `@segment_msg_count`.
- Room: the rollover check (`message_store.cr:555`) and new segment capacity (`:654`) reserve `BYTESIZE`; rollover truncates to `size + BYTESIZE` (`:649`).

### 5. Writing checkpoints after sync

- `MFile`: an atomic `synced_size`, set by `Persister#drain` for each file in the batch after its sync and `wait_for_followers` (`persister.cr:418`), to the size captured when the batch was swapped out. A batch that is discarded (fenced, or leadership lost) sets nothing, so no checkpoint follows.
- Rollover (`open_new_segment`): mark the finished segment dirty for every store type (generalise `Persister#sync_soon`, drop its meta path argument) and remember it as pending.
- `push` and `open_new_segment` check the pending segment (one nilable ivar) and append its checkpoint once `synced_size >= size`. This runs under the queue's `@msg_store_lock`, so no new cross-thread access to the store.
- With `sync` disabled the checkpoint is appended at once.
- Replicate with `append(path, pos, BYTESIZE)`.
- Streams fill the three stream fields; `write_metadata` overrides become checkpoint field providers.

### 6. Clean close

On `main`, `Server#close` now closes the persister before the vhosts, and ends with `wait_for_acks(5.seconds)` so shutdown writes reach the followers. That replaces the follower flush an earlier draft of this plan added.

- `VHost#close` (`vhost.cr:636`), after the connections are closed and before the queues close: sync the data dir (the existing `sync`, which falls back to a direct syncfs once the persister is closed), `request_syncfs` on the replicator and `wait_for_acks`. Then close each store as synced.
- `close_store` appends a checkpoint to the pending segment and the write segment only when told they are synced, or when `synced_size >= size`. It does no fsync of its own. The append and its replication go **before** `register_file(path)` and `close` (`message_store.cr:494`).
- A store closed outside a shutdown (queue closed on error, vhost deleted) may get no checkpoint. Its write segment is then scanned at the next load, as today.
- If the node was fenced, or the followers didn't ack in time, no checkpoints are written.
- Measure shutdown time with 10k streams.

### 7. Load (`load_stats_from_segments`)

Per segment:

- **v4**: today's path unchanged (`read_metadata_file`, `count_messages`, legacy meta write).
- **v5 with a valid checkpoint at `size - 44`**: take count, `msg_bytes` and stream fields from it, subtract acked messages as today, read nothing else.
- **v5 without one**: scan with CRC verification. A finished segment then gets a checkpoint so it isn't scanned again: fsync, append, replicate (`append`, or `replace_file(mfile)` if the scan cut it). It is mapped read-only, so reopen it with capacity `size + 44` for this. The write segment gets its checkpoint at close.
- v4 write segment: roll over once (precedent: `store_offset_after_dropped_segment`).
- Streams: keep the `first_offset` recomputation from the previous segment; `delete_empty_segment`'s meta read stays for v4 only.
- `recount_from_segments` stays as the fallback for a checkpoint that counts wrong.

### 8. Remove meta files for v5

- `meta_file_name`, `delete_meta_files`, `including_meta:`, and the meta paths passed to `Persister#unlink_after_sync` and the new `unlink_acks_after_sync`, only act when the segment is v4 (a missing file is already tolerated).
- `PriorityMessageStore` migration regex keeps `meta`.

### 9. Specs

Extend existing files (several changed on `main`, so find the cases by name):

- `spec/message_store_spec.cr`: checkpoint at rollover only after sync; none after a crash image (`crash_image`); clean close then reopen reads no segment data (`AdviceOnLoadStore`); messages appended after a checkpoint are delivered in order and byte stats reach zero when all are consumed; CRC mismatch in the write segment and in a finished one; forged checkpoint bytes inside a body are not used; checkpoint with a wrong count falls back to recount; replication of checkpoints (`SpyReplicator`).
- `spec/msg_segment_meta_files_spec.cr`: rewrite for checkpoints; keep v4 cases using a fixture written in v4 format.
- `spec/schema_version_spec.cr`: v4 dir bumped, v4 and v5 segments accepted, new segments carry 5.
- `spec/stream_queue_spec.cr`: offsets and timestamps from a checkpoint; offset lookup and consuming across an embedded checkpoint; zero-filled segment cases.
- `spec/delayed_message_exchange_spec.cr`, `spec/priority_queue_spec.cr`: index build and migration over v5 and v4.
- `spec/persister_spec.cr`: synced paths no longer include a meta file; `synced_size` set after a drain, not after a discarded one.
- `spec/clustering_spec.cr`, `spec/clustering/join_race_spec.cr`: follower files byte-equal including checkpoints; a promoted follower loads without scanning after a clean leader stop.
- A v4 upgrade spec: a store written in v4 (helper that writes the old record layout) loads with the same counts, delivers, and rolls to a v5 segment.

### 10. Docs

- `docs/storage.md` (layout, `meta` line), `CONTRIBUTING.md` Storage Architecture (record layout), `docs/clustering.md` (upgrade followers first; an old node can't be promoted over a v5 data dir), `CHANGELOG.md` (format change, no downgrade, stats grow 4 bytes per message).

## Verification

- `make test SPEC=...` per step for the files above, `make lint`, `crystal tool format`, then `make test` once.
- Upgrade: write a data dir with the current `main` build (classic, priority, delayed, stream, MQTT session), start the new build, compare message counts and stream offsets; confirm `main` then refuses the dir.
- Crash: publish with and without confirms, `kill -9`, restart; all confirmed messages present, checkpoints absent only on unsynced segments.
- Startup: 1,000 streams with data in their write segments; compare cold-cache start time and bytes read (`/proc/<pid>/io`) for clean stop vs `kill -9` vs `main`.
- Throughput: `lavinmqperf throughput` at 16 B and 128 KiB, with and without confirms, against `main` (2751 asks for this).
- Cluster: 3 nodes, clean leader stop, check follower segment hashes equal the leader's and the promoted node loads without scanning; publish after the failover and check the hashes again.

## Follow-ups (not in this change)

- Crash case for the write segment: a checkpoint written while the queue is idle, plus a way to find it in a file left at its capacity.
- Scrub, verify on delivery, repair from a replica (2751).
- Checksums for ack files.
