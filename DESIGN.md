# Design: crash-resilient queue (`drq`)

## Problem

Provide a **single-host**, **embedded** job/message queue where:

- Producers and consumers run in one process (library model).
- **Crash or restart** must not silently drop work that was not durably acknowledged.
- The implementation should be small enough to reason about in an interview and to extend (compaction, mmap, multi-segment WAL).

## Guarantees


| Property            | Status                                                                 |
| ------------------- | ---------------------------------------------------------------------- |
| Ordering            | **FIFO** per queue file among successfully enqueued messages           |
| Delivery            | **At-least-once** after durable `enqueue` (see `fsync_each_record`)    |
| Ack                 | **Watermark**: `ack(W)` means all messages with `seq ≤ W` are complete |
| Tail crash          | **Truncate** incomplete trailing bytes after last valid record         |
| Mid-file corruption | **Fail open** (full record with bad CRC / bad header)                  |


**Not provided:** exactly-once, cross-machine replication, distributed consensus, unbounded disk (no compaction in v1).

## On-disk format

Append-only byte stream. Each record:

1. **32-byte header** (little-endian):
  - `u32` magic `0x31514444`
  - `u16` version `1`
  - `u16` type: `1` = Data, `2` = AckWatermark
  - `u64` seq (message id for Data; watermark value for Ack)
  - `u32` payload length
  - `u32` CRC32 (IEEE polynomial) over payload bytes
  - `u32` CRC32 over the first 24 bytes of the header
  - `u32` reserved / zero
2. **Payload** (`payload_len` bytes, may be zero for ack records)

Committed record ⇔ header CRC and payload CRC validate.

## Recovery

1. Scan from offset `0` with validated length checks.
2. If fewer than 32 bytes remain → **truncate** to last good end (drop partial header).
3. Read header; if magic/version invalid:
  - at offset `0` → **error** (not our file or catastrophic),
  - else → **error** (mid-file corruption).
4. If `off + record_size > file_size` → **truncate** to last good end (torn tail).
5. If full record present but CRC fails → **error** (mid-file corruption).
6. Otherwise apply record to in-memory state:
  - **Data**: if `seq > acked_watermark`, append to pending deque.
  - **AckWatermark**: `acked = max(acked, seq)`; drop pending messages with `seq ≤ acked`.

After scan: `next_seq = max_seen_data_seq + 1` (minimum `1`).

## Concurrency

Single **mutex** protects WAL append, sequence assignment, pending deque, and stats. **Condition variables** block producers when `max_pending_messages` is set, and block consumers in `dequeue_wait`.

This is intentionally boring: easy to justify in interviews and amenable to ThreadSanitizer.

## Durability / failure handling

- `**fsync_each_record == true`**: `enqueue` / `ack` return only after `FlushFileBuffers` / `fsync` succeeds; append is rolled back (truncate to pre-append size) if sync fails.
- `**fsync_each_record == false**`: higher throughput; last records may be lost on power loss — document in README.

## Metrics (`DurableQueueStats`)

Counters are updated under the same mutex as queue state so snapshots are self-consistent. Use for demos, benchmarks, and “production-shaped” logging hooks.

## Extensions (good interview follow-ups)

- **Compaction**: copy live tail to new segment + atomic swap; or checkpoint + truncate.
- **Dedicated writer thread**: MPSC in-memory buffer + single WAL appender (latency vs throughput).
- **Visibility timeout**: redeliver if no ack within `T` (requires in-flight set + timers or epoch in WAL).
- **Per-message ack**: more WAL writes, flexible completion order.

