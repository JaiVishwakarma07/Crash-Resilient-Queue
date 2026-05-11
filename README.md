# Crash-resilient job queue (`drq`)

A **portfolio-grade** C++20 library: **append-only WAL**, **CRC-framed records**, **replay recovery** with **torn-tail truncation**, **watermark acknowledgements**, and **multi-threaded** producers/consumers. Written for roles that care about **durability**, **storage basics**, and **clear operational semantics**.

**Target level:** ~2 years experience — substantial enough to discuss in system-design interviews, small enough to read in one sitting.

---

## Why this belongs on a resume

- **Durable messaging:** documents *exactly* what survives process crash vs power loss (`fsync` policy).
- **Recovery:** sequential WAL replay, checksum validation, explicit tail salvage vs mid-file corruption policy.
- **Concurrency:** mutex + condition variables, backpressure (`max_pending_messages`), ThreadSanitizer-friendly scope.
- **Operational shape:** runtime **metrics**, **CLI** for live demos, **benchmark** with latency percentiles + cold reopen.

**Example bullets (tailor numbers after you run `dq_bench`):**

- Implemented a crash-resilient FIFO job queue in **C++20** with a **write-ahead log**, per-record **CRC32**, and **startup replay** that truncates torn tails after the last valid record.
- Delivered **at-least-once** semantics with **durable watermark acks**; rolled back partial WAL appends when `fsync`/flush fails to avoid orphan bytes.
- Added **multi-producer / multi-consumer** tests, **dequeue_wait** coverage, and a small **CLI** plus **latency benchmark** (mean / p50 / p90 / p99) for strict vs batched durability.

---

## Architecture (high level)

```mermaid
flowchart LR
  subgraph api [API]
    ENQ[enqueue]
    DEQ[try_dequeue / wait]
    ACK[ack watermark]
  end
  subgraph mem [In-memory view]
    PEND[pending deque]
    SEQ[next_seq / acked_seq]
  end
  subgraph wal [WAL file]
    LOG[append-only records]
  end
  ENQ --> SEQ
  ENQ --> LOG
  ENQ --> PEND
  DEQ --> PEND
  ACK --> LOG
  ACK --> SEQ
  LOG -. replay on open .-> PEND
```



Full byte layout, recovery steps, and trade-offs: **[DESIGN.md](DESIGN.md)**.

**Deep dive + interview Q&A (HTML):** **[docs/project_deep_dive_and_interviews.html](docs/project_deep_dive_and_interviews.html)** — sidebar navigation, section cards, byte-level diagrams, annotated code from `src/`, collapsible interview groups.

---

## Guarantees (short)


|             |                                                                                               |
| ----------- | --------------------------------------------------------------------------------------------- |
| Delivery    | **At-least-once** (consumers should be idempotent or dedupe by `seq`)                         |
| Ordering    | **FIFO** (single log)                                                                         |
| Ack         | `**ack(W)`** = all messages with `seq ≤ W` are durably complete                               |
| Strict mode | `fsync_each_record == true` — `enqueue`/`ack` return after OS flush (best effort per OS/disk) |
| Fast mode   | No per-record sync — higher throughput, **documented** loss window on hard failure            |


---

## Build & test

```bash
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build
ctest --test-dir build --output-on-failure
```

**Sanitizers (recommended on Linux/macOS):**

```bash
cmake -B build -DCMAKE_CXX_FLAGS="-fsanitize=address,undefined -g"
cmake --build build
./build/drq_tests
# With threads:
cmake -B build -DCMAKE_CXX_FLAGS="-fsanitize=thread -g"
```

---

## Programs


| Target      | Purpose                                                   |
| ----------- | --------------------------------------------------------- |
| `drq` (lib) | Link into your service                                    |
| `drq_tests` | Regression + MT stress + wait + stats                     |
| `dq_bench`  | Throughput / latency percentiles + cold **reopen** timing |
| `dq_cli`    | **Demo** — `put`, `get`, `wait`, `ack`, `info`            |


**CLI quick demo**

```bash
./build/dq_cli put /tmp/jobs.wal hello world
./build/dq_cli get /tmp/jobs.wal
./build/dq_cli ack /tmp/jobs.wal 1
./build/dq_cli info /tmp/jobs.wal
```

**Benchmark**

```bash
./build/dq_bench /tmp/bench.wal sync 1000    # strict durability, 1000 msgs
./build/dq_bench /tmp/bench.wal nosync 8000  # if argv[2] != sync → no per-record fsync
```

*(Second argument: use anything other than `sync` for fast mode — e.g. `fast`.)*

---

## Repository layout

```
include/drq/     headers (queue, record format, WAL, stats, version)
src/             implementation
tests/           `drq_tests`
tools/           `dq_bench`, `dq_cli`
DESIGN.md        format + recovery + concurrency rationale
```

---

## Interview talking points

1. **Why append-only?** Simple crash story; no in-place updates on the hot path.
2. **Why watermark ack vs per-message?** Fewer WAL records; fits FIFO workers; mention when you’d switch to per-message ack.
3. **What happens if `fsync` fails?** Truncate back to pre-append offset so we don’t leave a half-committed record.
4. **Next steps if this were production:** segment rotation, compaction, optional mmap, dedicated writer thread, visibility timeout.

---

## License

Use freely for learning and portfolio; add a license file if you publish publicly (e.g. MIT).