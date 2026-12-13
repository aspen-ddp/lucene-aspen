# Durable translog in Aspen: design

Date: 2026-12-12. Status: the core log is built (`AspenLog`).

The OpenSearch translog this spec also designed was moved, with the rest of the OpenSearch work, to
`../lucene-aspen-opensearch` (`docs/superpowers/specs/2026-12-12-opensearch-translog-design.md`): lucene-aspen stays
agnostic of its users. What remains here is the core log, and the OpenSearch facts that shaped it.

## Intent

OpenSearch acknowledges a write only once its operation is in the remote translog, so acknowledged writes survive the
loss of every node, and a promoted primary replays them. lucene-aspen keeps only committed data across a writer
crash. This work adds a durable, fenced operation log stored in Aspen, and an OpenSearch translog built on it, so that
an OpenSearch shard whose index lives in Aspen (the copy-free route, now planned in `../lucene-aspen-opensearch`: `AspenDirectory` per shard,
replicas reading the primary's index in place) loses nothing it acknowledged when its primary dies.

OpenSearch is the primary consumer and shapes the design. Applications can use the core log directly.

## Goals

- `AspenLog`, in lucene-aspen: an append-only log of opaque byte records per index, stored in Aspen, appended only
  under the `write.lock` fence, readable from any position, trimmed from the front by its owner.
- An append completes only once its record is durable in Aspen; a writer that was taken over can append nothing.
- Concurrent appends are grouped into one Aspen transaction (group commit).
- A new writer that takes `write.lock` sees every record any earlier writer's append completed.

## Non-goals

- Interpreting records. The core log never parses what it stores.
- Readers other than the log's writer. Only the instance holding `write.lock` opens and reads the log; there are no
  reader leases or registrations on log objects.
- Trimming the log in the transaction that commits `segments_N`. Replay starts from a point the commit records, so an
  atomic trim adds nothing to correctness; trimming is a separate, later step.

## Anti-goals (a failure even if it works)

- Acknowledging a write that a successor writer will not replay.
- A shard that needs any local file to recover: route B exists so that any node can take over a shard by opening it.
- A dependency on OpenSearch, or any OpenSearch-specific code, in lucene-aspen.
- A replay that returns records out of append order, or a record twice within one read.

## Constraints

- lucene-aspen's rules (`CLAUDE.md`): crash-only; Aspen's transaction invariants (a pin in every transaction, one
  update per object per transaction, the pointer of every allocated object stored); every writer transaction that
  changes metadata takes the fence's shared revision lock; persisted formats in the library's own `.proto`, versioned.
  `docs/Design.md` describes the log once it lands (marked planned until then).
- OpenSearch 3.10.1 (`../OpenSearch`) runs Lucene 10.6.0 and a plugin cannot bundle its own Lucene, so lucene-aspen
  builds against Lucene 10.6.0 too (moved down from 10.6.1 in this change, which nothing in it needed), and both
  projects keep their Lucene version in step with OpenSearch's.

## Approaches considered

How an OpenSearch translog is built on the log, and the approaches considered for it, are in the moved spec.

Earlier choices, made in the conversation that led here:

- **Opaque records over Lucene operations.** The log stores bytes and assigns positions; OpenSearch (and Solr) have
  their own operation formats and versioning, and a log of Lucene operations would duplicate them.

## Design: the core log (lucene-aspen)

### API (shape; names are the builder's)

```scala
// A handle on the log `name` of the directory's index. Construction touches nothing in Aspen. The log binds at its
// first operation, which requires the directory to hold write.lock then (else it fails): it reads the log state
// (creating it on first use), keeps that lock's FenceHolder and fails WriterFenced once the fence moves.
AspenLog(directory: AspenDirectory, name: String, historyId: String, options: LogOptions): AspenLog

log.append(record: Array[Byte]): Future[LogPosition]          // completes once durable
log.append(records: Seq[Array[Byte]]): Future[Seq[LogPosition]] // contiguous, in order, one batch
log.enqueue(records: Seq[Array[Byte]]): (Seq[LogPosition], Future[Unit]) // positions at once, durability later
log.read(from: LogPosition): LogCursor                         // records at or after `from`, in order, up to the end
                                                               // as of the call
log.readAt(position: LogPosition): Array[Byte]                 // one record
log.start: LogPosition   // first live position (after trims)
log.end: LogPosition     // position after the last durable record
log.trimBefore(position: LogPosition): Future[Unit]

// Helper for applications that commit with Lucene directly (OpenSearch does not use it: its commits record a local
// checkpoint and the manager maps that to a position): records `log.end` (or a given position) in commit user
// data under a library-defined key, and reads it back from a SegmentInfos
AspenLog.commitPoint(...)
```

- **Positions.** `LogPosition(segment: Long, offset: Long)`, ordered, where a *segment* is one log DataObject (below)
  and `offset` the byte offset of a record's frame in it. Positions are never reused within a history. The OpenSearch
  manager maps them onto `Translog.Location(generation = segment, translogLocation = offset, size)`.
- **History.** A log carries a `historyId` (opaque string). Opening with a different one than stored starts a new,
  empty history in one fenced transaction and trims everything of the old one. OpenSearch passes its translog UUID
  (`Translog.TRANSLOG_UUID_KEY` of the last commit), which it changes whenever it starts a new history (store
  recovery, peer recovery, restore); applications pass any id they keep in their commits.
- **Durability modes** belong to the caller: awaiting the future is "per request", not awaiting it is "async". The
  library only bounds batching (`LogOptions`: maximum batch bytes, maximum linger before a batch is sent, default 0:
  send as soon as the previous batch is done).

### Storage

- A new root key `logs` holding a tiered key-value list (unsigned byte order, nodes on the metadata allocator),
  inserted by the first `AspenLog.open` on an index (`requireDoesNotExist`, replay-safe; a racing first open re-reads,
  as a lock's first use does). Existing indexes simply lack it until then; no migration.
- Per log, in that tree: a **state key** (`log name`) holding a `LogState` record (`format_version`, history id,
  `start` position), and **segment keys** (`log name, segment number` big-endian) holding each
  segment's DataObject pointer.
- **Segments** are DataObjects on the content allocator, grown by appends (as chunks are) up to the index's chunk
  size; the batch that would overflow a segment allocates the next one in the transaction that inserts its segment key
  (the next segment number is the last segment key's plus one, so adding a segment does not write the state). A
  batch is always one transaction: the rest of the current segment plus as many new segments as it needs, all
  allocated in it, so a log never holds part of a batch. A batch closes at `LogOptions.maxBatchBytes`, except that a
  single larger record is a batch of its own.
- **Record frame:** `length (u32) | crc32 of the payload (u32) | payload`. The frame lets a cursor walk a segment
  without an index; the CRC detects a torn or wrong read (Aspen guarantees integrity, so a mismatch is an `IOException`,
  never skipped). **A record may span segments** (my call: OpenSearch documents larger than the 8 MiB default chunk size
  are legitimate, and failing them, or the shard, would be a regression against OpenSearch's own translog): a frame's
  payload that does not fit is continued right after the next segment's header. A frame's 8-byte header is never split:
  a segment with less room than that is left short and the frame starts in the next one. A record (and the records of
  one call together, which are one batch) is at most `LogOptions.maxRecordBytes` (default 16 MiB, at most 24 MiB;
  amended in the final review): a batch is one Aspen transaction, and an Aspen store silently drops a prepare whose
  crash-recovery-log bytes exceed one CRL stream's per-transaction bound (about 32 MiB at the smallest stream), which
  would leave the batch unknown and break the log, so a larger call fails `IllegalArgumentException` before joining a
  batch. A record's position is that of its frame's start. The frame layout has a version: the segment's first bytes are
  a header with `format_version` and the history id, written in the transaction that allocates it, so a cursor never
  reads a segment of another history.
- Formats (`LogState`, the segment header) go in `lucene_aspen.proto`, versioned like every record.

### Appending

- One batch in flight per log. Appends arriving while a batch is in flight join the next one. A batch is one Aspen
  transaction: `tx.append` to the current segment at the held `AppendPosition`, plus `FenceHolder.guard` (shared lock
  on the fence revision). That makes the log the first place appends are fenced; today's file appends are not, which
  is harmless for files (only a fenced `close` makes a file visible) but not for a log whose append is an
  acknowledgement. A batch that starts a segment is instead the allocation plus the segment-key insert plus the state
  update, also guarded.
- Unknown outcome: recognised as `AspenIndexOutput` does, by the revisions each attempt would leave the segment at
  (`readAppendPosition`), retried within `ioTimeout` by `LeaseManager.retrying`. A batch whose outcome stays unknown
  past `ioTimeout`, or that fails, fails every append in it and makes the log *broken*: every later call fails with the
  same cause. A broken log is not repaired in place: the owner reopens it (OpenSearch fails the shard, a tragic
  event, and reallocates it). Reopening reads the true end, so a batch that did commit is then replayed, which is
  allowed: its appends were not acknowledged.
- `WriterFenced` (the fence moved, or was freed by a forced `AspenIndex.delete`) also breaks the log.
- Sequencing: positions increase in the order batches commit and, within a batch, in the order appends joined it.

### Reading and replay

- **Binding and replay order.** In OpenSearch the engine's `IndexWriter` takes `write.lock` in the engine
  constructor, after `createTranslogManager`; recovery (`recoverFromTranslog`) and every append come later, so the
  lazy bind sees the lock held. (`Store.trimUnsafeCommits`, which runs earlier, opens and closes an `IndexWriter` of
  its own; it does not touch the log.) A bind after a takeover is therefore always after the fence moved, so the old
  writer can append nothing the replay misses.
- Reads use settled reads (`client.settledReaderBy`), so a successor writer, whose takeover bumped the fence and so
  excludes any later append by the old writer, sees every batch the old writer had committed. A cursor reads the
  segment keys from its start position on, then each segment's bytes in ranges (`readRange`), not through the block
  cache. Reading a segment past its last complete frame is an `IOException`.
- The log's writer is its only reader, so trimming needs no reader registrations: `trimBefore` is never called
  concurrently with a cursor over the trimmed range by a correct owner, and a cursor that finds a segment freed
  (`InvalidObject`) fails `IOException`.

### Trimming

- `trimBefore(p)`: one fenced transaction moves the state's `start` to `p` (never backwards); then segments wholly
  before `p` are freed in batches of `reclaimBatch` (refcount 0 with `deferAllocationRelease`, segment keys deleted at
  their revisions, each batch fenced). A crash between the two leaves segments below `start` that the next
  `trimBefore`, or `open`, frees. A partly trimmed segment stays until wholly behind `start`.
- `AspenIndex.delete` frees every segment of every log and deletes the `logs` tree, in its step 3 and 4.

## Testing

- **lucene-aspen** (`AspenLogSuite`, in-memory Aspen as today): append and read back in order across segments; group
  commit (concurrent appends share transactions); an append by a writer that was taken over fails `WriterFenced` and
  is not visible to the successor; every completed append is visible to the successor after a simulated crash; unknown
  outcomes (Aspen's test fixtures can drop replies) neither lose nor duplicate a record; trimming frees segments and
  survives a crash between its steps; a new history id empties the log; `AspenIndex.delete` frees log objects;
  oversized records are refused.

## Docs

- lucene-aspen `docs/Design.md`: the log (storage model, appending, fencing, trimming, deletion), marked planned until
  built; "What it is" no longer says there is no translog once it lands; Ideal / not appropriate updated (durability of
  acknowledged writes for applications that use the log).

## Left to the builder

Names; `LogOptions` defaults.
