# Durable translog in Aspen: design

Date: 2026-12-12. Todo item 1. Status: designed, not built.

## Intent

OpenSearch acknowledges a write only once its operation is in the remote translog, so acknowledged writes survive the
loss of every node, and a promoted primary replays them. lucene-aspen keeps only committed data across a writer
crash. This work adds a durable, fenced operation log stored in Aspen, and an OpenSearch translog built on it, so that
an OpenSearch shard whose index lives in Aspen (the copy-free route of Todo item 4: `AspenDirectory` per shard,
replicas reading the primary's index in place) loses nothing it acknowledged when its primary dies.

OpenSearch is the primary consumer and shapes the design. Applications can use the core log directly.

## Goals

- `AspenLog`, in lucene-aspen: an append-only log of opaque byte records per index, stored in Aspen, appended only
  under the `write.lock` fence, readable from any position, trimmed from the front by its owner.
- An append completes only once its record is durable in Aspen; a writer that was taken over can append nothing.
- Concurrent appends are grouped into one Aspen transaction (group commit).
- A new writer that takes `write.lock` sees every record any earlier writer's append completed.
- A new project, `../lucene-aspen-opensearch`, holding everything that depends on OpenSearch: `AspenTranslogManager`
  (an OpenSearch `TranslogManager` over `AspenLog` that keeps no local files), an engine that uses it, and an
  `EnginePlugin` registering that engine.

## Non-goals

- The rest of the copy-free route: the `IndexStorePlugin` that gives each shard an `AspenDirectory`, how a node gets
  its `AspenClient` and maps a shard to an Aspen index, the replica mode in which replicas read the primary's index in
  place, and shard allocation and promotion across nodes. All of that is Todo item 4. This work is tested at the
  engine level (below), not as a running cluster.
- Faster writer failover (Todo item 2). A takeover still waits for `leaseExpiry`.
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
- OpenSearch's `Translog` cannot be subclassed from a plugin: it has a package-private abstract method (`drainSync`),
  and a plugin's classes are in their own classloader, so not in the same runtime package. The seam is the public
  `TranslogManager` interface, returned by `InternalEngine.createTranslogManager` (protected; `IngestionEngine`
  already overrides it).
- `InternalEngine.getLocalCheckpointTracker()`, and the constructor that takes a tracker supplier, are package-private.
  `InternalTranslogManager` reports each operation that became durable by calling
  `tracker.markSeqNoAsPersisted(seqNo)`; OpenSearch's persisted local checkpoint, and from it the global checkpoint,
  depend on this. The engine constructor also reads a local translog file. See "Reaching OpenSearch engine internals".

## Approaches considered

For the OpenSearch side (the core log is the same under each):

1. **A `TranslogManager` that keeps no local files (chosen).** Implements the interface directly over `AspenLog`:
   operations serialized with OpenSearch's public `Translog.writeOperationNoSize` / `readOperations`, appends, syncs
   that wait on the append futures, replay, snapshots by sequence number, trimming by term as marker records that reads
   skip. Recent operations kept in memory so realtime get rarely reads Aspen. A shard holds no local state, which is
   the point of route B; the cost is writing and testing translog behaviour OpenSearch already has.
2. **A wrapper over OpenSearch's local translog.** Each operation goes to the local translog and to Aspen; a takeover
   rebuilds a local translog from Aspen first. Reuses OpenSearch's tested reads, snapshots and stats, but needs local
   disk, writes twice, keeps two copies that can disagree and adds a rebuild step to every takeover. Rejected: it
   brings back the local state route B removes.
3. **Subclassing `Translog`**, as OpenSearch's `RemoteFsTranslog` does. Ruled out by the classloader constraint.

Earlier choices, made in the conversation that led here:

- **Route B over route A.** Route A (Aspen as the blob repository of OpenSearch's remote store) already gets a
  durable translog from OpenSearch's own `RemoteFsTranslog` and needs no log here; it would use little of
  lucene-aspen. Route B (copy-free shards) needs this log, since OpenSearch's remote translog comes only with its remote
  segment store.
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

## Design: the OpenSearch project (`../lucene-aspen-opensearch`)

### Project setup

Mirrors lucene-aspen: sbt, Scala 3 (quiet syntax), `CLAUDE.md` adapted from lucene-aspen's (including keeping
`docs/Design.md` current and dated specs under `docs/superpowers/specs/`), its own `docs/Design.md`. Depends on
lucene-aspen (published locally with `sbt publishLocal`, as Aspen is to lucene-aspen) and on OpenSearch 3.10.1 (its
`server` jar, provided at runtime) and OpenSearch's test framework for tests. Builds an OpenSearch plugin zip
(descriptor, the plugin's jars, not OpenSearch's or Lucene's). Code under `io.github.aspen_ddp.lucene.opensearch`.
Its `CLAUDE.md` notes that lucene-aspen changes need `sbt publishLocal` there first, and that `../OpenSearch` is the
reference checkout.

### `AspenEngine` and `AspenEnginePlugin`

- `AspenEngine extends InternalEngine`, overriding `createTranslogManager` to return an `AspenTranslogManager` for the
  shard's `AspenDirectory`, found by unwrapping `engineConfig.getStore().directory()` (`FilterDirectory.unwrap`). A
  shard whose directory is not an `AspenDirectory` fails engine creation with a clear error.
- `AspenEnginePlugin implements EnginePlugin`, returning an `EngineFactory` for `AspenEngine` when an index setting
  enables it (the setting's name is the builder's).

### `AspenTranslogManager`

Implements `TranslogManager` over one `AspenLog` named `translog`, history id = the translog UUID OpenSearch passes to
`createTranslogManager`. Its semantics follow `InternalTranslogManager` and `Translog` (read them as the reference)
method by method:

- **add(op) / add(ops):** serializes each op (`Translog.writeOperationNoSize` into a buffer) and joins the log's next
  batch, returning its `Location` at once without waiting for durability. The core log therefore needs a non-waiting
  form of append that returns the position immediately and a future for durability (positions are assigned in memory at
  join time; a batch that fails breaks the log; positions of durable records are never reused, but those assigned to a
  failed batch may be given again by the log opened anew). It records the op's sequence number and primary term with its
  position, for persisted-checkpoint reporting and for in-memory reads.
- **ensureTranslogSynced(locations) / syncTranslog:** wait until the batches holding those locations (all pending, for
  `syncTranslog`) are durable, bounded by `ioTimeout`; a broken log throws (OpenSearch fails the shard).
- **Persisted checkpoint:** when a batch becomes durable, each of its ops' sequence numbers is marked persisted on the
  engine's `LocalCheckpointTracker` (reached by reflection; see "Reaching OpenSearch engine internals"). Ops replayed from the log
  during recovery are already persisted; `InternalEngine` marks those itself.
- **recoverFromTranslog(runner, localCheckpoint, recoverUpToSeqNo) / restoreLocalHistoryFromTranslog:** a snapshot of
  ops with `localCheckpoint < seqNo <= recoverUpToSeqNo`, read from the log's start, run through the runner; same
  pending-recovery flag and `ensureCanFlush` behaviour as `InternalTranslogManager`.
- **newChangesSnapshot(from, to, requiredFullRange):** reads the log from its start, keeps ops in range, and resolves
  duplicates of one sequence number as `Translog`'s `MultiSnapshot` does (the op of the highest primary term wins;
  later in the log wins on a tie), honouring trim markers (below). `requiredFullRange` fails as `Translog.newSnapshot`
  does when ops in the range are missing. The snapshot reads lazily.
- **trimOperationsFromTranslog(belowTerm, aboveSeqNo):** appends a trim marker record (its own record type, framed by
  the manager, not the core) and waits for it; reads drop ops with `term < belowTerm && seqNo > aboveSeqNo` that come
  before the marker.
- **Index by sequence number.** On bind the manager scans the retained log once (recovery reads it anyway) and
  keeps, in memory, the position, sequence number and primary term of every retained op, plus the trim markers and
  the last global-checkpoint record; `add` extends it. Snapshots and trimming use it to find positions without
  scanning. With soft deletes OpenSearch retains only uncommitted ops by default, so the retained log, and the takeover
  read, is about the operations since the last flush (`index.translog.flush_threshold_size`, 512 MiB by default);
  larger retention settings make takeover read more, which `docs/Design.md` states.
- **Global checkpoint.** `Store.trimUnsafeCommits` and `getLastSyncedGlobalCheckpoint` need the global checkpoint as
  of the last durable sync. The manager appends a small global-checkpoint record (its own record type) with every
  sync, in the same batch as the ops it covers, so the latest one in the log is the last synced value after a crash.
- **Trimming (trimUnreferencedTranslogFiles, trimUnreferencedReaders, rollTranslogGeneration):** compute the oldest
  position still needed, the first op with `seqNo > min(local checkpoint of the safe commit, min seq no to keep)`,
  then apply the passed `TranslogDeletionPolicy`'s retention by age and size, and `trimBefore` it. Before trimming
  past a trim marker that still matches a retained op, and past the newest global-checkpoint record, the manager
  re-appends them, and waits for that batch. A re-appended marker carries the position of the original, and applies
  to ops before that position, never to ops between the original and the copy (my call: it keeps markers correct and
  never pins the log). `rollTranslogGeneration` starts a new segment.
- **readOperation(location):** from an in-memory map of ops appended since the last refresh-sized window (bounded by
  bytes; the builder sizes it), else `log.readAt`.
- **Stats and queries:** `getTranslogStats` (operations and bytes, total and uncommitted, i.e. after the last commit's
  local checkpoint; earliest age), `getTranslogLastWriteLocation`, `isTranslogSyncNeeded`, `shouldPeriodicallyFlush`
  (uncommitted bytes over the threshold), `shouldRollTranslogGeneration` (false), `getMaxSeqNo`,
  `getLastSyncedGlobalCheckpoint` (the global checkpoint as of the last durable batch: each batch records the global
  checkpoint supplier's value when sent, kept in memory), `getTranslogUUID`, `getTranslogGeneration`, `getDeletionPolicy`
  (the one passed in), `drainSync` (blocks new batches until released), `getTragicExceptionIfClosed` (the broken log's
  cause), `skipTranslogRecovery`, `setMinSeqNoToKeep`, `onDelete`.
- **Faithfulness:** generations, `Location`s and stats must be right for every use `InternalEngine` and `IndexShard`
  make of the `TranslogManager` interface; `Translog`-class APIs outside that interface (`acquireRetentionLock`,
  `getMinGenerationForSeqNo`, file readers) are not reproduced.
- **Fencing:** the log is fenced by the shard's `write.lock`, which the engine's `IndexWriter` holds. OpenSearch's own
  `RemoteStoreFenceOwnership` is not implemented (that interface belongs to its remote store); the Aspen fence covers
  the same failure.

## Testing

- **lucene-aspen** (`AspenLogSuite`, in-memory Aspen as today): append and read back in order across segments; group
  commit (concurrent appends share transactions); an append by a writer that was taken over fails `WriterFenced` and
  is not visible to the successor; every completed append is visible to the successor after a simulated crash; unknown
  outcomes (Aspen's test fixtures can drop replies) neither lose nor duplicate a record; trimming frees segments and
  survives a crash between its steps; a new history id empties the log; `AspenIndex.delete` frees log objects;
  oversized records are refused.
- **lucene-aspen-opensearch**: `AspenTranslogManager` against the behaviour of `InternalTranslogManager` (OpenSearch's
  `TranslogTests` and `InternalEngineTests` are the reference for what to cover); an `EngineTestCase`-style suite
  running `AspenEngine` over an `AspenDirectory` on an in-memory Aspen system: index with `Durability.REQUEST`, crash
  the engine without a flush (stop the lease's renewal, as lucene-aspen's suites simulate a crash), open a new engine
  on another `AspenDirectory` instance once the lease expires, and check every acknowledged operation is recovered and
  the old engine can neither append nor commit.

## Docs

- lucene-aspen `docs/Design.md`: the log (storage model, appending, fencing, trimming, deletion), marked planned until
  built; "What it is" no longer says there is no translog once it lands; Ideal / not appropriate updated (durability of
  acknowledged writes for applications that use the log).
- `Todo.txt`: item 1's claim that lucene-aspen does better on fencing is out of date (OpenSearch 3.10 fences its remote
  translog with conditional writes, `RemoteStoreFence`), and item 4's two routes now have this decision recorded.
- lucene-aspen-opensearch `docs/Design.md`: the engine, the manager and their mapping, as implemented.

## Reaching OpenSearch engine internals (decided: work around in the plugin)

Two places in OpenSearch assume its own translog:

- The `LocalCheckpointTracker`: `getLocalCheckpointTracker()` and the constructor taking a tracker supplier are
  package-private, and the tracker is created after `createTranslogManager`. The manager reaches it lazily by
  reflection (on first need, after the constructor finished) to mark sequence numbers persisted. A test in the
  plugin fails if an OpenSearch upgrade breaks that access.
- `Store.trimUnsafeCommits(translogPath)`, run by the engine constructor before any hook, reads the last synced global
  checkpoint from a local translog checkpoint file; `StoreRecovery` and `IndexShard` also create empty local
  translogs to start a new history. The engine factory writes a scratch local translog
  (`Translog.createEmptyTranslog`) holding the commit's translog UUID and the Aspen log's last global checkpoint,
  before each engine starts. It is regenerated every time, never read by the manager and never a source of truth, so
  a shard still needs no local file to recover. Empty translogs OpenSearch's recovery code writes are ignored; their
  new UUID reaches the manager through the commit and starts a new log history.

The plugin builds against stock OpenSearch 3.10.1. Changing OpenSearch upstream (a protected tracker accessor or a
persisted-sequence-number consumer for `createTranslogManager`, and a translog-manager hook for the global
checkpoint) is the right long-term solution, recorded in Todo item 4 together with the replica mode that route also
needs from OpenSearch.

## Left to the builder

Names; `LogOptions` defaults; the in-memory read window's size; the index setting that enables `AspenEngine`; plugin packaging details.
