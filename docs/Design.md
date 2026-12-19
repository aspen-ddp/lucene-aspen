# lucene-aspen Design

This document describes lucene-aspen as it is implemented: how it stores Lucene indexes in Aspen, how commits and
deletions work, the trade-offs behind those choices, the workloads it suits, and the ones it does not. It is kept up to
date with the code (see `CLAUDE.md`). The dated specs in `docs/superpowers/specs/` record how each part was decided;
where they and this document differ, this document and the code are current.

**Status:** implemented, both reader modes (remote and local mirror), remote mode's off-heap block cache and its
optional on-disk tier, near-real-time visibility in both modes, serve-first mirrors (`waitOnOpen`, `showBeforeLocal`,
the free-space floor, `localBytes`, `waitUntilLocal`), and a durable operation log (`AspenLog`).
`AspenDirectory` passes Lucene's `BaseDirectoryTestCase` in both modes and with the disk tier (Operational
requirements).

## What it is

A Lucene `Directory` implementation backed by Aspen, a distributed transactional object store, used as a Scala 3
library with Lucene 10.x. Lucene files are immutable once written, so the library needs only appends, byte-range reads
and atomic metadata changes, all of which Aspen provides. One writer per index, on any host; any number of readers on
any hosts, seeing changes at each commit, or at each refresh of the writer through near-real-time visibility.

Beside the directory, `AspenLog` is a durable operation log per index, appended only under `write.lock`'s fence: an
application that logs each operation and acknowledges it once the append is durable keeps every acknowledged operation
through a writer crash, and the next writer replays them (Writing and committing). Lucene's own uncommitted documents
still do not survive a writer crash: only commits, and what an `AspenLog` holds, do.

Not included: sharding (one index per `Directory`; the application shards), a zero-code drop-in (Lucene has no
`Directory` SPI), multiple writers per index, durability of uncommitted documents that the application did not log.

## Storage model

### Indexes

Each index is named, registered in Aspen's registry (namespace `lucene-aspen`), and has a root KeyValue object on the
index's metadata allocator. `AspenIndex.create` makes the name, the root and its registration in one transaction, so a
taken name fails `IndexNameInUse` and no name resolves to nothing; `AspenIndex.open` fails `NoSuchIndex` for an unknown
name and for an index whose state is `Deleting` (or whose root a delete has freed). Both take `DirectoryOptions`: each
Aspen step is bounded by its `ioTimeout`, a create that collides is retried with the client's backoff until `ioTimeout`
has passed, and a create of unknown outcome is not repeated but recognised by the registry holding its own id. Every
other failure is an `IOException`.

The root holds `config` (the configuration below), `state` (an `IndexStateRecord`, versioned like every stored record:
`Active`, or `Deleting` while the index is being deleted) and one empty tiered key-value list (ordered by unsigned
bytes, nodes on the metadata allocator) under each of the keys `files`, `chunks`, `pending`, `leases` and `locks`. The
first bind of an `AspenLog` on the index adds a sixth, `logs` (below); an index whose logs were never used lacks it, so
older indexes need no migration. An empty tree has no node: the first insert creates it, and of racing first inserts
(concurrent `createOutput`s on a fresh index, say) a loser whose fresh read of the root finds the winner's node fails
`InitialNodeAlreadyExists`, staging nothing, while one whose read also found the tree empty aborts at commit on the
root's key revision (`TransactionAborted`). Every retried step treats both as collisions and retries, inserting into
the winner's node.

The configuration, fixed at creation, names a metadata allocator and a content allocator and a chunk size. The default
chunk size is 8 MiB; the stored chunk size is the requested one capped at the content allocator's `maxObjectSize` (Aspen's
8 MiB object cap, less when the pool's slice size is limited). The content allocator must be able to append
and read byte ranges: its IDA must be Replication or RandomAccessReedSolomon, else creation fails
`UnsupportedContentIda` (as it does when no positive chunk size fits). For a pool, or an allocation group with an
exact-match IDA, this is checked at creation; for a group without a fixed IDA it is only discovered by the first append.
Separate allocators let file metadata and file content live on different hosts or media.

### Files and chunks

A file's content is a sequence of chunk DataObjects on the content allocator. Metadata, on the metadata allocator:

| Structure | Key | Value |
|---|---|---|
| root `config`, `state` | | allocators, chunk size; `Active`/`Deleting` |
| root `nrt` (once published) | | pointer to the NRT checkpoint DataObject (below) |
| locks | lock name | pointer to the lock's fence DataObject (epoch, owner instance, released, token) |
| file table | file name | file id, state (`Writing`/`Complete`), length, chunk size, chunk count, readers object |
| chunk map | file id + chunk index | chunk pointer |
| pending deletions | deletion HLC + file id | the deleted file entry, reclaim phase (`Pending`/`Freeing`) |
| leases | instance id | holder, last-renewed HLC, open floor, the holder's `leaseExpiry` |
| logs (once a log is used) | log name + `0x00` | the log's state: `LogStateRecord` (history id, start position) |
| logs | log name + `0x01` + segment number (big-endian) | segment pointer |

Each file has a readers object, a small KeyValue object listing the directory instances that have it open. Every
chunk except a file's last is full, so the chunk for an offset is a division.

**NRT checkpoint** (`impl.Checkpoints`). Once a writer has published (see "Near-real-time visibility" under Reading),
the root also holds `nrt`, the pointer of one DataObject on the metadata allocator holding the latest `NrtCheckpoint`
record (`format_version`, like every stored record): the publishing writer's fence epoch; the `SegmentInfos` version;
the base generation, `getLastGeneration()`, the newest commit the point builds on (0 for a writer that never
committed); the `SegmentInfos` bytes as `SegmentInfos.write` produces them; the generation in those bytes' header
(`getGeneration()` at the write, which readers pass to `SegmentInfos.readCommit` to parse them; it runs ahead of the
base generation while a commit is pending or after a failed one); and the name and full file entry (file id, state,
length, chunk size, chunk count, readers object) of every file the point uses except the segments file, so readers
open those files by id, never by name. The first publish allocates the object and inserts the key (`DoesNotExist`,
replay-safe like a lock's first use; a racing first publish aborts, re-reads and overwrites the winner's object); later
publishes overwrite the object at the revision read, which is the transaction's pin. Every publish shares the lock on
the writer's fence, so a taken-over writer fails `WriterFenced`. The root key is written once, so publishes do not
collide with lease inserts; after an attempt of unknown outcome, the object holding exactly the bytes sent shows that
it committed. A record larger than the metadata allocator's `maxObjectSize` (roughly 100 bytes per file, so tens of
thousands of files fit) fails the publish with an `IOException` before any transaction, leaving the previous record. A
record that does not parse, of a format version this build does not know or with corrupt bytes, reads as no checkpoint,
with a warning logged: readers then show the newest commit.

### Logs

Each `AspenLog` (Writing and committing) has, in the `logs` tree, a *state key* and one *segment key* per segment. A log
name is a key prefix, so it must be non-empty and hold no control character; the state key sorts before the log's
segment keys, and those sort by segment number. The state is a `LogStateRecord` (`format_version`, history id, `start`,
the first live position). A *segment* is a DataObject on the content allocator, grown by appends as a chunk is, up to
the index's chunk size. Its first bytes, written in the transaction that allocates it, are a header: a `u32` length,
then a `LogSegmentHeaderRecord` (`format_version` 2, history id, the segment's own number, and `first_frame`, the
offset of the first frame that starts in the segment). `first_frame` is 0 when no frame starts there: a record
continues to the segment's end, or leaves fewer than 8 bytes after it. A segment begun for a frame records the offset
just after its header; one begun mid-record, that offset plus the bytes of the record continuing into it, which is
where the next frame starts even when it comes in a later batch. The batch that creates a segment knows this, so the
header is written once, with the segment. It is a `fixed32`, always present, so the header's length does not depend
on its value (which depends on that length). A version-1 header, without it, still decodes; nothing records its first
frame. Records follow as frames, `length (u32) | CRC32 of the payload (u32) | payload`, big-endian, so a cursor walks a
segment without an index. A record may span segments: a payload that does not fit continues right after the next
segment's header, up to `LogOptions.maxRecordBytes` (Writing and committing). A frame's 8-byte header is never split: a
segment with less room than that is left short and the frame starts in the next one. A position, `LogPosition(segment,
offset)`, ordered, is that of a frame's start, its offset counted from the segment object's first byte, header included.
The next segment number is the last segment key's plus one; segment numbers, and the positions of durable records, are
never reused, even across histories. Positions handed out for a batch that failed were never durable, and a log opened
anew may give them again.

## Writing and committing

- `createOutput` inserts a `Writing` entry (must not exist). Writes are buffered (1 MiB) and appended to the current
  chunk; a new chunk is allocated in the transaction that adds it to the chunk map. `close` marks the entry `Complete`,
  after which the file is durable and readable everywhere, so `sync` and `syncMetaData` are no-ops (an output's
  writes are durable once it closes). `close` completes only the file the output created: an entry of the name with
  another file id (deleted and created again) is `NoSuchFileException`. An output created while `write.lock` is held
  keeps that lock's fence to the end, so after the lock is released or taken over its flushes and `close` fail
  `WriterFenced` and its file stays `Writing`; it never completes unfenced. Conversely an output created before this
  directory obtained `write.lock` holds no fence and stays unfenced for its whole life, even once the lock is held.
  Lucene's `IndexWriter` always obtains the lock before it creates any output, so this does not arise with it.
- Each lock is a fence object, as in amoebadisk (`Fence.obtain`, `AspenLock`). Its first use allocates the fence
  DataObject (epoch 0, released) and inserts its pointer under the lock's name in the `locks` tree in one transaction
  (`requireDoesNotExist`); a racing first use re-reads and uses the winner's. Taking the lock overwrites the fence with
  `epoch + 1`, the instance id and `released = false`, requiring the revision read, so two racing takeovers cannot both
  win. A takeover at the fence's own token is allowed when the fence is released or the owner's instance lease is
  absent or expired (`LeaseManager.isExpired`, by the expiry stored in that lease; the lease is the heartbeat), judged
  from settled reads; otherwise it fails `LockObtainFailedException`, as it does at once for an instance whose own
  lease is lost (a fence it owned would be free for anyone to take). The holder keeps the revision its takeover
  committed at. An unknown outcome is recognised by the fence being owned by this instance at the epoch written.
- **Lock tokens.** A fence also stores a `token` (0 when never set), and a caller takes it with one:
  `AspenDirectory.setLockToken(token)` sets the token the directory's next `obtainLock` uses (`lockToken` reads it; it
  starts at 0, a lock already held keeps the one it was taken with, and `obtainLock` reads it once per call, so a
  `lockWait` retry loop uses one). Tokens are non-negative and only rise: `IllegalArgumentException` for a negative
  one or one below the current. The caller picks values that order its writers, higher for the one that must win.
  `Fence.obtain` orders a takeover three ways by comparing the fence's stored token with the caller's. A stored token
  above the caller's is never taken: `LockSuperseded` (a `LockObtainFailedException`) at once, whether the fence is
  released or not, whatever its owner's lease, and with `reclaimOwn`; `obtainLock` does not retry it, so it never
  waits `lockWait`. A stored token below the caller's is taken at once with no lease read, even from a live holder,
  which is fenced like any taken-over writer (its next fenced transaction aborts, `ensureValid` throws `WriterFenced`).
  An equal token follows the lease rules above. A takeover stores the caller's token, and a release keeps the stored
  one, so a released lock still refuses a lower token. Racing takeovers at different tokens leave the highest holding.
  Token 0 everywhere, the default, makes every takeover an equal-token one: exactly the behaviour without tokens. A
  fence written before tokens existed reads as token 0. Instances running a version without tokens rewrite a fence's
  token to 0 when they take or release it, so the ordering holds only once every instance that takes the lock runs a
  version that knows tokens.
- `DirectoryOptions.lockWait` (default zero: fail at once) makes `obtainLock` wait for a lock another instance holds
  at the same token under a live lease, which a crashed holder's lease releases on expiring. `Fence.obtain` fails such
  a lock with `LockHeldElsewhere`, a `LockObtainFailedException`; `obtainLock` retries only that, sleeping on the
  calling thread (100 ms, doubling, up to 1 s) until `lockWait` has passed since the call began, then throws the last
  failure. Not retried: a lock this directory holds, `LockSuperseded`, an instance whose own lease is lost,
  `AlreadyClosedException` and other `IOException`s. The lock name stays reserved in the directory across retries.
- `AspenDirectory` tracks the lock names it holds. Obtaining one it holds fails `LockObtainFailedException` at once.
  For a name it does not hold, a fence still owned by this instance (a release that failed, or a failed takeover whose
  release failed) may be taken over too: no live lock of the directory holds it, and the takeover bumps the epoch, so
  a stale holder of the old revision is fenced. Without this a failed release would wedge the lock while the
  directory stayed open, since its renewing lease keeps others out.
- `ensureValid` settled-reads the fence: a revision other than the holder's, or a lost lease, is `WriterFenced`; a read
  that fails or times out is an `IOException`. `close` overwrites the fence with `released = true` at the holder's
  revision, so the next writer need not wait out the lease; if the fence has moved (taken over) it does nothing, and a
  second `close` does nothing. Only `write.lock` fences transactions. Every metadata-changing writer
  transaction takes a shared revision lock on the fence (`FenceHolder.guard`), so a writer that lost the lock can change
  nothing. File data appends are not fenced; they are harmless since only a fenced `close` makes a file visible. An
  `AspenLog` append is an acknowledgement, so log appends are fenced (below).
- `AspenIndexOutput` buffers `writeBufferSize` bytes. A flush appends to the current chunk (`tx.append` at the
  `AppendPosition` held, re-read after the first chunk's allocation) and splits at buffer and chunk boundaries, so no
  append exceeds the chunk size and none is empty. The first bytes of each new chunk are the allocation's initial
  content, in one fenced transaction that also calls `FileTable.prepareAddChunk` (chunk key, `chunkCount + 1`, length
  so far). Both are retried by `LeaseManager.retrying`. After an unknown outcome a new chunk is recognised by its chunk
  key existing, an append by `readAppendPosition` showing the revision of an attempted transaction. Appends are not
  fenced; a fenced writer fails `WriterFenced` fast on the next chunk or `close`. A content IDA that cannot append is
  `UnsupportedContentIda`. Flush and `close` block (each Aspen step bounded by `ioTimeout`, the call by a small
  multiple); a failed flush breaks the output, so later writes and `close` throw `IOException` and the entry stays
  `Writing`. `close` flushes and completes the entry. A fence that was freed (a forced `AspenIndex.delete`) is
  `WriterFenced` at once, as a moved one is.
- `rename` is one transaction, so a Lucene commit (`pending_segments_N` to `segments_N`) is one atomic Aspen
  transaction.

**Durable operation log (implemented: `AspenLog`, `AspenLogReader`, `impl.LogStore`, `impl.LogFrames`,
`impl.LogStream`).** Lucene has no translog: the
documents a writer added since its last commit live in its memory and die with it. `AspenLog(directory, name, historyId,
options)` is an append-only log of opaque byte records (stored as in Storage model, Logs) that an application, or an
adapter mapping its own translog onto it, uses as one: it appends each operation and acknowledges it once the append is
durable, records in each commit the log position the commit covers, and after a crash the next writer replays the
records after that position. `append(record)` and `append(records)` complete with positions once durable;
`enqueue(records)` returns the positions at once with a future for durability. Durability modes are the caller's:
awaiting the future is per request, not awaiting it is asynchronous. `read(from)` returns a cursor over the records at
or after `from` up to the end as of the call, `readAt(position)` one record, `start` and `end` the first live position
and the position after the last durable record, and `trimBefore(position)` frees what is before it. Failures are
`IOException`s (`WriterFenced` is one), except `IllegalStateException` and `IllegalArgumentException` for misuse.

- **Binding.** Construction touches nothing in Aspen. The first operation binds the log: the directory must hold
  `write.lock` then (else `IllegalStateException`), and the log keeps that lock's `FenceHolder` for its life. The bind
  inserts the root key `logs` if absent (`DoesNotExist`, replay-safe; a racing first insert makes the other abort and
  re-read), inserts the state `LogState(historyId, Zero)` if absent (`requireDoesNotExist`), starts a new history if the
  stored one differs (below), frees the segments numbered below `start` (left by a crash between a trim's two steps, or
  the old history's), and only then reads the last segment from `start` on and its append position, which give `end`.
  Every write is guarded by the fence; each step is one transaction, except the freeing, which takes one per
  `reclaimBatch` segments (as a trim). Appends made before the bind completes join batches in call order once it has.
  A failed bind appended nothing and is started again by the next call; blocking calls wait for the bind up to
  `ioTimeout` × 4.
- **One instance per name.** A writer opens one `AspenLog` per name: a second instance of the name under the same
  fence lays its batches out over the first's. It opens the name again only once the old instance is broken (below)
  or dropped.
- **Batches.** One batch is in flight per log; appends arriving meanwhile join the open batch in call order, and one
  call's records always go into one batch. A batch closes once its frames reach `LogOptions.maxBatchBytes` (4 MiB); a
  call larger than that is a batch of its own. A record, and the records of one call together, are at most
  `LogOptions.maxRecordBytes` (16 MiB by default, at most 24 MiB); a call above it fails `IllegalArgumentException`
  before joining a batch, and the log stays usable. A batch is one Aspen transaction, and Aspen rejects at build time
  (`TransactionSizeLimitExceeded`) one that would send a store more than `SizeLimits.MaxStoreTransactionBytes` (32 MiB);
  the 24 MiB limit leaves room under that for segment headers and the transaction's overhead, so a valid batch never
  fails that way (`maxBatchBytes` has the same 24 MiB bound). With `linger` 0 (the default) the open batch is sent as soon
  as the one before it is done; with a positive `linger` it stays open that long for more appends. Positions are given
  when an append joins and increase in the order batches commit. A batch is exactly one Aspen transaction guarded by the
  fence (`FenceHolder.guard`): a `tx.append` of what fits to the last segment at the `AppendPosition` held (its pin),
  plus, for the rest, the allocation of each new segment with its bytes and the insert of its segment key
  (`requireDoesNotExist`). So a log never holds part of a batch, and an append by a writer that was taken over fails
  `WriterFenced` and is never seen by its successor. A batch that only starts new segments (the last segment is full, or
  the log has none) has no append to pin on, so it rewrites the log's state key, unchanged, at the revision held; other
  batches do not write the state, and adding a segment needs no state change, since the next number follows the last
  segment key.
- **Unknown outcomes and failures.** Aborted attempts are retried within `ioTimeout`. Before each retry an earlier
  attempt that committed is recognised by the revision its transaction left: the tail segment's (`readAppendPosition`)
  for a batch with an append, the first new segment key's for one without; the batch is one transaction, so either
  proves all of it, and a batch is never written twice. A tail segment or segment key that no attempt changed was
  changed by another writer: `WriterFenced` if the fence moved, else an `IOException`. A state pin found at another
  revision with the fence unmoved means a trim or history reset of the same writer rewrote the state: the batch reads it
  again and retries, so a damaged state key surfaces as a timeout after `ioTimeout` rather than at once. A batch that
  fails, is fenced, or whose outcome stays unknown past `ioTimeout` fails every append in it and every queued one, and
  breaks the log: every later call fails with the same cause. A broken log is not repaired in place; the owner opens a
  new `AspenLog`, whose bind reads the true end. A batch that did commit is then in the log and will be replayed, which
  is allowed: its appends were never acknowledged.
- **Reading.** Reads are settled, so a successor writer sees every batch an earlier writer committed, and its bind,
  which follows its takeover of the fence, excludes any later append by the old writer. A cursor lists the segment keys
  from its start on, then reads each segment whole with `readRange`, not through the block cache, only when decoding
  reaches it, so at most the segments one record spans are in memory. Decoding checks each segment's header (its own
  number, and the log's own history id) and each frame's CRC; a gap, a frame running past the last segment or a
  mismatch is an `IOException`, never skipped. There are no reader registrations: a cursor that reaches a segment
  trimmed meanwhile fails `IOException`, and the owner does not trim what it is still reading. `AspenLog` and
  `AspenLogReader` share this code (`impl.LogStream`).
- **Read-only view.** `AspenLogReader.open(directory, name)` reads a log without binding it, for a process that must
  see a log before, or without, writing it (finding where replay starts before a writer opens, say). It needs no
  `write.lock`, takes no fence and never writes, so it works on any directory, a writer's or a reader's (remote or
  mirror mode). It is `None` if the index has no `logs` tree or the log no state key. Otherwise it is a snapshot as of
  `open`: a settled read of the state key, then of the last segment from `start` on and its append position (as the
  bind reads them, giving `end`), then of the state key again, starting over (within `ioTimeout`) if the state changed
  meanwhile, so `historyId`, `start` and `end` are of one moment. It gives those three, `read(from)` and
  `readAt(position)` up to that `end`, settled as `AspenLog`'s, so batches committed after `open` are not seen; and
  `firstRecordIn(segment)`, the first record starting in a segment within [`start`, `end`), from the segment's header
  alone (`first_frame`), so a log's tail is found by reading back from the last segment one header at a time rather
  than decoding the log from `start`. `firstRecordIn` fails `IOException` on a version-1 header. Records are read only
  when asked for, so a writer that trims or starts a new history after `open` may free segments the view covers: a
  read reaching one fails `IOException` (one whose whole range was freed too: a non-empty range always holds its
  end's segment, so a listing without it is not read as empty), and the history check of each segment header means it
  never returns another history's records.
- **Trimming.** `trimBefore(p)` fails `IllegalArgumentException` if `p` is after `end`. One fenced transaction moves
  `start` to `p`, never backwards (a `p` not after `start` writes nothing); then the segments wholly before `start` are
  freed, `reclaimBatch` per fenced transaction, each setting their refcounts to 0 (`deferAllocationRelease`) and
  deleting their segment keys at the revisions read. Each attempt reads the state, or lists the segments, again, so an
  attempt of unknown outcome is recognised and nothing is freed twice. A partly trimmed segment stays until it is wholly
  behind `start`. A crash between the two steps leaves segments below `start`, which the next bind or `trimBefore`
  frees (even one that moves nothing). A failed trim does not break the log.
- **History.** A log carries a history id (opaque: an adapter passes the id of its translog's history, an application
  any id it keeps in its commits). Every segment header holds it, so an id too long to leave room for a frame in a
  segment of the index's chunk size fails `IllegalArgumentException` at construction. A bind with another id than stored
  starts a new, empty history in one fenced transaction: the state becomes `LogState(historyId, LogPosition(n, 0))` with
  `n = max(last segment + 1, start.segment)` (`Zero` if the log never had a segment), so segment numbers are never
  reused, even across histories, and a log trimmed to its end with every segment freed still moves forward. The old
  history's segments, now below `start`, are freed as a trim frees.
- **Commit points.** For an application that commits with Lucene directly, `AspenLog.commitData(name, position)` gives
  the commit user-data entry `aspen.log.<name>` = `<segment>:<offset>`, to pass to `setLiveCommitData` before a
  commit, and `AspenLog.committedPosition(userData, name)` reads it back (`None` if absent, `IOException` if
  malformed). The next writer replays `read(committedPosition)`, so the recorded position must be one before which
  every operation the log holds has been applied to the `IndexWriter`. `log.end` read at any moment is not, once
  several threads index: an append can complete before its operation is applied, and a commit recording `end` then
  makes replay skip that acknowledged operation. Safe positions are `end` read while holding a lock that each indexing
  thread holds across its append and its apply (a `ReentrantReadWriteLock`: indexers take the read side, the
  committer takes the write side only to read `end`, then releases it and commits), or the lowest position whose
  operation is not yet applied, which the application tracks. A single-threaded writer that applies each operation
  once acknowledged may record `end` directly. Operations applied after the position was read may still reach that
  commit, so replay must tolerate operations already in the index (`updateDocument` by id, or skipping ids present).
  The log's trim is a separate transaction from the commit.

## Reading

**Remote mode (implemented: `AspenIndexInput`, `ChunkReader`, `BlockCache`, and its optional disk tier).**

- `AspenIndexInput.open` looks up the entry (reads bounded by `ioTimeout`), registers in the file's readers object
  (`LeaseManager.register`), then reads the chunk pointers of chunks `0 until chunkCount` of the entry it looked up.
  From then on the input reads only those chunks, so a later delete or rename does not affect it. A missing entry, or a
  readers object already freed (the file was deleted and reclaimed), is `NoSuchFileException`; any other failure, a
  timeout or an unavailable cluster included, is an `IOException`, so an outage never looks like a missing file. If
  anything fails after the registration, it is released before the failure is thrown. The input's length is the entry's
  length as looked up, so a file still `Writing` is readable up to the length its entry had committed then (appends to
  the current chunk do not update the entry, so that may be less than the bytes appended).
- Files are read in blocks of `blockSize` (default 64 KiB) of one chunk: block `b` of chunk `c` is the chunk's bytes
  `[b * blockSize, (b + 1) * blockSize)`, the last block of a chunk short where it ends; no block spans chunks. A block
  is read with `readRange`; when one read needs several blocks of a chunk, those not cached are read with one
  `readRanges`. A block shorter than the entry says is an `IOException`.
- **Block cache:** `BlockCache.shared`, one per JVM (256 MiB, `BlockCache.DefaultMaxBytes`), unless
  `DirectoryOptions.blockCache` names another. A Caffeine async cache keyed by (file id, chunk, offset in the chunk,
  length), weighted by the bytes of the slots a block takes (below); the cached bytes are off-heap. A key names exact
  bytes, so directories with different block sizes can share the cache, and the short last block an input of a
  `Writing` file read is never given to an input opened after the file grew. Concurrent misses of a block share one
  Aspen read; a failed load is removed before any caller sees the failure, so the next read retries. Written bytes
  never change and file ids are never reused, so blocks are never invalidated, only evicted.
- **Off-heap memory (implemented: `SlotMemory`, `CachedBlock`).** The cached bytes live outside the heap, in
  `java.lang.foreign` memory, so a large cache adds nothing for the GC to scan or copy.
  - *Slots and slabs.* The memory is a pool of slots of `slotSize` bytes (`BlockCache`'s third constructor parameter,
    a power of two, default `BlockCache.DefaultSlotSize` 16 KiB). The capacity is `maxBytes` rounded down to whole
    slots; the off-heap bytes allocated never exceed it, at any moment, regardless of GC timing. Memory is allocated
    on demand in slabs of 4 MiB (fewer when the capacity is smaller), only when fewer slots are free than the block
    being filled needs, and never released
    while the cache lives, so a large cache that is barely used holds little, and slots are reused rather than
    unmapped. A block of `n` bytes takes `ceil(n / slotSize)` slots, not necessarily contiguous, so a 64 KiB block
    takes four 16 KiB slots and a short last block wastes the rest of its last slot. A capacity of zero caches
    nothing: blocks are served as they are loaded. `maxBytes` of more than `Int.MaxValue` slots is refused at
    construction: use a larger `slotSize`.
  - *Generations.* Every slot has a generation, advanced when its block is freed. A block read from the cache is a
    `CachedBlock` that is read without a lock, so its slots may be freed and refilled meanwhile; every read from one is
    followed by a `valid` check of the slots covering the bytes read (generations unchanged since the fill), and
    what was read is discarded when it fails. Eviction is therefore never blocked by readers.
  - *Stale reads.* An input that finds its block stale loads it again through the cache, and repeats the read. A
    block found stale 3 times within one read is loaded uncached for that read (a `HeapBlock`, which is never
    stale), so a read completes however busy the cache. This is counted per block, so a read of several blocks
    reloads only those that went stale. Read-ahead starts only on a read's first attempt.
  - *Eviction and free slots.* Caffeine's maximum weight is `(totalSlots - totalSlots / 32) * slotSize`: a reserve of
    1/32 of the slots (none in a cache of under 32 slots), because Caffeine evicts only when its weight is strictly
    above the maximum, and weighs a block only once its load has completed, so without a reserve a full cache would
    never free a slot. An eviction listener frees the slots of an evicted block, and Caffeine's maintenance runs on
    the thread that writes (no background thread), so freed slots follow the writes that cause them.
  - *Full cache.* A fill takes free slots, growing by a slab when there are none and the capacity allows. When it
    still finds none and it is outside `get`'s mapping function (where Caffeine is mid-`compute` and nothing may be
    removed), it removes the coldest entries (`policy().eviction().coldest`) and frees their slots itself, one at a
    time, until the block fits or none is left. Otherwise, and for a block larger than the capacity, the block is
    served as a `HeapBlock` to the callers waiting on it and not kept (removed before any caller sees it, so the next
    read loads it again). The coldest-entry fallback takes Caffeine's eviction lock; in a cache of under 32 slots,
    which has no reserve, it runs on every miss. Fills, and so this fallback and slab growth, run on the thread that
    completes the load: a thread of the directory's `ExecutionContext` for an Aspen load (the load is
    `readRange(...).map(checked)` there), a disk tier io thread for a disk hit, or the reader's own thread when the
    load had already completed when it was looked up. Caffeine's maintenance (eviction, and so the listener freeing
    slots) runs on whichever reader or writer thread drains its buffers (a same-thread executor).
  - *Allocation failure.* A slab that cannot be allocated (`OutOfMemoryError`, normally the direct-memory limit,
    Operational requirements) counts as no room: fills use the slots there are or fall back to `HeapBlock`, and
    growth is not tried again for 60 seconds. A warning is logged, at most once per 60 seconds.
  - *Statistics.* `BlockCache.memoryStats` is `(capacity, allocated, used)`: the capacity, the bytes of slabs
    allocated, and the bytes of slots holding blocks. `stats` and `diskStats` are unchanged.
  - *On the heap.* Caffeine's entries and the handles of cached blocks (small, per block), the disk tier's write queue
    (as before), and the transient arrays Aspen returns for a load, which are copied into slots and dropped.
    `SlotMemory`'s per-slot tables (generations, the slab and offset of each slot, the free stack: about 24 bytes per
    slot) are sized to the capacity at construction, about 400 KB for the 256 MiB shared cache at 16 KiB slots.
    `HeapBlock`s served when the cache is full, for a block larger than it, or by an uncached load stay on the heap
    for as long as an input holds one as its current block.
- An input holds the bytes of its current block, so `readByte` and short reads copy from it without a cache lookup.
  Decoding reads check the held block once per value rather than per byte: `readShort`, `readInt` and `readLong` (and
  their `RandomAccessInput` forms) read the value in one access when the block holds all its bytes, `readVInt` and
  `readVLong` decode from 8 bytes read at once when the block and the input hold them, and `readLongs`, `readInts`
  and `readFloats` copy up to 4 KiB at a time into a per-input buffer (one check per block) and decode it. Values
  across a block boundary, near the end of the input, malformed variable-length ints, and stale reads take the
  byte-at-a-time or copying path. A read of more than a block reads all its blocks at once through the cache, and
  copies them into the caller's buffer only once all have loaded, on the caller's thread, so a read that failed or
  timed out never writes into it later; a block found stale is copied again from a fresh one, and should that redo
  fail, the stale bytes already copied are left in the buffer. Reads block the caller, bounded by `ioTimeout`; every
  failure is an `IOException`.
- **Read-ahead:** an input opened with `DataAccessHint.SEQUENTIAL` or a merge context (`updateIOContext` changes it)
  starts loading the `readAheadBlocks` (default 8) blocks after each block it loads, without waiting.
  `prefetch(offset, length)` starts loading the blocks covering the range that are not cached. `isLoaded` is unknown.
- `clone()` and `slice()` share the master's file state and registration. Only the master's `close` unregisters (best
  effort: a failure is logged, never thrown; a registration whose removal failed stays held, keeping the file, until the
  instance's lease ends). A clone or slice that needs a block after the master closed throws `AlreadyClosedException`.
  The input implements `RandomAccessInput` (little-endian, positions relative to the input).
- A read of a chunk that Aspen proves deleted (`InvalidObject`) is `LeaseLost` when the instance's lease may have
  been reclaimed (`LeaseManager.isLost`, or the registration was made under an earlier lease generation), otherwise an
  `IOException` naming the file and chunk. It is never other data.
- **Disk tier (implemented: `DiskTier`, `DiskBlockFiles`).** A `BlockCache` may have an on-disk tier below its memory
  tier, so a working set larger than memory but smaller than local disk stays local, and survives restarts. It sits
  between plain remote mode (nothing on disk) and mirror mode (the whole index on disk).
  - *Configuration.* Opt-in, and a property of the cache, not of a directory:
    `BlockCache(maxBytes, Some(DiskCacheOptions(path, maxBytes)))`, the second `maxBytes` bounding the bytes of block
    files under `path`. The application builds one such cache (normally one per JVM) and passes it in
    `DirectoryOptions.blockCache` to every directory; `BlockCache.shared` is memory-only. Mirror mode's remote fallback
    inputs read through `blockCache` too, so the tier serves them as well. Constructing the cache opens the tier, and
    fails with `DiskCacheInUse` when another cache holds the directory, or with an `IOException`.
  - *Lookup and fill.* A memory hit is served from memory, and marks the block used on disk (an in-memory index
    lookup, no disk access), so a block kept hot in memory is not evicted from disk and is there after a restart. A
    memory miss asks the disk tier; a valid block found there is the block (now in memory too). On a disk miss, or a
    disk read that fails or fails verification, the block is loaded from Aspen, and once loaded is offered to the disk
    tier to write in the background; the caller never waits for a disk write. Concurrent misses of a block still share
    one load, so they share one disk read or one Aspen read. `ChunkReader` batches into one `readRanges` only the blocks
    of a chunk in neither tier: a block on disk is read from disk, never fetched from Aspen in a batch, and `prefetch`
    (so read-ahead and warming) of a block on disk but not in memory reads it from disk into memory. (While the restart
    scan runs, a block not yet indexed may be included in a batch, and is still served from disk.)
  - *Layout.* Under `path`: `cache.lock`, held with `FileChannel.tryLock` while the tier is open and dropped by the OS
    when the process dies, behind a JVM-wide registry keyed on the real path that rejects a second tier before it opens
    the lock file (closing any channel on it would drop the holder's lock), so a second tier on the same path, in this
    JVM (even through a symlink) or another process, fails `DiskCacheInUse`; `manifest`, a `DiskCacheManifest`
    (`format_version`) written at first open (temp, fsync, rename, fsync of the directory), whose unknown version fails
    the open with an `IOException` (the library never deletes a directory it does not recognise); and `blocks/`, created
    at open, holding `blocks/<xx>/<fileId>.<chunk>.<offset>.<length>`, one file per block, `<xx>` the file id's first
    two hex digits, with temporary files `<block file>.<random>.tmp` beside them. A directory with no manifest may hold
    only `cache.lock` and leftover `manifest.*.tmp` files (a crash during a first open; deleted); anything else is
    refused with an `IOException`, so a mistyped path holding other files is never adopted.
  - *Block files.* A 4-byte big-endian header length, a `DiskBlockHeader` (`format_version`, the key: file id as 16
    bytes, chunk, offset, length; and the CRC32C of the data), then the block's bytes. A read is valid only if the
    header parses, its version is known, its key is the key asked for, the data is exactly the key's length with nothing
    after it, and the CRC32C matches; anything else deletes the file and unindexes it, and the block is loaded from
    Aspen. So a block read from disk is never wrong bytes, whatever crash or power loss preceded it. A file larger
    than any valid one for its key (4 bytes, the 1024-byte header-length cap, and the key's length) is invalid
    without being read, so a stray large file never costs a large allocation.
  - *Writing.* On the write pool, if the key is not indexed: header and data to a fresh temp file, an atomic rename to
    the block's name, then the key is indexed. No fsync: a cache needs a block never to be wrong, not to survive, and
    an fsync per block would put disk-flush latency on every fill; a rename that a power loss left as a zero-length or
    garbage file is caught by verification. A failed write (disk full, I/O error) deletes its temp, caches nothing, and
    is logged at warn at most once per 60 s, with a count of the failures since the last warning.
  - *Index and eviction.* An in-memory Scaffeine index maps each block on disk to its file's size (header plus data),
    bounded by `maxBytes`; filesystem allocation (block rounding, directories) is not counted, so the tier's real use
    of disk is somewhat larger. A key is indexed only once its file is in place. Eviction by size deletes the file. A
    valid disk hit and a memory hit both count as uses for eviction. A key's write, eviction delete and discard of a bad
    file are serialised by a striped lock, and an eviction deletes the file only if the key was not indexed again
    meanwhile, so it never deletes a newer file; a read that finds the file gone (evicted meanwhile) is a miss. An
    eviction whose delete fails is logged and leaves the file unindexed (and uncounted) until the next open's scan
    indexes it again. Blocks of deleted index files are not removed eagerly: they are never asked for again and age
    out.
  - *Restart.* Open does not wait: it starts a background scan of `blocks/*/` that indexes every block file with its
    size (beyond `maxBytes` evicting, as usual) without reading it (verification happens on read). It deletes leftover
    temps, under their key's stripe lock so never an in-flight write's, and deletes entries not named as block files,
    block-named entries that are not regular files, block files larger than any valid one for their key, and block files
    in the wrong subdirectory. A file is indexed under its key's stripe and only while it exists. A subdirectory of
    `blocks/` that fails to scan is logged and skipped; the scan goes on with the next. While the scan runs, a lookup of
    a key not yet indexed checks for its file on the io pool and, if it is valid, serves and indexes it; once the scan
    is done the index alone decides.
  - *Threads.* Daemon threads named `lucene-aspen-disk-cache-N`: an io pool of 4 (disk reads, the scan, deletes and the
    index's maintenance) and a write pool of 2 whose queue holds 1024 writes and drops new ones when full (the tier is
    best effort). Each queued write holds its block's array, so the queue may keep up to 1024 blocks on the heap,
    which the memory tier's off-heap bound does not cover (64 MiB at 64 KiB blocks). After open, disk work never runs
    on the caller's thread or on Aspen's callback threads; open itself (creating the directory, taking the lock, the
    manifest, creating `blocks/`) runs on the thread constructing the `BlockCache`. A disk read always completes: one
    that throws, even fatally, is a disk miss (a fatal error is rethrown on the io thread afterwards), so a lookup
    never hangs on it.
  - *Close.* `BlockCache.close()` stops the tier's work (pools shut down without waiting) and releases the lock and the
    registry entry. The cache keeps working memory-only: lookups skip the disk, writes offered later are dropped,
    `onDisk` is false, and no call fails because of the close, so a shared cache closed early does not break readers.
    Crash-only: nothing depends on it; a dead process's OS lock is dropped and the next open's scan cleans up.
    Directories never close the cache they were given.
  - *Statistics.* `BlockCache.stats` is unchanged: memory-tier `(hits, misses)`, a disk hit counting as a memory miss.
    `diskStats` is `(hits, misses, bytes)`: disk lookups that found a valid block, those that did not, and the bytes of
    the indexed block files (zeros without a tier). Aspen loads are `stats.misses - diskStats.hits`.
  - *Failures.* None fails a read. A disk read that fails, a missing file, an oversized file or a file that fails
    verification: the file is deleted (if present), unindexed, and the block loaded from Aspen; a failed read is logged
    at warn at most once per 60 s, with a count of those since the last warning (apart from write failures). A failed
    write: temp deleted, logged (rate-limited the same way), block not on disk. A full write queue: the write is
    dropped. A failed eviction delete: logged, the file unindexed until the next open. A crash or power loss: at the
    next open temps are deleted and the other files indexed; a bad one is caught when read. An unknown manifest version,
    a non-empty directory without a manifest, or a path in use: constructing the `BlockCache` fails (`IOException`,
    `DiskCacheInUse`).

**Local mirror mode (implemented: `LocalMirror`, `LocalStore`, `Downloader`).** With `DirectoryOptions.mirror =
Some(MirrorOptions(path, downloadParallelism = 4))` a directory keeps a full local copy of the index under `path` and
serves reads from it through Lucene's `MMapDirectory`; `None`, the default, is remote mode. The application picks the
mode per directory.

Two options of `MirrorOptions` make a *serve-first* mirror, one that serves a commit before it is local (implemented,
for commits and, in the NRT reader manager, checkpoints). They are separate, and each default keeps the behaviour
described below without them. `waitOnOpen` (default `true`) makes `open` wait for the newest commit to be local;
`false` makes `open` show it at once and download it in the background (see *`open`*). `showBeforeLocal` (default
`false`) makes a refresh show a newer commit only once it is local; `true` shows it at once and downloads it in the
background (see *Refresh*). `waitOnOpen = false` with `showBeforeLocal = false` is a mirror that never blocks its
opener yet moves to a new commit only once it is local; with `showBeforeLocal = true` as well it always serves the
newest commit at once. Two rules override `showBeforeLocal = false`: while the free-space floor holds a download back,
and when the directory takes `write.lock`, the newest commit is shown at once (see *The free-space floor* and *A writer
sees the newest commit*). Its `minFreeBytes`, the free-space floor, is described in *The free-space floor* below. A user
that prefers a local copy at a point of its choosing, rather than in `open`, waits for it with `waitUntilLocal` (below).

- **Local size (implemented).** `AspenDirectory.localBytes` is the bytes of the complete local files plus the bytes
  written so far to downloads in flight; 0 in remote mode. `LocalStore` keeps it as a running total, initialised at open
  from the folder's complete files (temps are deleted at open) and adjusted at each temp write, a temp's deletion
  (abandon, a commit after close, a commit whose id already exists) and each `remove` (which the sweep and
  `dropMismatched` use); a commit's move keeps the bytes, as they only change owner. Reading it never lists the folder,
  so it is cheap to call often.
- **Local layout.** Each index has its own subdirectory, `<path>/<index registry UUID>/` (the id `AspenIndex.create`
  registers), so one path serves several indexes and a deleted and re-created name gets a fresh one. It holds
  `mirror.lock`, whose OS lock (`FileChannel.tryLock`) the directory holds while open and the OS drops when the process
  dies; `manifest`, a `MirrorManifest` (`format_version`, index UUID) written when the subdirectory is created, so a
  version this build does not know, or another index's UUID, fails `open`; complete files, named by file id; and
  temporary files, `<fileId>.<random>.tmp`. A file gets its id name only once its bytes are written and fsynced, by an
  atomic rename followed by an fsync of the subdirectory, so an id name always means a complete file, even after a
  power loss. A JVM-wide registry keyed on the subdirectory's real path rejects a second directory before it opens
  `mirror.lock` (closing any channel on that file would drop the holder's OS lock). So a second directory on the same
  path and index, in this JVM (even through a symlink) or another process, fails `MirrorInUse`, and a failed open never
  drops the holder's lock. At `open` every `.tmp` file is deleted, and a local file whose length differs from its
  `Complete` entry is deleted (and downloaded again if needed).
- **Downloads** (`Downloader.ensureLocal(files)`, which completes once every file is local; it takes any set of files,
  so NRT can reuse it). A file is registered in its readers object (`LeaseManager.register`, as an input is) while it
  downloads, so the reclaimer cannot free it meanwhile. Its chunk pointers are read and each chunk is read whole with
  `readRange`, not through the block cache (a download never evicts the hot set), and written in order to a temporary
  file. When the file ends with a Lucene codec footer, the CRC32 of its bytes is checked against the footer's. Then the
  file is committed and the registration released (best effort). At most `downloadParallelism` files download at once,
  across every caller in the directory, and concurrent requests for one file share its download. A deleted file
  (missing entry, freed readers object, chunk proved deleted) fails `NoSuchFileException`; an entry not `Complete`, a
  short chunk or a bad checksum fails `IOException`. Each Aspen step is bounded by `ioTimeout`, a download as a whole
  is not. Downloads run on the directory's `ExecutionContext`, with local writes in `blocking`.
- **The free-space floor (implemented: `DiskReservations`).** `MirrorOptions.minFreeBytes` is a function, read at each
  download (so it can follow a setting that changes), giving the bytes the mirror's file system must keep usable. Before
  its temporary file is opened, a download reserves its remaining length (the entry's length: a download starts from
  scratch) on that file system, provided its usable space (`FileStore.getUsableSpace`), less the bytes reserved by the
  downloads in flight and that length, stays at or above the floor; otherwise it fails `FloorHeld`, an `IOException`,
  and is not counted as started. The reservations are JVM-wide, keyed by `FileStore`, and shared by every mirror
  directory in the JVM, so concurrent downloads do not each pass the check and overshoot together: the check and the
  reservation are one step. A download releases its reservation as it writes and drops the rest when it ends, whatever
  the outcome. A floor of zero or less (the default, `MirrorOptions.NoFloor`) checks and reserves nothing and does not
  look the file system up, so a mirror without a floor behaves as before; its downloads are not counted by other
  mirrors' checks. A write-through checks the floor when its output is created, with no reservation (a refresh's new
  files are small), and below it keeps no local copy (logged at debug; the output stays remote-only). A target held back
  by the floor goes through the failure back-off of *Refresh* below, and the mirror retries it itself when the back-off
  ends, so it resumes once space is free even if nothing lists the directory. Meanwhile the
  floor makes reads remote, never stale: while `heldByFloor`, a refresh shows the newest commit at once, reading what
  is not local remotely, whatever `showBeforeLocal` says, because a mirror that kept a newer commit hidden until it is
  local would serve an old commit for as long as the disk stays near the floor (disk pressure overrides the
  preference; see *Refresh*). The NRT reader manager does the same for a checkpoint (see *Near-real-time*). The first
  hold after a target succeeded is logged at info, naming the floor and the usable space, and later ones at debug, not
  at warn as other failures are, so a long hold does not log at every retry or refresh. `LocalMirror.heldByFloor` is
  true while the latest target ended held by the floor (a cancelled target leaves it as it was). Best effort, not a
  guarantee: other writers to the file system, write-throughs and the downloads of mirrors without a floor are not
  reserved for. With `waitOnOpen` (the default), `open`, which waits for the newest commit, fails if the floor holds a
  download back, as on any other failure; without it, `open` downloads nothing before it returns (see *`open`*), so
  the floor never fails it, nor any refresh.
- **The shown commit.** A mirror directory shows one commit: a `segments_N` and the file id of every name it uses
  (`SegmentInfos.files(true)`). While the directory does not hold `write.lock`, `listAll` lists at most one
  `segments_N`, the shown one (older and newer ones are hidden, so `DirectoryReader.listCommits` sees one commit;
  readers run no deletion policy). Before any commit is local, as on an index that was empty at `open` whose first
  commit (from another directory) is still downloading, it lists none: `DirectoryReader.indexExists` is false and
  `DirectoryReader.open` fails `IndexNotFoundException` until that download completes. It lists the shown commit's
  names even once they are gone from the table, and `openInput` and `fileLength` of those names use the local file
  with no Aspen access. So a reader whose commit the writer deleted,
  while the next one downloads, keeps a valid and readable commit rather than failing `IndexNotFoundException`. Lucene's
  `DirectoryReader.openIfChanged` needs no change: without the serve-first options it never sees a commit that is not
  fully local. With them (`waitOnOpen = false` at `open`, `showBeforeLocal` at a refresh) the shown commit may not be
  local yet: it is then the download target, and its names that are not local are read remotely by the entries listed
  when it was shown (no lookup; a file the writer deleted since stays readable until it is reclaimed), `fileLength`
  being the entry's length, through switching inputs that move to the local copy as each file arrives. Its files are
  kept from the sweep and `deleteFile`, local or arriving, as any shown commit's.
- **Parsing a commit** for a download reads only local files: `SegmentInfos.readCommit` runs on a view whose
  `openInput` fails for a file that is not local, and that file (the `segments_N`, then each `.si`) is downloaded as a
  `Future` and the parse retried. No pool thread waits on another future, so a bounded pool cannot starve. Then all the
  commit's files are downloaded. A commit shown before it is local (the serve-first options) is parsed on the caller's
  thread through the same view, which reads a file that is not local from Aspen instead (the `segments_N` and `.si`
  files, which are small): it waits for no download, so neither a download queue busy with large files nor the
  free-space floor holds it up, and those files are then downloaded with the rest. The file lists of up to 64 parsed
  commits are cached by the file id of their `segments_N`, so the target that follows does not parse again.
- **`open`**, with `waitOnOpen` (the default), blocks the caller until the newest commit is local and shown; on an
  empty index it returns at once. It waits on downloads that run on the directory's `ExecutionContext`, so it must not
  be called from a thread of a bounded pool that the directory itself uses. With `waitOnOpen = false` it waits for no
  download: it parses the newest commit, reading what is not local from Aspen, shows it, and makes it the download
  target if it is not complete locally, then returns (a restart whose files are all local starts no download). Either
  way, if the commit loses a file meanwhile (`NoSuchFileException`: the writer moved on), it starts again with the
  then-newest commit; any other failure, or the same commit failing twice, fails `open`, which closes the mirror and
  stops the lease before throwing. Without `waitOnOpen` a failure of the background download does not fail `open`: it
  is retried as a refresh's target is (below).
- **Refresh.** Every `listAll` lists the table and looks at its newest `segments_N`. If that is newer than the shown
  commit and complete locally (it and every file it names are local, as a commit of this directory's own writer is
  through write-through), it is shown at once: read-your-writes, so a `DirectoryReader.open` right after
  `writer.close()` sees it, even on an index that was empty at `open`. Otherwise it becomes the download target and
  downloads in the background; once done it is shown, from the next `listAll` on. With `showBeforeLocal`, while the
  shown commit is itself not local (`waitOnOpen = false` opened it before it was local), or while the free-space floor
  holds the latest target back (`heldByFloor`), it is instead shown by that `listAll`: a commit not local yet is no less
  local than the one shown, and its files are live, while the shown commit's may be deleted and reclaimed meanwhile,
  which would leave `listAll` naming files no reader can open; and under the floor a newer commit would not become
  local at all, so hiding it would serve a stale commit. So "shown once local" applies only while the shown commit is
  local and the floor does not hold, and until the directory takes `write.lock` (see *A writer sees the newest
  commit*). Such a commit is parsed as *Parsing a commit* describes, reading what is not local from Aspen, and becomes
  the target; if that parse fails it is only made the target (logged at warn once per commit, at debug at later
  `listAll`s, unless the commit was deleted meanwhile), and shown once local. A shown commit that is not
  local yet and is not downloading (its target failed) is made the target again after the back-off below, by the
  mirror's own retry or an earlier `listAll`. There is one target at a time: a newer commit cancels the running
  target's own download calls (their files not yet begun; files in flight finish; other downloads, such as an NRT
  reader's checkpoint, are unaffected) and becomes the target once that one ends; files already local are kept. A failed
  target is logged and dropped, and a later `listAll` takes the newest commit again: a commit whose target failed is not
  tried again for 1 s, doubling with each failure in a row up to 60 s, so one that keeps failing (a full disk, say) is
  not retried and logged at every `listAll`, while a newer commit is tried at once. Nor does a failed target wait for a
  listing: any failure but a cancel (the floor's hold included) schedules the mirror's own retry when its back-off ends,
  on the process's shared daemon timer (the leases' timer, below; one thread for every mirror, which nothing stops). The
  timer only fires it: the retry is a refresh (as below), which blocks on Aspen, so it runs on a small process-wide
  pool of daemon threads (`lucene-aspen-mirror-retry`, four at most, ending when idle), never on the timer's thread nor
  the directory's `ExecutionContext`, which may be the one Aspen itself runs on. So a mirror with no new writes and
  nothing listing it still becomes local once the cause clears. It does nothing if the mirror has closed
  (`close` cancels it), a target is running, or that failure is no longer the last (a target of its commit or a newer
  one succeeded, or failed since and scheduled its own retry): a mirror has at most one retry pending. A retry whose
  refresh fails (the listing, say) is scheduled again after the same delay. The shown commit is served throughout.
  Downloads are started only by `open`, `listAll` (and refreshes) and these retries; readers refresh by polling
  `openIfChanged`, so there is no poller of new commits.
- **Waiting until local (implemented: `AspenDirectory.waitUntilLocal`, `AspenNrtReaderManager.waitUntilLocal`).**
  `waitUntilLocal(timeout)` blocks the caller until every file of the shown commit is local and returns `true`, or
  returns `false`: when `timeout` passes, at once while the mirror's latest target is held back by the free-space floor
  (`heldByFloor`, checked at entry and at every poll), and once the directory closes. It never throws for these: the
  caller decides whether to serve remotely anyway. If a newer commit is shown while it waits (the serve-first options
  show one at a refresh), it waits for that one, so it ends on the newest shown commit or the time limit. It is true at
  once in remote mode and when no commit is shown. It polls every 50 ms on the caller's thread, and every second it
  refreshes the mirror as `listAll` does (without the sweep), which also retries a failed target once its back-off
  has passed (as the mirror's own retry does). The floor's hold, like any target failure, clears only when a later
  target succeeds, which a refresh after the back-off starts: a wait that returned `false` for the floor returns `false`
  again until then. The NRT reader manager's `waitUntilLocal` does the same for the point it shows: a checkpoint's files
  (as the record names them), or a commit's (the mirror's shown commit if the manager shows that one, else looked up by
  the reader's names; a name gone makes it `false`); it is also `false` while the shown checkpoint's background download
  is held by the floor, and once the manager closes, and it starts again a failed checkpoint download first and at every
  refresh while it waits.
- **Inputs.** Any other name (and every name while `write.lock` is held) is looked up in the file table. If its file id
  is local, the local file is opened through an internal `MMapDirectory`, with the caller's `IOContext`; otherwise, or
  if the local open fails (logged; at debug if the local file was removed meanwhile), it is read remotely through
  `AspenIndexInput`, opened from the entry already looked up, e.g. `pending_segments_N`, files of a commit not shown
  yet, or a file whose write-through failed. Local files are named by file id, so the `MMapDirectory` groups them into
  shared arenas by the segment of the name each was opened under, as `GROUP_BY_SEGMENT` groups a plain index's files. So
  a removed local file stays mapped until every input of its segment group has closed (on Windows its removal fails
  until then, and a later sweep removes it). Open local inputs are counted per file id; the master input's `close`
  releases its count, and closing a clone or slice changes nothing. A local input, its clones and its slices wrap the
  `MMapDirectory`'s inputs and forward every read, `prefetch`, `updateIOContext` and `isEfficientFor`; over a
  `MemorySegmentAccessInput` (as MMap inputs are) they are `MemorySegmentAccessInput`s too, forwarding the memory
  segments and positional reads, so Lucene's vectorized postings decoding and off-heap vector scorers apply as on an
  `MMapDirectory`. They differ in one thing: they report `isLoaded` as unknown, which `BaseDirectoryTestCase` requires
  of a directory that is not an `MMapDirectory` (Lucene itself never uses the hint).
- **Switching inputs (implemented: `impl.SwitchingIndexInput`).** An input read remotely because its file was not
  local when it was opened (by `openInput`, or by an entry, as the NRT reader manager opens files) switches to the
  local copy once a download makes the file local: the `Downloader` reports each file id it commits (after the move
  into place, never for a failed download or a commit abandoned because the mirror closed), and the mirror tells the
  inputs waiting on that id. Each of the master, its clones and its slices then opens, at its next read, a view of the
  local copy at its own offset and position and reads it from then on; one that has not switched yet keeps reading
  remotely, and both sources give the same bytes, as files are immutable. An input waits from its open, and checks
  whether the file became local just before, so no download is missed; a file the free-space floor holds back stays
  remote, its inputs reading it remotely, and they switch once a later download completes. The local copy is opened
  once per master, at the first read after the report, with the `IOContext` the input was opened with (or the latest
  `updateIOContext` on any of its views), and counted as an open local input until the master closes, so the sweep and
  `deleteFile` keep it; the master's `close` closes the remote input and the local copy. A failed local open is logged
  as any local open is (at debug if the copy was removed meanwhile) and leaves every view remote; the input waits for
  the file's next download (a removed copy is downloaded again). After the mirror closes, no switch is tried. A
  switching input is a plain `IndexInput` and `RandomAccessInput`, never a `MemorySegmentAccessInput`, even after it
  switches: Lucene decides on the memory-segment paths (vectorized postings decoding, off-heap vector scoring) when an
  input is opened, so only inputs opened once the file is local get them. Two kinds of remote input never switch:
  those of a file that is not `Complete` (its length may still grow), and `READONCE` ones, which MMap confines to the
  thread that opens them while a switch opens the local copy on whichever thread reads first (they are read once and
  closed soon anyway). Files written through by this directory are local once written, and open as local inputs.
- **Under `write.lock`** nothing is hidden and no names are added: `listAll`, `openInput` and `fileLength` use the file
  table as is, so an `IndexWriter`, which obtains the lock before it reads the commit, always sees the latest commit
  (hiding it could make it start a new index and delete the real one's files). Mirroring continues in the background:
  the shown commit and the target are still tracked and each `listAll` still downloads the newest commit, so a lagging
  mirror reader that takes the lock over fills in its copy, reading remotely meanwhile.
- **A writer sees the newest commit (implemented).** Taking `write.lock` makes the mirror show the newest commit at
  that moment, local or not, whatever `showBeforeLocal` is (`LocalMirror.showNewest`, called by `obtainLock` once the
  fence is taken): it is parsed as a commit shown before it is local is (*Parsing a commit*), shown, and made the
  download target if it is not local. Once this directory holds the lock no other writer can commit, so that commit is
  the one any writer here appends to, and every reader of "the latest commit" through this directory
  (`SegmentInfos.readLatestCommit`, `DirectoryReader.listCommits`), locked or not, during the lock or after it is
  released, agrees with the writer. Without it, a mirror with `showBeforeLocal = false` whose newest commit is still
  downloading would show the older commit to every unlocked reader while an `IndexWriter` opened the newest: a user
  that reads the latest commit, takes and releases the lock, then opens a writer (or passes a commit it listed to
  `IndexWriterConfig.setIndexCommit`) would act on two commits. If the newest commit cannot be parsed, `obtainLock`
  releases the lock it took and fails `LockObtainFailedException`, so no writer proceeds with an older commit shown.
  The shown generation only grows. Readers already open on the older commit keep it (their inputs stay open, and its
  files are swept only once no input has them open, as for any superseded commit). The cost: serve-first-off's
  "nothing shown that is not local" yields, for this one commit, to the writer, which reads it from Aspen anyway until
  it is local. Remote mode, and a mirror already showing the newest commit, are unchanged. This is a deliberate change
  to the default `MirrorOptions(path)` (serve-first off), whose refreshes otherwise show a commit only once it is local:
  after the lock is taken while the newest commit is not local, the mirror shows that commit, and then (its shown commit
  not local, as *Refresh* describes) shows newer commits at once until one is local. It was made because the default's
  alternative is the split above, a writer and the directory's readers on two different commits, which is a
  correctness fault, whereas the change costs only remote reads.
- **Write-through.** In mirror mode `AspenIndexOutput` writes each flush to a local temporary file before sending it
  to Aspen, and once `close` has completed the entry in Aspen it fsyncs and renames that file, so a local copy is named
  only after the file is complete in Aspen. A local failure (disk full, I/O error) is logged and the temporary file
  deleted; the output carries on remote-only and the write never fails for it. A failure in Aspen behaves as in remote
  mode, and the temporary file is deleted.
- **Removing local files.** The sweep runs after each `listAll` and at `open`; each `listAll` lists the local
  subdirectory before the file table. It removes a local file only if its id was seen locally before that listing began
  (so a file a download or write-through completed after it is kept), is absent from the listing, is not used by the
  shown commit or the running target (including files fetched while the target was parsed), is not *held*, and no input
  of this directory has it open. `deleteFile` also removes the local copy (the delete returns the file id it removed),
  unless it is open, held, or used by the shown commit or the target (the sweep removes it later). A hold
  (`LocalMirror.hold`, counted per file id, released by the function it returns) keeps local copies whether or not the
  directory holds `write.lock`, so the NRT reader manager can use it over the writer host's own mirror directory too;
  holds live in memory only and die with the process. A mirror reader holds no registration
  on a file it reads locally, so readers of old commits do not keep the reclaimer from freeing those files in Aspen.
- **Failures and crashes.** A local failure never fails a write to Aspen and never yields wrong bytes: a failed
  download keeps the commit hidden (the mirror retries it after its back-off, as do later `listAll` calls), and a
  failed local open or write-through falls back to remote reads. Each failure is logged; only a failing target is
  rate-limited, by its back-off. A crash leaves complete files, which the next `open` checks and reuses, temporary
  files, which it deletes, and `mirror.lock` free. `close` stops starting downloads (the running target's later download
  calls included) and releases the lock; files in flight stop at their next chunk and are deleted, so nothing is written
  to the mirror folder once `close` has begun (a commit racing the close is serialised with it and deletes its temp
  instead of renaming).

Readers refresh with Lucene's normal `DirectoryReader.openIfChanged`, seeing each commit; near-real-time readers use
`AspenNrtReaderManager` instead (below).

**Near-real-time visibility (implemented: `AspenNrtPublisher`, `AspenNrtReaderManager`, `impl.NrtChoice`,
`impl.CheckpointView`, `impl.Checkpoints`).** The writer publishes its current point-in-time (its `SegmentInfos`) as
the index's NRT checkpoint (the record in Storage model), and readers on any host, in either mode, show the newer of
that checkpoint and the newest commit, so they see flushed but uncommitted documents. Publishing is cheap here: a
flushed file is durable and readable everywhere once its output closes, so a publish uploads nothing and costs one
small fenced transaction.

- **Publisher.** `AspenNrtPublisher(writer, directory)` takes the `IndexWriter` and the `AspenDirectory` it writes to,
  which must hold `write.lock` (the record carries its fence epoch). It is a `ReferenceManager[DirectoryReader]` over
  the writer's NRT reader, opened with `DirectoryReader.open(writer, applyAllDeletes = true, writeAllDeletes = true)`
  and refreshed with `openIfChanged(old, writer, true)`, so deletions are in `.liv` files in Aspen rather than only in
  the writer's memory; the writer's host can `acquire()` it to search the published point. The constructor publishes the
  writer's current point. `publish()` (`maybeRefreshBlocking`) refreshes the reader and, if the point changed, looks up
  every file's entry (all must be `Complete`, else `IOException`) and writes the record before the new reader is shown,
  blocking until it commits. Calls run one at a time; a caller arriving while one runs waits, then publishes the newest
  point. An unchanged point publishes nothing. There is no timer: the application's refresh cadence (or an adapter's
  refresh hook) bounds the publish rate, as it bounds `SearcherManager` refreshes. A failure, `WriterFenced` included,
  is thrown to the caller. A failure of a writer whose fence has moved on, or whose lease is lost (`Lock.ensureValid`
  fails either way), whatever it is, is thrown as `WriterFenced`, the original suppressed in it: after a takeover the
  new writer deletes the old one's unreferenced files, so the old writer's next publish fails to open or look up a file
  of its point (a `NoSuchFileException`, or a `CorruptIndexException` Lucene wraps it in), which would otherwise pass
  for a transient or corruption failure. The fence is read (`Lock.ensureValid`) only once a publish has failed. A commit
  needs no publish: readers see commits directly. The `IndexWriter` must write straight to the `AspenDirectory`: a
  wrapper that keeps files out of Aspen (`NRTCachingDirectory`, say) makes publishing fail loudly (`NoSuchFileException`
  or `IOException` when an entry is looked up), as readers elsewhere could not open those files.
- **User data on a point.** `AspenNrtPublisher(writer, directory, userData = None)` takes an optional function
  `SegmentInfos => java.util.Map[String, String]`. For each point published, the record's `SegmentInfos` bytes are those
  of a clone of the point's infos whose user data is the point's own (the writer's last commit's) plus the function's
  entries, which win on a key clash; the version is unchanged (`setUserData(data, false)`), and the reader's own infos,
  the file list and the deleter hold use the original. There is no format change: user data travels in the
  `SegmentInfos` bytes. An exception from the function fails that publish as a failure before the record is written
  (the point is released, the previous checkpoint stays, the next publish retries). A commit's user data is the
  writer's commit data, so a commit after a checkpoint shows the commit's, not the function's. A reader gets a shown
  reader's infos from `AspenNrtReaderManager.segmentInfos(reader)`, which unwraps `FilterDirectoryReader`s to the
  `StandardDirectoryReader` (`IllegalArgumentException` for any other reader); the infos belong to the reader and must
  not be changed.
- **The publisher's hold.** Before writing a point's record the publisher takes `IndexWriter.incRefDeleter` on it, and
  it releases the previously published point only once the newer record has committed. A publish that fails while
  writing the record may still have committed it (the outcome is unknown), so its point stays held too, until a later
  record commits or the publisher closes. A failure that proves nothing of this point is live releases it at once: one
  before the record is written, `CheckpointTooLarge` (refused before any transaction), `WriterFenced` (the writer that
  took over owns the record), or a `write.lock` no longer held or a closed directory. So
  the latest published checkpoint's files are never deleted while its writer lives, even if the application stops
  publishing while merges continue (as Lucene's replicator `PrimaryNode` holds its current point); files superseded
  since the last publish wait for the next one. Closing the publisher releases its hold; if the
  writer crashes the hold vanishes with it. Older checkpoints' files, which readers may still be switching to, are
  kept by the reclaim grace (Deletion), not by the writer.
- **Reader manager.** `AspenNrtReaderManager(directory, executor = None)` is a `ReferenceManager[DirectoryReader]`
  that applications refresh as they refresh a `SearcherManager`. A refresh reads the generation of the newest
  `segments_N` in the file table (listing the table: O(files) per refresh, as `DirectoryReader`'s `listAll` is) and
  the checkpoint record (the `nrt` pointer is cached once found, so one object read per refresh), and chooses
  (`NrtChoice`):
  - The checkpoint wins iff its base generation is at least the newest commit's generation (an index with no commit
    counts as -1, so a writer that never committed, base 0, wins) and at least the generation of a commit shown (an
    unsettled listing can briefly report an older newest commit, which must not move the reader backwards), it is not
    *skipped* (below), and it is newer than a checkpoint shown; checkpoints are ordered by `(epoch, version)`.
  - Otherwise the newest commit wins if it is newer than what is shown: than a commit shown, or than the base of a
    checkpoint shown, which holds everything its base commit holds. Else the current reader stays.

  So a writer's commit after a checkpoint replaces it (the commit has everything the checkpoint had), a checkpoint
  built on the newest commit replaces that commit, and after a takeover the old writer's checkpoint is shown until the
  new writer publishes or commits. The winner is opened with `StandardDirectoryReader.open(dir, infos, oldLeaves, ...)`:
  for a commit, `dir` is the directory and `infos` its `segments_N`; for a checkpoint, `infos` is parsed from the
  record's bytes with its recorded generation, and `dir` is a `CheckpointView`. The constructor does the same with no
  current reader and fails `IndexNotFoundException` on an index with neither a commit nor a usable checkpoint. Failures
  other than gone files propagate as `IOException`, as `SearcherManager`'s do. `executor`, if given, opens segment
  readers in parallel. Every reader opened, the constructor's included, is warmed (Warming, below) before it is shown,
  so a refresh returns only once the new reader's new segments are warm or the warm's time limit has passed.
- **One instance may serve readers and write.** A directory with a reader manager over it (or a plain
  `DirectoryReader`) can still take `write.lock`: with `lockWait` covering a crashed holder's lease expiry, `new
  IndexWriter(directory, ...)` succeeds once it has expired, the readers opened before stay readable, and the manager
  refreshes to the new writer's commits (`NrtReaderManagerSuite`).
- **Checkpoint views.** A `CheckpointView` is a read-only `Directory` that resolves each name to the entry a checkpoint
  recorded and opens it by that entry (`AspenDirectory.openEntry`: the mirror's local copy if it has the file, else a
  remote input registered as usual), so a file the writer has since deleted is still read until it is reclaimed, and a
  newer file of the same name is never read in its place. The manager keeps one view per writer epoch, and never
  resolves a name across epochs: within one writer's life a name is never reused, but a successor writer can reuse a
  segment name for another segment (Lucene names new segments past every segment file it lists when it opens, so this
  arises when the old writer deleted its uncommitted files itself, by rolling back, before the successor opened). All
  checkpoints of one epoch share its view, so their segments share one `Directory`, as Lucene requires to reopen a
  segment reader with new deletes. A name resolves while held: the manager holds the record's names while it opens a
  point, and each new segment reader's files until that reader is closed (readers may open files lazily); a view left
  holding nothing is dropped. Holds are in memory only; files an open reader uses are pinned by its inputs'
  registrations, as for any reader.
- **Reusing segment readers.** An old segment reader is reused only for a segment of the new point with the same name
  and the same segment id (after a takeover a name may stand for another segment, which Lucene refuses to reopen), and
  only if it is in the same `Directory` or its delete and field-infos generations are unchanged (Lucene reopens a
  reader with new deletes only in its own `Directory`). So switching between a commit reader and a checkpoint reader
  reuses unchanged segments but opens anew those whose deletions changed.
- **Gone files and skipping.** A file of the winner that is gone (`NoSuchFileException` or `FileNotFoundException`, as
  thrown or as the cause of the `CorruptSegmentInfoException` Lucene wraps an unreadable `.si` in) makes a checkpoint
  *skipped*: remembered by `(epoch, version)` (the newest 64) and never chosen again. Then the refresh starts again,
  which shows a newer checkpoint if one appeared, else the newest commit. With the publisher's hold this happens only
  to a checkpoint that is no longer the newest (a reader paused past the grace) or to the last checkpoint of a writer
  that was taken over, whose successor deleted its uncommitted files; readers then fall back to the last commit,
  losing the uncommitted documents. A gone file of a commit starts again too. A second gone file in one refresh keeps
  the current reader (the next refresh tries again); in the constructor it is thrown.
- **Kept behind.** `lastRefreshKeptBehind` tells whether the last refresh that returned kept the current reader although
  it chose a newer point it could not show: a second gone file, or in mirror mode a commit the mirror does not show yet
  or a checkpoint not yet local (below). It is false after a refresh that showed the newest point or found nothing
  newer, and before the first refresh. Lucene's `ReferenceManager` reports both kinds of kept reader alike (no new
  reader, no failure), so a caller that answers waiters on refresh (a waiter for "a refresh that began after now", say)
  reads it after its refresh to tell a refresh that reached the newest point from one that fell short and must be
  retried.
- **Mirror mode.** Over a mirror directory the newest commit in the choice is the file table's newest `segments_N`, not
  the commit the mirror shows, so a checkpoint built on commit N does not beat commit N+1 just because N+1 is still
  downloading; and a refresh shows a winner only once it is local, but for the two exceptions below (the constructor,
  and the floor). A commit the mirror does not show yet starts its download (`listAll`) and the current reader stays
  until a refresh finds it shown (at once while the mirror's target is held by the floor, as *Refresh* describes); the
  constructor, with no reader to keep, opens it at once through the directory, reading the files not yet local
  remotely. For a checkpoint the manager
  holds its files' local copies (`LocalMirror.hold`) before downloading them with the mirror's `Downloader`
  (`ensureLocal`, which registers each file while it downloads, as a commit's download does; only the directory's
  close cancels it), and keeps the hold while a reader on that checkpoint is open, releasing it when that reader
  closes, at once if no reader opens, and all of them when the manager closes. A download that fails for a gone file
  skips the checkpoint; `FloorHeld` shows the checkpoint at once, reading remotely, as the floor makes reads remote,
  never stale (the hold is logged at info once, at debug after, until a checkpoint download succeeds; the manager
  restarts the download itself after the mirror's back-off, `waitUntilLocal` at once, and a newer checkpoint's download
  fetches its files with the rest); any other failure
  (`Cancelled`, say) keeps the current reader and the next refresh tries again. A newer checkpoint arriving
  mid-download does not cancel it. The constructor never waits for a download: it shows the newest point at once, a
  checkpoint with its download started in the background, as with `showBeforeLocal` below, so constructing a manager
  over a directory whose downloads are slow or held returns promptly; a user that wants the first point local waits for
  it with `waitUntilLocal`.
- **Mirror mode with `showBeforeLocal` (implemented).** The manager shows a winner at once, as the mirror shows a newer
  commit at once. A commit the mirror does not show yet is shown by the refresh's own `listAll`, and the manager opens
  it in the same refresh, reading what is not local remotely through switching inputs. For a checkpoint the manager
  takes the same hold on its files' local copies, starts their download in the background (`LocalMirror.download`,
  which holds them too until the download ends, so neither the sweep nor `deleteFile` removes a file that arrives
  before the reader closes; the downloader's registration and the reader's own keep the reclaimer off them in Aspen),
  and opens the checkpoint through its view without waiting; its inputs read remotely and switch as files arrive. A
  failed background download is logged at info (a floor hold once, at debug after, until a download succeeds), and
  the reader keeps reading remotely. Any failure but a cancel (the directory's close), the floor's included, schedules a
  restart on the shared timer after the mirror's back-off (1 s, doubling with each failure of that checkpoint in a row,
  up to 60 s), run on the mirrors' retry pool, so a checkpoint shown remotely becomes local once the cause
  clears even with no refresh. The restart does nothing if the manager has closed (its close cancels it), a later
  download replaced that one, the checkpoint is no longer shown, or its files are local; at most one is pending per
  manager. `waitUntilLocal` starts a failed download again at once. A gone file still skips the checkpoint, when
  opening the reader reads it. Warming skips the files not local, as for any mirror reader.
- **Crash-only.** Nothing depends on closing the publisher or the manager: the publisher's hold is in the writer's
  memory, the manager's holds and views in its own, and every file a reader uses is registered under its directory's
  lease, which expires on its own.

**Warming (implemented: `Prewarm`, `PrewarmOptions`).** A reader's first searches on a newly visible segment miss the
block cache (remote mode) or the page cache (mirror mode), so a refresh would be followed by a burst of slow queries.
Warming loads the parts of each new segment that searches touch first before the reader is shown.

- **When.** `AspenNrtReaderManager` warms every reader it opens, commit or checkpoint, after opening it and before
  showing it; the constructor warms its first reader, all of whose segments are new. Applications that reopen readers
  themselves (`DirectoryReader.openIfChanged`, a `SearcherFactory`) call `Prewarm.warm(reader, previous, options)`
  between opening a reader and publishing it. It works on any `DirectoryReader`.
- **What.** The files the reader's segments use that the previous reader's segments did not, compared by (segment id,
  file name): names are write-once within one writer, and the id tells a name reused after a takeover. Segment readers
  reused from the previous reader are not warmed, and a segment that only gained deletes warms nothing. Of those
  files, the ones whose extension is in `PrewarmOptions.extensions`, in list order across all new segments (every
  `.tip` first, then every `.kdi`, ...), smaller segments first within one extension. The default list is `tip` (terms
  index), `kdi` (points index), `nvd` (norms), `tim` (terms dictionary); it is data, so a codec change is an edit to a
  default. Live docs (`liv`) are not in it: Lucene reads them onto the heap when a segment reader opens, so warming
  them afterwards gains nothing. A compound segment's sub-files are warmed through the codec's compound reader, whose
  inputs are slices of the `.cfs`, so the right ranges of the `.cfs` are loaded. Each file is warmed whole, or the
  part of it that fits in the remaining budget.
- **Bounds and defaults.** `DirectoryOptions.prewarm`: at most `maxBytes` (64 MiB, a quarter of the default block
  cache) per warm, counted as file bytes asked for whether or not their blocks are already cached, and a `timeout`
  (5 s) covering the whole warm: opening inputs (in remote mode a file-table lookup, a registration and a chunk-pointer
  read each), opening compound readers, and waiting for loads. Either limit at zero disables warming. When the time
  limit passes the reader is shown and the warm carries on in the background: it starts no new opens or loads, waits
  for those already started (each bounded by `ioTimeout`, as every block load is), then closes every input it opened.
  The byte budget is per warm: warms running at once (directories sharing `BlockCache.shared`, or a timed-out warm
  still finishing as the next begins) add up in the block cache, so scale `maxBytes` down for many indexes per JVM.
- **Remote and mirror inputs.** A remote input's prefetch completes once its blocks are in the block cache, and the
  warm waits for all of them together up to the time limit. A local (mirror) input is prefetched with `madvise`
  (`IndexInput.prefetch`), with nothing to wait for; so is an input of another `Directory`. In mirror mode a file that
  is not local (a remote or switching input that has not switched) is skipped: the mirror is downloading it whole,
  and warming it remotely would double the transfer and fill the block cache, which mirror mode avoids. So a
  mirror-mode constructor that opens a commit still downloading warms only what is already local. Known costs: a file
  that is not local is opened remotely (a registration) only to be skipped; a non-local `.cfs` has its header and
  footer read before its sub-files are skipped; and the compound readers of all new segments are opened before
  warming starts, so a first open of an index with many compound segments can spend much of the time limit on opens.
- **Failures.** Any failure while warming is logged (warn, with the stack trace; a per-file failure names the file and
  its segment, others the reader) and the reader is shown anyway; a gone
  file included, which never makes the manager skip a checkpoint: the reader is already open and holds its files.
  `AlreadyClosedException` from the directory's close propagates, as a refresh's would, when it is hit opening a file
  within the time limit (not when a load fails); the manager then closes the reader it opened, releasing a
  checkpoint's holds.
- **Its own threads.** Warms run on a JVM-wide pool of daemon threads, named `lucene-aspen-prewarm-N`, not the
  directory's `ExecutionContext`, as they block on Aspen reads whose callbacks may need that context. Nothing needs
  cleanup on close: a warm left running finishes on its own.
- **Cost.** In remote mode each warmed file is opened by the warmer as well as by the segment reader (Lucene's API
  gives no way to reuse the segment reader's inputs), so a refresh registers one more read per warmed file: one Aspen
  transaction, and one more for its unregistration on close. With five extensions that is a handful of transactions
  per new segment.

## Deletion and reader leases

`deleteFile` removes the name at once and moves the entry to pending deletions. A file's content is freed only when no
instance has it open, decided by transactions colliding rather than by clocks. Time is used only to judge that a lease
has expired, and that judgement assumes clocks roughly agree: it compares the reclaimer's HLC with the `renewedAt` the
reader's own clock wrote, against the `leaseExpiry` the reader stored in its lease. Every judge (the reclaimer, a fence
takeover, `AspenIndex.delete`) uses the lease's stored expiry, never its own options, so instances with different
expiries judge each other correctly. `DirectoryOptions` requires `leaseRenewInterval < leaseExpiry`, both at least 1 ms
(leases store their expiry in whole milliseconds), and positive intervals, timeout and sizes. A reader whose clock lags
by more than `leaseExpiry - leaseRenewInterval` (25 s by default) can have its live lease judged expired, and files it
is reading freed. Its reads of the freed chunks then fail with a plain `IOException` until its next renewal finds the
lease gone and bumps its generation, and with `LeaseLost` after that. They never return wrong data.

A takeover of `write.lock` by token (see "Lock tokens" in "Writing and committing") changes none of this. It fences
the old writer's transactions but leaves the old instance's lease, which its renewals keep live, so the reclaimer
leaves the files that instance's readers hold until that lease expires or is stopped, as for any reader.

**Leases.** Each instance has one lease key in the `leases` tree: `LeaseState(instanceId, holder, renewedAt, openFloor,
leaseExpiry)`. `start` inserts it and one daemon timer thread shared by every manager of the process
(`lucene-aspen-lease-renewal`, as for the reclaimer; it also fires the mirrors' download retries) renews it every
`leaseRenewInterval` (default 5 s); renewal failures are logged and retried at the next interval. A renewal writes the
key under its read revision (the pin), so it never collides with `files` writes. If the key is gone (the reclaimer
removed it as expired) it is re-inserted and `generation` is incremented; registrations of an earlier generation are
tainted. An instance is *lost* when no renewal began within `leaseExpiry` (default 30 s) on the monotonic clock (a
manager not yet started is not lost). `stop` stops the renewals and deletes the key once any renewal already begun has
finished, best effort; a renewal begun after `stop` does nothing, so none re-inserts the key after the delete. A lease
insert (at `start`, or a renewal's re-insert) reads the root's `state` and fails `NoSuchIndex` if the index is
`Deleting` or freed; otherwise it guards the `state` key at the revision it read (`Transaction.guardKeys`, a shared
guard that folds into the root update the first insert into the empty `leases` tree makes). So no directory starts on an
index being deleted (see "Closing and deleting an index").

`AspenDirectory.stopLeaseRenewal()` is public, for tests and fault injection: the instance stops renewing its leases but
removes nothing, so it behaves as a crashed process would once they expire.

**Registrations.** A registration is the key `readerKey(instanceId, seq)` in the file's readers object. Sequence numbers
are per instance, start at 0 and are never reused. Opens of one file in an instance share one key (a local count, with
`register` and `unregister` of a file id run one at a time): the first open inserts it (`DoesNotExist`, marked
replay-safe because a replay after the close is below the open floor), the last close deletes it under its key revision.
Nothing per file is renewed. The sequence is in the in-memory open set before its insert is sent and leaves it only
after its delete committed, or once its registration failed; the renewal computes `openFloor` (lowest open sequence,
else the next unused one) from that set under the same lock, so the floor never rises above the key of a registration in
use. A registration whose insert failed is in use by nothing, since the open fails, even if the insert had an unknown
outcome and commits after all: once the floor passes its key, the key is stale and the reclaimer removes it. (Waiting
until such an insert could no longer commit has no bound, since Aspen may hold an undecided transaction while a store is
offline, and would keep the floor low meanwhile.) If a delete fails, the sequence stays in the open set (the floor stays
low), since that registration was in use. An open whose wait for its registration times out releases that registration
if it completes later. Registering in a readers object that has been freed fails `NoSuchFileException`, which Lucene's
commit loading retries.

**Deleting.** `FileTable.delete` removes the file-table entry and inserts it under `pendingKey(deletedAt, fileId)` in
phase `Pending`, in one fenced transaction. After an unknown outcome it recognises its own commit by that pending key,
or, if the reclaimer has already freed the file, by the file's readers object being gone. `getPendingDeletions()` is
empty: the name is gone at once.

**Reclaimer** (`Reclaimer`). It runs in the instance holding `write.lock`, the only writer: `AspenDirectory` starts it
when it obtains that lock, with a pass at once and then one `reclaimInterval` (default 10 s) after each pass ends, so
passes never overlap; it stops when that lock is closed (directory close closes it). A failed pass is logged and the
next runs as usual, except that a pass failing `WriterFenced` stops the passes (the writer lost the lock for good).
Every reclaimer transaction is guarded by the lock's fence, so a writer that was taken over fails `WriterFenced` at its
next transaction; nothing depends on `stop` running. A pass (`runOnce`, returning `ReclaimReport(filesFreed,
filesPinned, leasesRemoved, filesFailed)`) walks whole trees with settled reads each bounded by `ioTimeout` of its own,
so a large tree does not run out of time:

1. Reads every lease (settled) and deletes each one expired at the time taken before the read, at the revision read;
   a lease renewed meanwhile is kept (a renewal between the read and the delete fails the delete `KeyNotAtRevision`,
   and the lease is read again). Leases are removed before registrations are judged, so a slow instance whose
   registrations are removed always finds its lease gone, bumps its generation and reports `LeaseLost` rather than a
   bare error. (The spec ordered this last; doing it first changes nothing else.)
2. Re-reads the leases, then takes each pending entry, oldest first, except that a `Pending` entry deleted less than
   `reclaimGrace` (default 60 s) before the pass's HLC is left for a later pass, so a recently deleted file stays
   readable for a while; keys sort by deletion HLC, so the first such entry ends the `Pending` ones. `Freeing`
   entries are always continued, whatever their age. The grace applies to every writer, NRT or not. It lets an NRT
   reader register on a checkpoint's files after the writer deleted them (merges, newer flushes), so it must exceed the
   time a reader takes from reading a checkpoint to registering its files: milliseconds for remote readers; for mirror
   readers, until each file's download begins, which `downloadParallelism` and the checkpoint's size bound. A reader
   paused longer skips that checkpoint (Reading). It narrows the same race for commit readers. A file whose step
   fails is logged, counted in `filesFailed` and left for the next pass; `WriterFenced` ends the pass.
3. Phase `Pending`: reads the readers object (settled). A key is stale (`Reclaimer.staleRegistration`) when its instance
   has no lease, its lease is expired, or its sequence is below the lease's open floor. A key naming an instance missing
   from the pass's leases makes it read the leases again, after the readers object, since a new instance inserts its
   lease before it registers. Stale keys are deleted, each requiring its revision, and the file is looked at again (all
   of it within one `ioTimeout`, else it fails for this pass). If live keys remain the file is *pinned* and waits for a
   later pass. If none remain, one transaction takes a `FullContentLock` on the empty content, sets the readers object's
   refcount to 0 and moves the entry to `Freeing` (requiring its revision). Aspen allows one content update and one
   refcount update of an object in a transaction (its TKVL frees empty nodes the same way), so no extra Aspen operation
   was needed. A registration that got in first makes the free abort, and the re-read finds the file pinned; one that
   comes after finds the object gone and fails `NoSuchFileException`. So an open either keeps the file or fails; it
   never gets a freed file.
4. Phase `Freeing`: frees the chunks in transactions of `reclaimBatch` (default 64): each sets the batch's refcounts
   to 0 (with `deferAllocationRelease`) and deletes their chunk keys at the revisions read; the batch that frees the
   last ones also deletes the pending entry. A crash resumes at the recorded phase and the chunk keys left.

Every step re-reads (settled) before it commits, so after an unknown outcome it recognises its own committed attempt:
the stale keys gone, the entry in `Freeing`, the batch's chunk keys gone, or the lease gone. If no writer runs,
nothing new is deleted, so nothing needs reclaiming.

**Lost leases.** A reader that cannot renew past expiry (long pause, partition) may have had its lease and
registrations removed. Reads that fail because a chunk is gone (Aspen `InvalidObject`) are reported as `LeaseLost`
when the instance is lost or the input's registration is of an earlier lease generation, else as an `IOException`
naming the chunk; never as other data. The application reopens its `DirectoryReader`.

## Closing and deleting an index

`Directory.close()` closes the held `write.lock` (stopping the reclaimer) and deletes the lease, best effort. Nothing
depends on it: an unreleased lock or lease expires.

`AspenIndex.delete(client, name, force = false, options = DirectoryOptions())` (`impl.IndexDeletion`) deletes an index
and everything it holds. It fails `NoSuchIndex` for an unknown name. Every transaction contains a pin (a refcount change
or a write at a required revision) and is retried by `LeaseManager.retrying`, re-reading first, so an attempt of unknown
outcome that committed is recognised. A failure surfaces as an `IOException`. The change to `Deleting` (step 1, with its
lease checks and every mark, confirmation and resume it cycles through) is bounded by one `ioTimeout` from its start,
across the restart below; a revert has its own. Two deletes may run at once: one that finds an object it reads freed by
the other (Aspen proves it deleted) starts over once, for the index it first resolved the name to. If the name is gone,
or now names another index (created after the other call removed the name), that index is gone: the call succeeds and
leaves the new index alone. Otherwise it finds what the other left (the name alone, which it removes) and succeeds, as a
resume does. So a marker whose revert, or whose second lease check, finds the root already freed by a confirming call
succeeds rather than failing `IndexInUse`: the index it meant to keep is gone either way.

1. **Mark or confirm `Deleting`.** A call frees only after its own transaction wrote `state = Deleting`, either as
   the *mark* (`Active` to `Deleting`, under the key's revision as read) or as a *confirmation* (`Deleting` rewritten
   under the revision `R` at which the call observed it). A non-forced call writes either only after a settled lease
   read, begun after it observed the state, found no unexpired lease (`LeaseManager.isExpired` by each lease's stored
   expiry, the reclaimer's judgement, against an HLC taken before the read); otherwise it fails
   `IndexInUse(name, liveLeases)`. A forced call skips the lease read but still marks or confirms.
   - *Marking an `Active` index.* Unless `force`, a lease check comes first (it only spares opens the mark when the
     index is plainly in use). Every lease insert guards the `state` key as `Active` at its revision, so an insert
     racing the mark aborts and its retry fails `NoSuchIndex`. An insert that committed between the check and the mark
     is seen by a second check after the mark: finding one, the marker writes `Active` back and fails `IndexInUse`, so a
     directory that came up first keeps the index. The revert requires the key at the mark's own revision `R1`. When the
     marker's second check is clean it frees without confirming, as only it can revert `R1`.
   - *Resuming a `Deleting` index* (found so at the start, or marked by another call meanwhile) always confirms, and
     never reverts: finding an unexpired lease, it fails `IndexInUse` and leaves the index `Deleting`.
   A confirmation and a revert both require the key at the revision they read, so they exclude each other: if the revert
   wins, the confirmation aborts and its retry finds `Active` and takes the marking path; if the confirmation wins, the
   revert aborts and that call fails `IndexInUse` while the confirming call frees the index (or succeeds, if the root
   was freed before its revert read it; see above). So no revert can bring back a half-freed index. Mark, confirmation
   and revert recognise their own commits of unknown outcome by the key being at one of their attempts' revisions. From
   the mark on, `AspenIndex.open` fails `NoSuchIndex` and no directory can start on the index.
2. **Fences.** Every lock's fence object is freed, first, so a writer left open by a forced delete can change no
   metadata: its transactions share a lock on the fence, which fails once the fence is freed, and a freed fence cannot
   be obtained.
3. **Files.** Every chunk named in the chunk map, then every readers object of the file table and of the pending
   deletions still `Pending` (those in `Freeing` were freed by the reclaimer), and the NRT checkpoint object if the
   root has `nrt`, then every segment of every log named by a segment key of the `logs` tree, if the root has `logs`.
   Each batch of `reclaimBatch` objects is
   one transaction setting their refcounts to 0 (`deferAllocationRelease`); each attempt re-reads the refcounts and
   skips objects already freed.
4. **Trees.** Aspen's `TieredKeyValueList.deleteTree` on `files`, `chunks`, `pending`, `leases` and `locks`, and on
   `logs` if the root has it: it deletes the entries and nodes and then clears the tree's root, and resumes a tree left
   half deleted.
5. **Root and name.** One transaction frees the root and deletes the index's object registration and its name from
   Aspen's registries (the Radicle trees under `Radicle.ObjectRegistryKey` and `NamespacedRegistryKey`, which Aspen
   documents for such removals), each key at its revision as read; the name only while it names this index. So the
   name goes last, and with the root.

A crash or failure at any point leaves the name registered and the index `Deleting` (or, after step 5, nothing), and
calling `delete` again resumes: it confirms (step 1) and every later step re-reads what is left. No sweeper is needed.
A crash can also leave an index `Deleting` that a live directory still uses (a marker whose second check found the
directory's lease, crashed before reverting). A non-forced `delete` then fails `IndexInUse` and frees nothing; the
index keeps refusing new opens, its open directories keep working, and once their leases are closed or expired a
`delete` completes. A forced delete frees files that directories still open on the index are reading: their reads
fail with an `IOException` (never other data), and closing them is best effort. A directory left open and writing
without `write.lock` (Lucene's `IndexWriter` always holds it) could insert entries after step 3 read the trees; the
objects those name would not be freed.

## Key trade-offs

- **Remote reads or local copies.** In remote mode readers keep nothing on local disk: every block not in the block
  cache is an Aspen range read (a network round trip and an IDA decode), so a search touching cold parts of a large
  index is bounded by Aspen's read latency. The shared 256 MiB cache, 64 KiB blocks, read-ahead for sequential and
  merge reads, and the NRT reader manager's warming of new segments soften it. Mirror mode removes it, reading local
  copies through `MMapDirectory`, at the price of local disk (about the live index) and of downloading each commit's
  new files before readers see it, so a mirror reader sees a commit later than a remote one. The block cache's disk
  tier is the middle option: remote mode, seeing each commit as soon as a remote reader does, with the working set
  (not the whole index) kept on local disk up to a size bound and kept across restarts. A block not in memory then
  costs a local file read and a checksum instead of an Aspen read, and only blocks outside the disk tier go to Aspen;
  reads still go through the block cache rather than `MMapDirectory`, so a disk hit costs more than a mirror read.
  Mirror mode stays "the whole index or nothing": a size-limited mirror was chosen against, for simplicity and the
  most benefit for the work, since where local disk cannot hold the index remote mode with a disk tier serves.
- **Off-heap block cache.** Cached blocks live in reused off-heap slots, so a large cache costs the GC nothing, at
  these prices:
  - *A check on every read.* Every read from a cached block is followed by a generation check (an acquire fence, then
    a compare per slot touched). Decoding reads check once per value or per block, not per byte (Reading), but
    `readByte` checks every byte. Measured on a fully cached 4 MiB file (JDK 25, 64 KiB blocks, 16 KiB slots, a
    timed loop of each read, best of 15, nanoseconds per byte decoded), against the on-heap cache this replaced:
    `readByte` 4.4 against 2.3, `readVInt` 5.9 against 4.7, `readInt` 2.1 against 1.9, `readLong` 1.45 against 2.0,
    `readLongs` of 64 longs 1.05 against 2.0, and `RandomAccessInput.readLong` 1.46 against 1.52. So cache hits of
    fixed-width and bulk decodes are about as fast as before or faster, while decodes that go byte by byte through
    `readByte` cost about twice as much, and VInts about a quarter more. Misses (disk or Aspen reads) are unchanged
    and dominate wherever they are frequent.
  - *Evicted blocks are reloaded.* An input whose held block is evicted and its slots reused loads it again, from
    the disk tier or Aspen, on its next read of it; with blocks on the heap the GC kept an evicted array alive for as
    long as an input held it. Under eviction pressure, inputs reading blocks being evicted pay extra loads.
  - *Slot waste.* A block takes whole slots, so a block smaller than `slotSize` wastes the rest of its slot: 4 KiB
    blocks in 16 KiB slots use a quarter of the cache's bytes. Keep `slotSize ≤ blockSize` (the defaults, 16 KiB
    slots and 64 KiB blocks, waste nothing but the tail of each chunk's short last block).
  - *The reserve.* 1/32 of the slots are kept free so that fills find room (Eviction and free slots), so the cache
    holds at most 31/32 of `maxBytes` in blocks.
- **Commit-level or near-real-time visibility.** Plain `DirectoryReader`s see changes when the writer commits and they
  reopen. Readers through `AspenNrtReaderManager` also see each point the writer publishes, at the cost of one fenced
  transaction per publish (the application's refresh cadence bounds the rate) and, for every reader, one object read
  per refresh plus opening and warming the new segments (a refresh may wait up to the warm's time limit, 5 s, for its
  loads). Documents a reader saw only in a checkpoint are not durable: if the writer crashes they disappear from
  readers once its successor publishes or commits, or once a skipped checkpoint sends them back to the last commit.
  Checkpoint retention is a time (`reclaimGrace`) rather than a count of readers, so a reader paused past it can find
  a checkpoint's files gone and moves on to a newer point; it never reads wrong bytes.
- **One writer per index.** `write.lock` is a fence: a writer that lost it can change nothing, but a crashed writer's
  lock can only be taken once its lease expires (`leaseExpiry`, 30 s), so writer failover takes up to that long. A
  closed writer releases the lock at once. With an `AspenLog`, failover loses nothing that was acknowledged.
- **Durable operations.** Each `AspenLog` batch is one fenced transaction, so an acknowledged append costs an Aspen
  transaction; concurrent appends share a batch (group commit, one in flight), which amortises it under load but
  not for a single caller awaiting each append. After a takeover the next writer reads, settled and segment by
  segment, every record after the last commit's position, so replay time grows with what was logged since that
  commit, and storage with what was logged since the last trim. A batch that fails, or whose outcome stays unknown,
  breaks the log rather than being retried blindly, which could write it twice; the owner reopens the log.
- **Lease timing.** Freeing files under readers is decided by colliding transactions, not clocks; only lease expiry
  uses time. It assumes clocks agree within `leaseExpiry - leaseRenewInterval` (25 s) and that a reader is not paused
  past `leaseExpiry`. Breaking either never yields wrong data, but a reader can find files it reads freed (`LeaseLost`
  or `IOException`) and must reopen.
- **Content IDA.** Files are built by appends and read by byte ranges, so the content allocator must be Replication or
  RandomAccessReedSolomon; classic ReedSolomon cannot be used for content.
- **Object size and chunk count.** A chunk is one Aspen object, at most the content allocator's `maxObjectSize` (Aspen's
  8 MiB object cap), so the default chunk size of 8 MiB equals the cap. A file has one chunk-map entry per chunk, and opening an
  input reads every chunk pointer of the file: a 10 GiB segment file is 1,280 entries read at open. Each file also costs
  a readers object and a few metadata transactions, so many tiny files cost more than few large ones.
- **Deferred space reclamation.** A deleted file's storage is freed only once no live reader has it open, it was deleted
  at least `reclaimGrace` (60 s) ago, and only by the reclaimer of the instance holding `write.lock`: remote readers on
  old commits keep their files, every deleted file occupies storage about one grace longer, and with no writer open
  nothing is reclaimed. An NRT publisher also keeps the files of its last published point until its next publish.
  Mirror readers read their own copies and hold no registration on them, so they do not hold files back in Aspen; the
  files of the commits and checkpoints they hold stay on their local disk instead.

## Ideal use cases

- Search services that run many reader processes, on any hosts, over one shared index, with no index copies to ship or
  keep in sync: readers start by opening the index and refresh at each commit, or, through the NRT reader manager, at
  each refresh of the writer (about a second), without committing that often.
- Indexes that must survive the loss of hosts without a replication layer of their own: the index is as durable as the
  Aspen pools it lives in, and the writer can move to any host. With an `AspenLog`, so is every acknowledged
  operation, without a local translog or a replica to replay from.
- Moderate update rates with periodic commits (seconds to minutes apart), and query loads whose working set fits the
  block cache (remote mode), whose working set fits the readers' local disks but not their memory (remote mode with a
  disk tier), or whose index fits the readers' local disks (mirror mode).
- Readers that restart often (deployments, autoscaling) over a large index with a stable working set: with a disk
  tier a restarted reader finds its blocks on local disk and serves them at once, without downloading the index.
- Latency-sensitive search over indexes much larger than memory, with mirror readers: they search local files through
  `MMapDirectory`, start from the files already local after a restart, and catch up by downloading only a
  commit's new files, while the index keeps Aspen's durability and its writer can move to any host.

## Where it is not appropriate

- Latency-critical search over indexes much larger than the block cache in remote mode without a disk tier, where
  cache misses dominate (use mirror mode, or a disk tier), and mirror mode on hosts without local disk for the whole
  index (use remote mode with a disk tier). Working sets larger than the disk tier, or queries that each touch
  different cold parts of the index, still read from Aspen on most misses.
- Mirror readers under commits that arrive faster than their new files can be downloaded: such a reader falls behind,
  showing an older commit, for as long as that lasts.
- Very frequent commits: each commit is several Aspen transactions and creates and later frees files. (For frequent
  visibility, publish NRT checkpoints instead.)
- NRT refresh intervals far below the time a publish takes (flushing, writing the files, looking up every entry and one
  fenced transaction), NRT on indexes with tens of thousands of files (the record must fit one object), and
  applications that need documents readers have seen to survive a writer crash without logging them (only commits,
  and the operations an `AspenLog` holds, do). Mirror NRT readers under publishes whose new files arrive faster than
  they download fall behind, as for commits.
- Several concurrent writers to one index (Lucene does not allow it; shard instead), or writers that must fail over in
  well under `leaseExpiry`.
- Per-operation durability at the latency of a local disk: each acknowledged `AspenLog` batch is an Aspen transaction.
  Logs read by other instances than their writer (the log has no reader registrations), and records an application
  cannot replay idempotently.
- Hosts whose clocks are not kept in sync, or processes prone to pauses longer than `leaseExpiry`.
- Aspen systems with only classic ReedSolomon pools.

## Operational requirements

- **Lucene versions.** The library builds against Lucene 10.6.1 and runs on 10.5 and later 10.x releases, so an
  application can use it with the Lucene it already ships. It uses no API newer than 10.5 except to override
  `IndexInput.isEfficientFor` (10.6) in its own inputs, which 10.5 never calls. Where 10.6 and 10.5 report the same
  condition differently, it matches what both have: an unreadable `.si` file is a `CorruptSegmentInfoException` in
  10.6 and the cause itself in 10.5, so the NRT reader recognises a freed file as the cause of any
  `CorruptIndexException`. `sbt -Dlucene.test.version=10.5.2 test` runs the tests on 10.5.2 (still compiled against
  10.6.1); `LuceneVersionSuite` checks the run is on that version. `sbt conformance/test` runs on 10.6.1 only, as
  lucene-test-framework must match lucene-core.
- **Aspen.** A running Aspen system and an `AspenClient` connected to it. The index's content allocator must be a pool
  (or allocation group) with a Replication or RandomAccessReedSolomon IDA; the metadata allocator may be any.
- **Clocks and pauses.** Hosts' clocks agree well within `leaseExpiry - leaseRenewInterval` (25 s by default, e.g. via
  NTP), and instances are not paused longer than `leaseExpiry` (30 s). Both can be raised through `DirectoryOptions`,
  per instance: each lease carries its holder's expiry and is judged by it.
- **A writer for reclamation.** Deleted files are freed only while an instance holds `write.lock`. An index that is
  only read accumulates no garbage; an index whose writer was closed for good keeps the files deleted by its last
  commits until a writer opens again (or the index is deleted).
- **Local disk (mirror mode).** Each mirror directory needs local disk for about the live index, plus the files of
  older commits and NRT checkpoints that its open readers still hold, plus the next commit's or checkpoint's new files
  while they download. There is no size limit (for a size-bounded local cache, use remote mode with a disk tier), but
  `MirrorOptions.minFreeBytes` sets a free-space floor that downloads and write-throughs do not start below (best
  effort: downloads in flight in this JVM are reserved for, other writers are not; see *The free-space floor*).
  Linux is the supported OS (a local file is removed only when no input of the directory has it open, so it stays
  correct where an mmapped file cannot be unlinked). One directory per (path, index) at a time, even within
  one JVM: a writer and readers opened as separate `AspenDirectory` instances on one host each need their own path
  (the usual setup, readers opened from the writer's directory, shares one). Nothing removes the subdirectories of
  indexes that were deleted or that the host no longer opens: the operator does. A mirror directory's
  `AspenDirectory.open` blocks until the newest commit is local, so it must not run on a thread of a bounded pool
  that the directory's `ExecutionContext` uses.
- **Local disk (disk tier).** A `BlockCache` with a disk tier needs local disk for its `DiskCacheOptions.maxBytes`,
  plus filesystem allocation overhead (not counted: a 512-byte block still takes a filesystem block) and the files of
  writes in progress; one file per block, so a large tier of small blocks is many files (ext4 or XFS handle it; the
  scan at open lists them all, in the background). One tier per path at a time: a second `BlockCache` on a path in
  use, in this JVM (even through a symlink) or another process, fails `DiskCacheInUse`. A path holding anything but a
  tier's files is refused, so a mistyped path never has its files deleted. Linux is the supported OS. Nothing removes
  a tier directory no longer used: the operator does, while no process has it open. The tier is a cache: its
  directory may be deleted whenever no process uses it, and is rebuilt from Aspen as blocks are read.
- **Memory.** The shared block cache holds up to 256 MiB per JVM (`BlockCache.DefaultMaxBytes`), off-heap; pass another
  `BlockCache` in `DirectoryOptions.blockCache` to change it. Warming fills up to `prewarm.maxBytes` (64 MiB) of the
  block cache per warm (concurrent warms add up), evicting older blocks; lower it, or set it to zero, for a small
  cache. Each output buffers `writeBufferSize` (1 MiB).
- **Direct memory.** Off-heap allocation through `java.lang.foreign` counts against `-XX:MaxDirectMemorySize` (verified
  on JDK 25), which defaults to the maximum heap size. It must cover the sum of every `BlockCache`'s `maxBytes` (rounded
  down to whole slots) plus the application's other direct allocations (NIO buffers, Netty and the like); when it does
  not, a slab fails with `OutOfMemoryError`, the cache stops growing for a minute and serves what does not fit as
  heap blocks, so set it explicitly for a large cache. Size a container for the heap, plus the caches' `maxBytes`, plus
  the JVM's own overheads (metaspace, thread stacks, code cache, GC structures, typically a few hundred MiB to 1 GiB or
  more) and other native memory. The off-heap memory is allocated only as the cache fills, so a container's use grows
  toward that sum over time, and a cache never gives memory back while it lives.
- **Crash-only.** Nothing depends on `close`: leases and locks of crashed instances expire, half-written files are
  deleted by the next writer's `IndexFileDeleter` and freed by its reclaimer, an interrupted `AspenIndex.delete`
  resumes when called again, a mirror's half-written local files are deleted at its next `open`, and segments a crash
  left below a log's start are freed at its next bind or trim. An `AspenLog` has no `close`.
- **Logs.** An `AspenLog`'s writer is its only reader: a log has no reader registrations, so no other instance may
  read a log its writer may trim. The owner trims what its commits cover (`trimBefore`), else the log and the replay
  after a takeover grow without bound, and reopens a broken log (or discards the writer and lets the next one replay).
- **Bounded calls.** Each Aspen step of a blocking call is bounded by `ioTimeout` (60 s), and calls of several steps
  wait a small multiple of it; they fail with an `IOException` rather than hang when Aspen is unavailable.
- **Directory contract.** `sbt conformance/test` runs Lucene's own `BaseDirectoryTestCase` (lucene-test-framework
  10.6.1) against `AspenDirectory`, with a 4096-byte chunk and 512-byte blocks so that files span many blocks and
  chunks. Every test passes except two that skip themselves because they need an `FSDirectory` on a local filesystem:
  `testFsyncDoesntCreateNewFiles` (deletes a file behind the directory's back through the filesystem) and
  `testPendingDeletions` (installs a filesystem that refuses deletions, to check how deletions that the filesystem
  refused are emulated). The suite overrides no test; it runs with `reclaimGrace` 0, as the tests check that deleted
  files are freed. `TestAspenMirrorDirectory` runs the same suite in mirror mode (each test's mirror under its temporary
  path), `TestAspenServeFirstMirrorDirectory` in mirror mode with both serve-first options on (`waitOnOpen = false`,
  `showBeforeLocal = true`), and `TestAspenDiskCacheDirectory` in remote mode with a disk tier (one cache for the whole
  suite, a 16 KiB memory tier so that most reads go through the disk tier, and which fails unless the tier served
  blocks); all pass with the same two tests skipped. The main project's tests also run with assertions enabled
  (`-ea`), so Lucene's own assertions check how the library uses it.
- **End-to-end scenarios.** `EndToEndSuite` runs real `IndexWriter`s and `DirectoryReader`s over several
  `AspenDirectory` instances, each with its own lease, on one in-memory Aspen system: readers refreshing while a
  writer commits; a reader open on an old commit that keeps searching correctly while merges delete its files, which
  stay pinned until it closes and are then freed; a writer whose lease stopped renewing being taken over once the lease
  expired, after which its commit (and any retry) fails and only the new writer's `segments_N` exists; and a crashed
  writer whose half-written file is deleted by the next writer's `IndexFileDeleter` and fully freed once its lease
  expired; and a mirror writer with three mirror readers refreshing while it commits, one of them restarted midway on
  the same mirror path (the writer waits for it there) and downloading nothing at reopen, all ending on the writer's
  count; a writer indexing with frequent merges, publishing every 200 ms and committing every 2 s, while two remote and
  two mirror NRT readers refresh, each seeing counts that never decrease and ending on the writer's final, uncommitted
  count; a reader on a checkpoint whose writer rolled back and whose successor reused its segment name `_1`, which
  keeps returning the old documents and then shows the successor's, never reading the other writer's file; and a
  writer that logs 200 operations in an `AspenLog`, applying each once acknowledged, commits after 100 with the log's
  position in its user data and crashes, after which the next writer replays exactly the other 100 and ends on 200
  documents; and four threads indexing under the commit-point recipe (Writing and committing), a commit mid-way and a
  crash while they index, after which the next writer's replay leaves every acknowledged operation in the index; and a
  remote reader with a 64 KiB memory tier and a disk tier, searching an index several times that size, restarted on
  the same disk path, which returns the same results with disk hits and fewer Aspen loads than before the restart.
  `AspenLogSuite` covers the log's rules one by one (group commit, fencing, unknown outcomes, trimming,
  history resets, crashes between steps, the record size limit), `AspenLogReaderSuite` the read-only view (without
  `write.lock`, in mirror mode, its snapshot, resets, trims and `firstRecordIn`), `impl.LogFramesSuite` the layout's
  `first_frame` at each boundary, and `IndexDeletionSuite` that a delete frees every
  log segment and the `logs` tree, and that a forced delete under a live, appending log fences it and leaves nothing of
  it. `MirrorDirectorySuite` covers the mirror's rules one by one, `NrtPublisherSuite`, `NrtReaderManagerSuite` and
  `NrtMirrorSuite` the NRT publisher and the reader manager in remote and mirror mode, and `impl.NrtChoiceSuite` and
  `impl.CheckpointsSuite` the choice rules and the stored record; `impl.DiskBlockFilesSuite`, `impl.DiskTierSuite` and
  `BlockCacheDiskSuite` cover the disk tier (file format and verification, crashes and bad files, eviction races, the
  restart scan, oversized files, failures falling back to Aspen, a disk read that throws), and
  `impl.AspenIndexInputSuite` its use by inputs. A crash is simulated by stopping the lease's renewal without removing
  it or its registrations.

## Open work

- Possible later, not planned: a hybrid mirror mode, a size-limited mirror that keeps its highest-priority files local
  and reads the rest remotely through the disk tier. The disk tier was chosen over it for simplicity of implementation
  and the most benefit for the work; it does not preclude it, should the need arise.
