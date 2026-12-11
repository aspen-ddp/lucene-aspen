# lucene-aspen Design

This document describes lucene-aspen as it is implemented: how it stores Lucene indexes in Aspen, how commits and
deletions work, the trade-offs behind those choices, the workloads it suits, and the ones it does not. It is kept up to
date with the code (see `CLAUDE.md`). The dated specs in `docs/superpowers/specs/` record how each part was decided;
where they and this document differ, this document and the code are current.

**Status:** being built. A section or subsection describing the approved design
(`docs/superpowers/specs/2026-12-11-lucene-aspen-design.md`) is marked *(planned)* until its part is built. Implemented
so far: index creation and opening (Storage model, "Indexes").

## What it is

A Lucene `Directory` implementation backed by Aspen, a distributed transactional object store, used as a Scala 3
library with Lucene 10.x. Lucene files are immutable once written, so the library needs only appends, byte-range reads
and atomic metadata changes, all of which Aspen provides. One writer per index, on any host; any number of readers on
any hosts, seeing changes at each commit.

Not included: sharding (one index per `Directory`; the application shards), a zero-code drop-in (Lucene has no
`Directory` SPI), near-real-time visibility for remote readers (kept possible), multiple writers per index.

## Storage model

### Indexes

Each index is named, registered in Aspen's registry (namespace `lucene-aspen`), and has a root KeyValue object on the
index's metadata allocator. `AspenIndex.create` makes the name, the root and its registration in one transaction, so a
taken name fails `IndexNameInUse` and no name resolves to nothing; `AspenIndex.open` fails `NoSuchIndex` for an unknown
name and for an index whose state is `Deleting`.

The root holds `config` (the configuration below), `state` (`Active`, or `Deleting` while the index is being deleted)
and one empty tiered key-value list (ordered by unsigned bytes, nodes on the metadata allocator) under each of the keys
`files`, `chunks`, `pending`, `leases` and `locks`.

The configuration, fixed at creation, names a metadata allocator and a content allocator and a chunk size. The default
chunk size is 8 MiB; the stored chunk size is the requested one capped at the content allocator's `maxObjectSize` (about
10 MiB in Aspen by default, less when the pool's slice size is limited). The content allocator must be able to append and
read byte ranges: its IDA must be Replication or RandomAccessReedSolomon, else creation fails `UnsupportedContentIda`
(as it does when no positive chunk size fits). For a pool, or an allocation group with an exact-match IDA, this is checked
at creation; for a group without a fixed IDA it is only discovered by the first append. Separate allocators let file
metadata and file content live on different hosts or media.

### Files and chunks *(planned)*

A file's content is a sequence of chunk DataObjects on the content allocator. Metadata, on the metadata allocator:

| Structure | Key | Value |
|---|---|---|
| root `config`, `state` | | allocators, chunk size; `Active`/`Deleting` |
| locks | lock name | pointer to the lock's fence DataObject (epoch, owner instance, released) |
| file table | file name | file id, state (`Writing`/`Complete`), length, chunk size, chunk count, readers object pointer |
| chunk map | file id + chunk index | chunk pointer |
| pending deletions | deletion HLC + file id | the deleted file entry, reclaim phase (`Pending`/`Freeing`) |
| leases | instance id | holder, last-renewed HLC, open floor |

Each file has a readers object, a small KeyValue object listing the directory instances that have it open. Every
chunk except a file's last is full, so the chunk for an offset is a division.

## Writing and committing *(locks and output built)*

- `createOutput` inserts a `Writing` entry (must not exist). Writes are buffered (1 MiB) and appended to the current
  chunk; a new chunk is allocated in the transaction that adds it to the chunk map. `close` marks the entry `Complete`,
  after which the file is durable and readable everywhere, so `sync` only waits and `syncMetaData` is a no-op.
- Each lock is a fence object, as in amoeba-disk (`Fence.obtain`, `AspenLock`). Its first use allocates the fence
  DataObject (epoch 0, released) and inserts its pointer under the lock's name in the `locks` tree in one transaction
  (`requireDoesNotExist`); a racing first use re-reads and uses the winner's. Taking the lock overwrites the fence with
  `epoch + 1`, the instance id and `released = false`, requiring the revision read, so two racing takeovers cannot
  both win. A takeover is allowed when the fence is released or the owner's instance lease is absent or expired
  (`LeaseManager.isExpired`, the lease is the heartbeat), judged from settled reads; otherwise it fails
  `LockObtainFailedException`. The holder keeps the revision its takeover committed at. An unknown outcome is
  recognised by the fence being owned by this instance at the epoch written.
- `ensureValid` settled-reads the fence: a revision other than the holder's, or a lost lease, is `WriterFenced`; a read
  that fails or times out is an `IOException`. `close` overwrites the fence with `released = true` at the holder's
  revision, so the next writer need not wait out the lease; if the fence has moved (taken over) it does nothing, and a
  second `close` does nothing. Only `write.lock` fences transactions. Every metadata-changing writer
  transaction takes a shared revision lock on the fence (`FenceHolder.guard`), so a writer that lost the lock can change
  nothing. Data appends are not fenced; they are harmless since only a fenced `close` makes a file visible.
- `AspenIndexOutput` buffers `writeBufferSize` bytes. A flush appends to the current chunk (`tx.append` at the
  `AppendPosition` held, re-read after the first chunk's allocation) and splits at buffer and chunk boundaries, so no
  append exceeds the chunk size and none is empty. The first bytes of each new chunk are the allocation's initial
  content, in one fenced transaction that also calls `FileTable.prepareAddChunk` (chunk key, `chunkCount + 1`, length
  so far). Both are retried by `LeaseManager.retrying`. After an unknown outcome a new chunk is recognised by its chunk
  key existing, an append by `readAppendPosition` showing the revision of an attempted transaction. Appends are not
  fenced; a fenced writer fails `WriterFenced` fast on the next chunk or `close`. A content IDA that cannot append is
  `UnsupportedContentIda`. Flush and `close` block (bounded by `ioTimeout`); a failed flush breaks the output, so later
  writes and `close` throw `IOException` and the entry stays `Writing`. `close` flushes and completes the entry.
- `rename` is one transaction, so a Lucene commit (`pending_segments_N` to `segments_N`) is one atomic Aspen
  transaction.

## Reading

**Remote mode (implemented: `AspenIndexInput`, `ChunkReader`, `BlockCache`).**

- `AspenIndexInput.open` looks up the entry (reads bounded by `ioTimeout`), registers in the file's readers object
  (`LeaseManager.register`), then reads the chunk pointers of chunks `0 until chunkCount` of the entry it looked up.
  From then on the input reads only those chunks, so a later delete or rename does not affect it. A missing entry, or a
  readers object already freed (the file was deleted and reclaimed), is `NoSuchFileException`; any other failure,
  a timeout or an unavailable cluster included, is an `IOException`, so an outage never looks like a missing file. If
  anything fails after the registration, it is released before the failure is thrown. The input's length is the entry's length as looked up, so a file still `Writing` is
  readable up to the length its entry had committed then (appends to the current chunk do not update the entry, so
  that may be less than the bytes appended).
- Files are read in blocks of `blockSize` (default 64 KiB) of one chunk: block `b` of chunk `c` is the chunk's bytes
  `[b * blockSize, (b + 1) * blockSize)`, the last block of a chunk short where it ends; no block spans chunks. A block
  is read with `readRange`; when one read needs several blocks of a chunk, those not cached are read with one
  `readRanges`. A block shorter than the entry says is an `IOException`.
- **Block cache:** `BlockCache.shared`, one per JVM (256 MiB, `BlockCache.DefaultMaxBytes`), unless
  `DirectoryOptions.blockCache` names another. A Caffeine async cache keyed by (file id, chunk, offset in the chunk,
  length), weighted by block bytes. A key names exact bytes, so directories with different block sizes can share the
  cache, and the short last block an input of a `Writing` file read is never given to an input opened after the file
  grew. Concurrent misses of a block share one Aspen read; a failed load is removed before any caller sees the
  failure, so the next read retries. Written bytes never change and file ids are never reused, so blocks are never
  invalidated, only evicted.
- An input holds the bytes of its current block, so `readByte` and short reads copy from it without a cache lookup.
  A read of more than a block reads all its blocks at once through the cache. Reads block the caller, bounded by
  `ioTimeout`; every failure is an `IOException`.
- **Read-ahead:** an input opened with `DataAccessHint.SEQUENTIAL` or a merge context (`updateIOContext` changes it)
  starts loading the `readAheadBlocks` (default 8) blocks after each block it loads, without waiting.
  `prefetch(offset, length)` starts loading the blocks covering the range that are not cached. `isLoaded` is unknown.
- `clone()` and `slice()` share the master's file state and registration. Only the master's `close` unregisters (best
  effort: a failure is logged, never thrown; a registration whose removal failed stays held, keeping the file, until
  the instance's lease ends). A clone or slice that needs a block after the master closed throws `AlreadyClosedException`.
  The input implements `RandomAccessInput` (little-endian, positions relative to the input).
- A read of a chunk that Aspen proves deleted (`InvalidObject`) is `LeaseLost` when the instance's lease may have
  been reclaimed (`LeaseManager.isLost`, or the registration was made under an earlier lease generation), otherwise an
  `IOException` naming the file and chunk. It is never other data.

**Local mirror mode *(planned)*:** a reader downloads a commit's files to local disk before `listAll` reveals that
commit, then reads them through `MMapDirectory`. The writer writes through to its local copy.

Readers refresh with Lucene's normal `DirectoryReader.openIfChanged`.

## Deletion and reader leases *(planned)*

*Built so far: instance leases, per-file registrations (`LeaseManager`) and the `LeaseLost` reporting of reads
(`AspenIndexInput`, see "Reading"). The reclaimer and `deleteFile` are still planned, so this section stays planned
until the reclaimer lands.*

**Implemented.** Each instance has one lease key in the `leases` tree: `LeaseState(instanceId, holder, renewedAt,
openFloor)`. `start` inserts it and a daemon scheduler (one per manager) renews it every `leaseRenewInterval`;
renewal failures are logged and retried at the next interval. A renewal writes the key under its read revision (the
pin), so it never collides with `files` writes. If the key is gone (the reclaimer removed it as expired) it is
re-inserted and `generation` is incremented; registrations of an earlier generation are tainted. An instance is
*lost* when no renewal began within `leaseExpiry` on the monotonic clock. `stop` deletes the key, best effort.

A registration is the key `readerKey(instanceId, seq)` in the file's readers object. Sequence numbers are per
instance, start at 0 and are never reused. Opens of one file in an instance share one key (a local count, with
`register` and `unregister` of a file id run one at a time): the first open inserts it (`DoesNotExist`, marked
replay-safe because a replay after the close is below the open floor), the last close deletes it under its key
revision. The sequence is in the in-memory open set before its insert is sent and leaves it only after its delete
committed; the renewal computes `openFloor` (lowest open sequence, else the next unused one) from that set under the
same lock, so the floor never rises above a key that may exist. If an insert fails with an unknown outcome or a delete
fails, the sequence stays in the open set (the floor stays low) rather than risk that. Registering in a readers
object that has been freed fails `NoSuchFileException`.

**Planned.** The rest, as described below.

`deleteFile` removes the name at once and moves the entry to pending deletions. A file's content is freed only
when no instance has it open, decided by transactions colliding rather than by clocks:

- Opening a file inserts the instance's key (instance id + open sequence) into the file's readers object; the
  last close removes it. Nothing per file is renewed.
- Each instance renews one lease key every 5 s (expiry 30 s), carrying its open floor: registrations below it are
  closed, so a replayed registration cannot pin a file.
- The writer's reclaimer removes registrations of expired leases or below their floor, then, if the readers object
  is empty, frees it under a `FullContentLock` on its empty content. A reader that registered first makes that
  fail; one that tries afterwards finds the object gone and gets `NoSuchFileException`, which Lucene retries.
  The chunks are then freed in batches.
- A reader whose lease expired reports reads of reclaimed chunks as errors, never as other data.

## Key trade-offs

*(Filled in as parts are implemented.)*

## Ideal use cases

*(Filled in as parts are implemented.)*

## Where it is not appropriate

*(Filled in as parts are implemented.)*

## Operational requirements

*(Filled in as parts are implemented.)*

## Open work

- Near-real-time publishing of flushed segments to remote readers.
- Solr `DirectoryFactory` / OpenSearch store plugin adapters.
- Off-heap block cache.
