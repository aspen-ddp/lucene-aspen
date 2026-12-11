# lucene-aspen: Lucene index storage on Aspen

Date: 2026-12-11. Status: design, pending approval.

## Intent

A library that lets Apache Lucene store its index files in Aspen (`../aspen`) instead of on a local file
system. It is partly a demonstration of Aspen as a foundation for higher-level systems, but it is meant to be
the real thing: correct under crashes, host loss and concurrent readers, and fast enough to use.

Lucene is a good fit for Aspen because its files are immutable once written: a file is created, appended to,
closed, and later deleted, never modified. That needs far less than a general-purpose file system
(`../amoebafs`): no in-place writes, no truncation, no POSIX semantics. Aspen's RandomAccessReedSolomon (and
Replication) IDAs give efficient appends and byte-range reads, which is exactly what writing and reading
Lucene files need.

## Goals

- A Lucene `Directory` implementation backed by Aspen, targeting Lucene 10.x (10.6 is checked out at
  `../lucene`), passing Lucene's own `BaseDirectoryTestCase` conformance suite.
- One writer per index (Lucene's own rule), on any host; any number of readers on any hosts.
- Remote readers see changes at **commit** granularity.
- Placement control per index: file metadata and file content go through separate Aspen `ObjectAllocator`s,
  so they can live on different hosts or media.
- Two reader modes over the same storage (see Approaches): direct remote reads with an in-memory block cache
  (built first), and a local mirror served through mmap (built second).
- Crash-only behaviour, as everywhere in Aspen: a writer or reader may die at any moment without corrupting
  the index or leaking storage permanently.

## Non-goals

- **Sharding.** A Lucene shard is a separate index with its own writer. Routing documents to shards and
  searching across them is the application's job (or a host product's). The library offers one index per
  `Directory`; each index's allocators are configured independently, so an application can place shards on
  distinct hosts or media.
- **Zero-code drop-in.** Lucene has no SPI for `Directory`; applications construct one directly. Using this
  library means replacing `FSDirectory.open(path)` with an `AspenDirectory` constructor. Solr
  (`DirectoryFactory`) or OpenSearch (store plugin) adapters may come later as thin wrappers; not now.
- **Near-real-time (NRT) visibility for remote readers.** Not built now, but must not be precluded (see
  "Keeping NRT possible").
- Multiple concurrent writers on one index; mutable files; encryption; Lucene versions before 10.

## Anti-goals (failure even if it "works")

- A reader silently reading wrong or reclaimed data. Every failure to read must surface as an `IOException`.
- A slow, paused or crashed reader blocking the writer, or pinning storage forever.
- A writer that has lost its lock still able to commit (split brain).
- Deviating from the `Directory` contract in ways Lucene's conformance tests or `IndexWriter` would notice.
- Rebuilding AmoebaFS: no general file system machinery.

## Constraints

- Scala 3, built with sbt, using Aspen as a library exactly as AmoebaFS does: `"io.github.aspen-ddp" %%
  "aspen" % "0.6-SNAPSHOT" % "compile->compile;test->test"`, published locally from `../aspen`. Public Aspen API
  only; no code under `io.github.aspen_ddp.aspen`. **Adding public API to Aspen is in scope:** whatever this
  library needs is added to `../aspen` and republished (`sbt publishLocal`), then AmoebaFS, amoeba-disk and
  amoebagraph are re-tested as Aspen's rules require. amoebagraph is under active development, so it is tested
  from a separate, clean branch (a git worktree of its main line), never its working checkout. Copy AmoebaFS's `build.sbt` conventions (Scala version, test options, Aspen's test logging setup).
- Aspen's invariants hold for every transaction (Aspen's root `CLAUDE.md`): the pin rule, each object updated
  at most once per transaction, and every allocated object's pointer stored in another object in the same
  transaction. Collisions are expensive: the design keeps the writer the only frequent updater of shared
  objects.
- Aspen objects have a maximum size (`ObjectAllocator.maxObjectSize`, derived from the pool/group
  `maxSliceSize` and IDA). Lucene files can be many GB (merged segments), so files are split into chunks.
- Content allocators must use RandomAccessReedSolomon or Replication. Classic ReedSolomon fails appends and
  range reads (`AppendNotSupported` / `RangeReadNotSupported`).
- Lucene's I/O API is synchronous; Aspen's is `Future`-based. Blocking on futures in `IndexInput` /
  `IndexOutput` is expected.
- Use Scaffeine for caches and os-lib for local file system work (Aspen's conventions).

## Approaches considered

All approaches share one storage layout (below). They differ in how readers get bytes.

- **A. Remote reads + in-memory block cache.** `IndexInput` reads byte ranges from Aspen, caching blocks in a
  Scaffeine cache and honouring Lucene's `prefetch()` and `ReadAdvice` hints. Instant open, no local disk;
  every cache miss is a network round trip, which hurts random-access structures (HNSW vectors, points).
- **B. Local mirror + mmap.** A reader downloads a commit's files to local disk before exposing that commit,
  then serves reads through Lucene's own `MMapDirectory`. Immutability means a local copy can never be stale.
  Full mmap performance with little new code; needs local disk about the size of the index, and commit
  visibility waits for the download.
- **C. Both, as a per-instance mode over the same storage.** A is needed anyway (fallback, writer reads before
  local copies exist); B is cheap on top of it.
- Rejected: reusing AmoebaFS content trees (built for mutable files, the complexity this avoids); lazy
  chunk-granularity sparse local cache (most complex, little gain over A + B).

**Chosen: C, building A first, then B.**

## Design

### Index identity and configuration

An index is identified by a root KeyValue object (the **index root**) on the metadata allocator. The library
offers:

- `AspenIndex.create(client, name, config)`: allocates the index root and registers it under the name in an
  Aspen registry namespace (`client.prepareRegisterId` / `prepareRegisterObject`, which stores the root's
  pointer, satisfying the store-every-pointer rule). Fails if the name exists.
- `AspenIndex.open(client, name)` / `delete(client, name)`.
- `AspenDirectory` constructed from an opened index plus per-instance options (mode, cache sizes, local mirror
  path, lease timings).

Index config, fixed at creation and stored in the index root: metadata `ObjectAllocatorId`, content
`ObjectAllocatorId`, chunk size (default 8 MiB, never more than the content allocator's `maxObjectSize`; Aspen's object size
limit is about 10 MiB, so chunks are always small and a large file has many of them). Creation
validates the content allocator's IDA when it can be determined and fails fast otherwise at first use.

### Metadata layout (all on the metadata allocator)

The index root holds small singleton keys and pointers to four trees (Aspen TKVLs, KeyValue-object based so
per-key revisions and requirements are available):

| Structure | Key | Value |
|---|---|---|
| root: `config` | | allocators, chunk size, format version |
| root: `fence` | | pointer to the **fence** DataObject (below) |
| root: `writer-heartbeat` | | owner id, last-renewed HLC |
| **file table** | file name | `FileEntry`: file id (UUID), state (`Writing` / `Complete`), length, chunk size, chunk count |
| **chunk map** | file id + chunk index | chunk `DataObjectPointer` |
| **pending deletions** | deletion HLC + file id | the deleted `FileEntry` (its chunks stay in the chunk map until reclaimed) |
| **leases** | instance id | holder description, last-renewed HLC, oldest-open HLC (see Deletion) |

Persisted formats use protobuf in the library's own `.proto` (not Aspen's `codec.proto`), with Aspen values
embedded as bytes in Aspen's encodings, as AmoebaFS does. The format carries a version number.

Chunk pointers live in their own tree rather than inside the `FileEntry`, so file size is not limited by the
size of one KV value (a 5 GB merged segment already has about 640 chunks). An open input reads a file's chunk
pointers as a key range and caches them; the list never changes once the file is `Complete`.

The writer is the only frequent updater of the file table, chunk map and pending-deletions tree; each reader instance
updates only its own lease key. Collisions are therefore rare.

### Writing files (`createOutput`, `IndexOutput`)

- `createOutput(name)`: one transaction inserts a `Writing` entry with `MustNotExist`, giving Lucene's required
  `FileAlreadyExistsException`. `createTempOutput` generates unique names the same way.
- The output buffers writes (default 1 MiB) and flushes each buffer as an Aspen append to the current chunk.
  When a chunk is full, the next buffer goes to a new chunk object, allocated **in the same transaction that
  inserts its pointer into the chunk map** and bumps the entry's chunk count (store-every-pointer rule). This also means a writer crash leaves no
  unreachable chunks: every chunk belongs to an entry.
- `close()` waits for outstanding appends and commits the entry as `Complete` with its final length. After
  `close()` the file is durable and readable from any host, so `sync()` only has to wait for in-flight work
  and `syncMetaData()` is a no-op.
- The output computes Lucene's CRC (`getChecksum`) locally as it writes, as `OutputStreamIndexOutput` does.
- Data appends are **not** fenced by the writer lock (that would make every append touch the index root). A
  stale writer's late appends are harmless: Lucene never reopens a file for writing, a file becomes visible to
  commits only through the fenced `close`, and a reclaimed chunk rejects appends.
- Appends to one chunk are sequential; whether to pipeline buffers is the builder's call, guided by
  benchmarks.
- `Writing` files left by a crashed writer are unreferenced by any commit; Lucene's `IndexFileDeleter` deletes
  unreferenced files when the next `IndexWriter` opens, which sends them through normal deletion.

### Commit, rename and the writer lock

- The writer lock follows amoeba-disk's proven pattern (`Fence.scala`, `OwnerLease.scala` in
  `../amoeba-disk`): a small **fence** DataObject holding an epoch, the owner id and a `released` flag.
- `obtainLock(IndexWriter.WRITE_LOCK_NAME)`: one transaction overwrites the fence with epoch + 1 and the new
  owner id, and writes `writer-heartbeat`, allowed only if the fence is `released` or the heartbeat is older
  than the lock timeout (default 30 s, by HLC; heartbeat read with `settledReader`). The holder renews
  `writer-heartbeat` periodically (default every 5 s). `Lock.ensureValid()` fails once renewal has failed past
  the timeout. `Lock.close()` marks the fence `released`.
- **Fencing:** every writer transaction (create, chunk allocation, close, rename, delete, reclaim) carries a
  a shared revision lock on the fence (`tx.sharedLockRevision`) at the revision the writer took it at, as
  amoeba-disk's `BlockCommitter` does.
  Renewals touch only `writer-heartbeat`, so they do not invalidate in-flight work; a takeover rewrites the
  fence, so every later transaction of the old writer aborts. Split brain is impossible regardless of clocks
  or pauses.
- `rename(src, dest)`: one transaction deletes `src` and inserts `dest` (`MustNotExist`). Lucene commits by
  renaming `pending_segments_N` to `segments_N`, so **a commit is exactly one Aspen transaction**: atomic and
  durable when it returns.

### Reading files: remote mode (built first)

- `listAll()` reads the file table, returning `Complete` entries plus `Writing` entries (Lucene lists
  in-progress files on a local file system too), sorted. `fileLength` returns the entry length (for a
  `Writing` file, the length committed so far is acceptable; the builder confirms against the conformance
  suite).
- `openInput(name)` resolves the entry once; the input then works only on the entry's chunk pointers, so a
  later delete does not affect it. Reads map file offsets to (chunk, range) and use Aspen range reads
  (`readRanges` when a read spans chunks).
- **Block cache:** one per JVM, shared by all `AspenDirectory` instances, keyed by (file id, block index),
  default block 64 KiB, bounded by total bytes (configurable). Since files are immutable, entries never need
  invalidation; they only age out. On-heap byte arrays first; off-heap is a later optimisation.
- `prefetch(offset, length)` starts asynchronous block fetches. `ReadAdvice.SEQUENTIAL` (merges, checksum
  verification) enables read-ahead of larger ranges; `RANDOM` disables it.
- `clone()` and `slice()` share the underlying file state; the input also implements `RandomAccessInput`.
- Remote readers use Lucene's normal refresh (`DirectoryReader.openIfChanged`): it lists the directory and
  finds the newest `segments_N`. Lucene already retries if a commit's file vanishes while opening.

### Deletion and reader leases

Lucene's `IndexFileDeleter` deletes a commit's files as soon as the writer's deletion policy releases it, while
readers on other hosts may still be using them. Content must outlive every reader that might read it, without
letting a dead reader pin storage.

- `deleteFile(name)`: one transaction removes the file-table entry and inserts it into pending deletions,
  keyed by the transaction's HLC time D. The name is gone immediately (`getPendingDeletions()` is empty), which
  is what Lucene expects.
- Every `AspenDirectory` instance (readers and the writer alike) holds a **lease**: it registers before it
  first reads the file table, and renews every few seconds (default 5 s; expiry 30 s). Each renewal records the
  HLC time it was written and the **oldest-open time**: the earliest open stamp of any currently open
  `IndexInput` of that instance (or "none open").
- **Open stamp:** `openInput` records the input as open with stamp T = the client's HLC time taken *before*
  it reads the entry, and only then reads the entry and its chunk map with `client.settledReader` (never from a
  cache), so the read reflects every transaction already committed at T. Taking T first keeps the stamp
  conservative: it can only be earlier than the read, never later.
- A deleted file with deletion time D may be **reclaimed** when every lease either has expired, or was renewed
  after D + M and has no input stamped at or before D + M, where the margin M (default: Aspen's transaction
  horizon, 20 s) absorbs the gap between a delete's HLC time and when its result becomes visible to settled
  reads. The builder verifies against Aspen's settled-read guarantees that M is sufficient; if a needed
  guarantee or timestamp is not available through Aspen's public API, it is added to Aspen. The reasoning: an input opened after D cannot reference the
  file (its name was already gone), so only inputs opened before D matter, and a renewal after D reports them.
- **Reclaimer:** runs in the writer's directory instance (the only writer), periodically and when the writer
  opens. It scans pending deletions oldest first, checks the rule against the leases, and frees chunks
  (refcount to zero) and removes the pending entry in batched transactions. It also removes expired leases. If
  no writer runs, nothing new is deleted, so nothing needs reclaiming.
- A reader that cannot renew past expiry (long pause, partition) has lost its guarantee. It marks itself
  **lease-lost**: subsequent reads that fail because a chunk is gone (Aspen `InvalidObject`) are reported as an
  `IOException` naming the lost lease, never as other data. On recovering connectivity it registers a new
  lease; the application reopens its `DirectoryReader`.

### Local mirror mode (built second)

An `AspenDirectory` option: a local cache path.

- **Reader:** `listAll()` hides any `segments_N` whose referenced files (from parsing that commit with
  `SegmentInfos.readCommit`) are not all downloaded yet, and starts their download in the background. Lucene's
  normal refresh therefore only ever sees fully local commits, with no application change. `openInput` of a
  local file delegates to an internal `MMapDirectory` over the cache path; anything else falls back to remote
  mode.
- **Writer:** writes through to the local cache as well as to Aspen, so merges read locally.
- Local files are keyed by file id (not name), written to a temp name and renamed when complete, so a crashed
  download is never mistaken for a complete one. A local file is removed once its name is gone from the file
  table and no local input has it open. Local disk is otherwise unbounded (about the size of the live index).
- Lease rules are unchanged: a mirrored reader still holds a lease covering its open inputs. **A download in
  progress counts as an open input**, stamped the same way. If a commit's download fails because a file was
  deleted meanwhile, that commit is abandoned (never exposed) and the reader waits for a newer one.

### Closing and deleting

- `Directory.close()` releases its lease and, for a writer, the lock, explicitly and best-effort. Being
  crash-only, nothing depends on it: an unreleased lease or lock simply expires.
- `AspenIndex.delete(name)` refuses while live leases exist (unless forced). It marks the index root
  `deleting` (opens then fail), frees all chunks, chunk map, trees and leases in batched transactions, and
  unregisters the name last. A crash midway leaves the name registered and `deleting`; calling `delete` again
  resumes. No separate sweeper is needed.

### Keeping NRT possible

Nothing here is commit-specific except Lucene's own `segments_N` lookup: files are readable from any host as
soon as they are closed, and the lease rule is about open files, not commits. A future NRT option would have
the writer publish a flushed `SegmentInfos` (bytes plus file list) under a new index-root key, with a reader-side
`ReferenceManager` opening it via `DirectoryReader.open(directory, segmentInfos, ...)`, as Lucene's
`replicator` module does. No storage or lease change is needed.

### Design record

The repository keeps `docs/Design.md`: the design as implemented (storage model, transactions, deletion and
leases, reader modes, trade-offs, suitable and unsuitable workloads, operational requirements), modelled on
`../amoebagraph/docs/Design.md`. Its `CLAUDE.md` requires every important design decision, and every change
affecting what `Design.md` describes, to update it in the same change. This spec records how the design was
decided; where they differ, `Design.md` and the code are current.

### Testing

- Lucene's `BaseDirectoryTestCase` (from `lucene-test-framework`): a Java (or Scala) subclass running against
  an in-memory Aspen system from Aspen's test fixtures (`IntegrationTestSuite`, `TestNetwork`). The framework
  is JUnit + randomizedtesting, so sbt needs a JUnit runner alongside ScalaTest.
- ScalaTest integration tests in Aspen's fixtures for: writer lock and fencing (stolen lock aborts the old
  writer's commit), crash mid-write (orphaned `Writing` files cleaned up), deletion with leases (a reader's open
  file survives deletion until its lease releases it; an expired lease does not pin storage; lease-lost
  reporting), multi-chunk files, block cache and prefetch, mirror mode hiding incomplete commits.
- An end-to-end test: one `IndexWriter` indexing and committing while several `DirectoryReader`s on separate
  Aspen clients refresh and search.

## Calls made in this design (not decided by the user)

- Scala 3 and AmoebaFS's build conventions; package `io.github.aspen_ddp.lucene`.
- Index named through Aspen's registry, with create/open/delete helpers.
- Chunked file layout with 8 MiB default chunks (under Aspen's ~10 MiB object limit) and 1 MiB append buffers.
- Lease-based deletion instead of a fixed grace period (a fixed period breaks long-lived readers silently).
- Writer fencing via amoeba-disk's fence object and `tx.sharedLockRevision`, with a separate heartbeat key.
- Reclaimer runs in the writer instance.
- Chunk pointers in a separate chunk-map tree, so file size has no metadata cap.
- Data appends unfenced; everything that makes a file visible is fenced.
- Lease open stamps taken before a settled read, with a margin of the transaction horizon.
- Mirror downloads count as open inputs; a commit whose files vanish mid-download is skipped.
- Explicit best-effort release on close; resumable index delete with no sweeper.
- Mirror mode hides commits whose files are not yet local.
- All timings (lease renew/expiry, lock timeout, block size, cache size) are configurable with the defaults
  above.

## Left to the builder

- Exact protobuf schemas, class structure, and how futures are awaited.
- Whether `IndexOutput` pipelines appends; block cache internals (on-heap first).
- Reclaimer batch sizes and scheduling; how lease and heartbeat renewal threads are run.
- Which Aspen public API additions are needed, if any.
- Whether Aspen type registrations are needed (e.g. TKVL root managers), following AmoebaFS's
  `StaticTypeRegistry` if so.
- Whether `fileLength` on a `Writing` file and other edge cases need adjustment to pass the conformance suite.
