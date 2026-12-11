# lucene-aspen Core (remote reader mode) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A Lucene 10.6 `Directory` backed by Aspen: one fenced writer, any number of readers reading remotely
through a block cache, safe deletion through reader leases, passing Lucene's `BaseDirectoryTestCase`.

**Architecture:** Each index is a registered root KeyValue object holding config and four TKVL trees (files,
chunks, pending deletions, leases) plus a locks tree. Files are sequences of fixed-size chunk DataObjects written
by appends. Every `AspenDirectory` instance holds a lease (a DataObject of its own, renewed by overwrite); the
writer's lock is an amoeba-disk-style fence whose revision every writer metadata transaction shared-locks; a
reclaimer in the writer frees deleted files once no lease can still reference them.

**Tech Stack:** Scala 3.7.3, sbt 1.11.6, Aspen 0.6-SNAPSHOT (publishLocal), Lucene 10.6.1 (`lucene-core`,
`lucene-test-framework`), ScalaTest 3.2.18, ScalaPB via sbt-protoc 1.0.7, Scaffeine (from Aspen), JDK 25.

**Spec:** `docs/superpowers/specs/2026-12-11-lucene-aspen-design.md`. Read it, `CLAUDE.md`, and Aspen's root
`CLAUDE.md`, `client/CLAUDE.md` and `client/tkvl/CLAUDE.md` before starting.

**Scope:** This plan covers everything in the spec except **local mirror mode**, which gets its own plan once
this one has landed (it builds on the remote input, leases and file table here).

## Spec refinements made in this plan

These keep the spec's behaviour but change how it is stored. Each task that implements one updates
`docs/Design.md` accordingly.

- **Leases are per-instance DataObjects.** The leases tree maps instance id → the pointer of that instance's
  lease DataObject. Renewal overwrites only its own object, so many readers renewing never contend on a tree node.
- **The writer's heartbeat is its lease.** There is no `writer-heartbeat` key: the fence names the owner's
  instance id, and a takeover is allowed when the fence is `released` or the owner's lease has expired.
- **Locks live in a locks tree** (lock name → fence DataObject pointer, created on first use), because Lucene
  and its conformance tests obtain locks under arbitrary names. Only `IndexWriter.WRITE_LOCK_NAME`
  (`write.lock`) fences metadata transactions.
- **Chunks are fixed size:** every chunk except a file's last holds exactly the index's effective chunk size, so
  offset → chunk is a division.

## Global Constraints

- Package root `io.github.aspen_ddp.lucene` (public API), internals in `io.github.aspen_ddp.lucene.impl`. No code
  under `io.github.aspen_ddp.aspen`.
- Every Aspen transaction: contains a pin or a `tx.replaySafe(reason)` with a true reason; updates each object at
  most once; stores the pointer of every object it allocates in another object in the same transaction.
- Every metadata-changing transaction of an instance holding `write.lock` calls
  `tx.sharedLockRevision(fencePointer, fenceRevision)`. Data appends are not fenced.
- Retried transactions recognise their own committed attempt after `TransactionOutcomeUnknown` (Aspen
  `client/CLAUDE.md`, "Transaction outcomes").
- Defaults (exact): chunk size 8 MiB (`8 * 1024 * 1024`), capped at the content allocator's `maxObjectSize`;
  write buffer 1 MiB; block size 64 KiB; lease renew 5 s; lease expiry 30 s; reclaim margin 20 s; lock takeover
  when the owner's lease is expired (30 s); registry namespace `"lucene-aspen"`.
- Content allocators must be `Replication` or `RandomAccessReedSolomon`; anything else fails creation with
  `UnsupportedContentIda`.
- Every failure surfaced through Lucene's API is an `IOException` (or Lucene's documented subclasses:
  `NoSuchFileException`, `FileAlreadyExistsException`, `LockObtainFailedException`, `AlreadyClosedException`,
  `EOFException`). No Aspen exception escapes. No call blocks forever: blocking waits use `ioTimeout` (default
  60 s) and reads use `client.withReadTimeout(ioTimeout)` or `settledReaderBy`.
- Persisted records are protobuf in `src/main/protobuf/lucene_aspen.proto` (must not import Aspen's
  `codec.proto`); Aspen values inside are bytes in Aspen's encodings; every record carries `format_version = 1`.
- Scala 3 quiet syntax; Scaffeine for caches; os-lib for local files. Crash-only: anything released on close also
  expires.
- After any Aspen change: `sbt publishLocal` in `../aspen`, then `sbt test` in AmoebaFS, amoeba-disk and a clean
  amoebagraph worktree of its main line (never its working checkout).
- Each task updates `docs/Design.md` for the part it builds and removes that part's *(planned)* mark.

## Review Focus

1. **Many readers renewing leases while the writer commits** — writer transactions must not abort from lease
   traffic. Test in Task 4 (`renewals of 20 instances do not disturb file table writes`).
2. **Content allocator whose `maxObjectSize` is below 8 MiB** — chunk size must be capped and files still
   round-trip. Test in Task 3 (`chunk size is capped by the content allocator`) and Task 7.
3. **Aspen slow or unavailable** — Lucene calls must fail with `IOException` within `ioTimeout`, never hang. Test
   in Task 2 (`await maps timeouts and Aspen errors to IOException`).
4. **Another writer takes over mid-commit** — the old writer's `commit()` must throw and must not publish
   `segments_N`. Test in Task 12 (`stolen lock aborts the old writer's commit`).
5. **A long-lived reader across many commits and merges** — its open commit keeps reading correct bytes while the
   reclaimer runs. Test in Task 12 (`long-lived reader survives merges and reclamation`).

---

### Task 1: Project scaffolding and test base

**Files:**
- Create: `build.sbt`, `project/build.properties`, `project/protoc.sbt`, `.gitignore`,
  `src/main/protobuf/lucene_aspen.proto` (package declaration only),
  `src/test/scala/io/github/aspen_ddp/lucene/LuceneAspenSuite.scala`,
  `src/test/scala/io/github/aspen_ddp/lucene/AspenBoundarySuite.scala`,
  `src/test/scala/io/github/aspen_ddp/lucene/FixtureSmokeSuite.scala`

**Interfaces:**
- Produces: `abstract class LuceneAspenSuite extends IntegrationTestSuite` with
  `override def testIda = RandomAccessReedSolomon(5, 3, 4, 64)`,
  `def blockingly[T](fn: => T): Future[T]` (= `Future(blocking(fn))(using ExecutionContext.global)`, the
  AmoebaFS pattern for blocking calls in async suites), and `def poolAllocatorId: ObjectAllocatorId =
  PoolObjectAllocatorId(radicle.poolId)`. Later tasks add helpers here.

- [ ] **Step 1:** Write `build.sbt` copying AmoebaFS's conventions: `scalaVersion := "3.7.3"`, organization
  `io.github.aspen-ddp`, name `lucene-aspen`, version `0.1-SNAPSHOT`, Aspen `0.6-SNAPSHOT` as
  `"compile->compile;test->test"`, `"org.apache.lucene" % "lucene-core" % "10.6.1"`, ScalaTest 3.2.18,
  `PB.targets := Seq(scalapb.gen(flatPackage = true, scala3Sources = true) -> (Compile / sourceManaged).value)`,
  the two `Test / testOptions` lines from AmoebaFS (`-W 10 5` and `TestLoggingConfig`). `project/build.properties`:
  `sbt.version=1.11.6`. `project/protoc.sbt` as amoebagraph's. `.gitignore`: `target/`, `project/target/`,
  `project/project/`, `.bsp/`.
- [ ] **Step 2: Write tests.** `FixtureSmokeSuite`: `atest("RARS pool supports append and range read")`
  allocates a DataObject with 100 bytes through `client.getAllocator(poolAllocatorId)` in a transaction made with
  `TestTransactions.replaySafe(client.newTransaction())` (as Aspen's `AppendIntegrationSuite` does), appends 50 bytes,
  then `readRange(ptr, 90, Some(20))` returns bytes 90–109. `AspenBoundarySuite`: no source file under
  `src/main` declares a package starting `io.github.aspen_ddp.aspen`.
- [ ] **Step 3:** Run `cd ../aspen && sbt publishLocal`, then `sbt test`. Expected: both suites PASS.
- [ ] **Step 4: Commit** `build: scaffold lucene-aspen sbt project and test base`.

### Task 2: Records, keys and blocking helper

**Files:**
- Modify: `src/main/protobuf/lucene_aspen.proto`
- Create: `src/main/scala/io/github/aspen_ddp/lucene/impl/Records.scala`,
  `src/main/scala/io/github/aspen_ddp/lucene/impl/Keys.scala`,
  `src/main/scala/io/github/aspen_ddp/lucene/impl/Blocking.scala`,
  `src/main/scala/io/github/aspen_ddp/lucene/Errors.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/impl/RecordsSuite.scala`,
  `src/test/scala/io/github/aspen_ddp/lucene/impl/BlockingSuite.scala`

**Interfaces:**
- Produces (Scala case classes, each with `toArray: Array[Byte]` and companion `fromArray(arr): T`, backed by
  the protobuf messages of the same name):
  - `IndexConfigRecord(metadataAllocator: ObjectAllocatorId, contentAllocator: ObjectAllocatorId, chunkSize: Int)`
  - `IndexState` enum `Active | Deleting`
  - `FileEntry(fileId: UUID, state: FileState, length: Long, chunkSize: Int, chunkCount: Int)`; `FileState` enum
    `Writing | Complete`
  - `FenceState(epoch: Long, owner: UUID, released: Boolean)`; `FenceState.Initial = FenceState(0, UUID(0,0), true)`
  - `LeaseState(instanceId: UUID, holder: String, renewedAt: HLCTimestamp, oldestOpen: Option[HLCTimestamp])`
    (HLC stored as `asLong`)
- `object Keys`: `RootConfig = Key("config")`, `RootState = Key("state")`, `FilesTree = Key("files")`,
  `ChunksTree = Key("chunks")`, `PendingTree = Key("pending")`, `LeasesTree = Key("leases")`,
  `LocksTree = Key("locks")`; `fileKey(name: String): Key` (UTF-8); `chunkKey(fileId: UUID, index: Int): Key`
  (16 bytes UUID big-endian + 4 bytes index big-endian); `chunkRange(fileId): (Key, Key)` (start inclusive, end
  exclusive); `pendingKey(deletedAt: HLCTimestamp, fileId: UUID): Key` (8 bytes `asLong` big-endian + UUID);
  `leaseKey(id: UUID) = Key(id)`; `lockKey(name: String)`. All trees use `ByteArrayKeyOrdering`.
- `object Blocking`: `def await[T](f: Future[T], timeout: FiniteDuration, what: String): T` — throws
  `IOException` (message includes `what`) on `TimeoutException`, Aspen `ReadError`/`TransactionError`s and any
  other non-IOException; rethrows `IOException`s unchanged.
- `Errors.scala` (public): `class IndexNameInUse(name)`, `NoSuchIndex(name)`, `UnsupportedContentIda(ida)`,
  `IndexInUse(name, liveLeases: Int)`, `WriterFenced(msg)`, `LeaseLost(msg)` — all extend `java.io.IOException`.

- [ ] **Step 1: Write failing tests.** `RecordsSuite`: round-trip of each record; `chunkKey(id, 1) <
  chunkKey(id, 2) < chunkKey(id, 256)` under `ByteArrayKeyOrdering`; every `chunkKey(id, i)` lies in
  `chunkRange(id)` and keys of another UUID do not; `pendingKey(t1, a) < pendingKey(t2, b)` when `t1 < t2`.
  `BlockingSuite` (`await maps timeouts and Aspen errors to IOException`): a never-completing future with 50 ms
  timeout throws `IOException`; a failed future with `TransactionAborted`-like error throws `IOException`; a
  failed `NoSuchFileException` is rethrown as itself.
- [ ] **Step 2:** `sbt 'testOnly *RecordsSuite *BlockingSuite'` — FAIL (not defined).
- [ ] **Step 3:** Implement the proto messages and Scala wrappers above.
- [ ] **Step 4:** Same command — PASS.
- [ ] **Step 5: Commit** `feat: persisted records, key encodings and blocking helper`.

### Task 3: Index create / open

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/AspenIndex.scala`,
  `src/main/scala/io/github/aspen_ddp/lucene/IndexConfig.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/AspenIndexSuite.scala`

**Interfaces:**
- Produces:
  - `final case class IndexConfig(metadataAllocator: ObjectAllocatorId, contentAllocator: ObjectAllocatorId,
    chunkSize: Int = IndexConfig.DefaultChunkSize)`; `IndexConfig.DefaultChunkSize = 8 * 1024 * 1024`
  - `object AspenIndex`: `RegistryNamespace = "lucene-aspen"`;
    `def create(client: AspenClient, name: String, config: IndexConfig)(using ExecutionContext): Future[AspenIndex]`;
    `def open(client: AspenClient, name: String)(using ExecutionContext): Future[AspenIndex]`
  - `final class AspenIndex(val client: AspenClient, val name: String, val root: KeyValueObjectPointer,
    val config: IndexConfigRecord)` with `def files / chunks / pending / leases / locks: TieredKeyValueList`
    (each `new TieredKeyValueList(client, new KVObjectRootManager(client, Keys.X, root))`) and
    `def contentAllocator: Future[ObjectAllocator]`, `def metadataAllocator: Future[ObjectAllocator]`.
  - Test helper added to `LuceneAspenSuite`: `def newIndex(name: String = testName, chunkSize: Int = 4096):
    Future[AspenIndex]` using `poolAllocatorId` for both allocators.

- [ ] **Step 1: Write failing tests** in `AspenIndexSuite`:
  - `create then open returns the same root and config`
  - `create with a taken name fails IndexNameInUse`
  - `open of an unknown name fails NoSuchIndex`
  - `chunk size is capped by the content allocator` — in a separate suite
    `src/test/scala/io/github/aspen_ddp/lucene/CappedChunkSuite.scala` overriding
    `testPoolMaxSliceSize = Some(1024 * 1024)` (pool limits are per suite); created config's
    `chunkSize == min(8 MiB, contentAllocator.maxObjectSize.get)`.
  - `classic ReedSolomon content allocator fails UnsupportedContentIda` — `testIdaFor` returns
    `ReedSolomon(5, 3, 4)` for this test.
- [ ] **Step 2:** `sbt 'testOnly *AspenIndexSuite'` — FAIL.
- [ ] **Step 3:** Implement following amoebagraph's `GraphDatabase.create` (one `client.transact`:
  `prepareRegisterId`, allocate root KV object with `config`, `state = Active` and an empty
  `Root(0, ByteArrayKeyOrdering, None, NodeAllocator(client, List(metadataAllocatorId -> nodeSize)))` per tree key,
  `prepareRegisterObject`; map `KeyAlreadyExists` to `IndexNameInUse`; retry `TransactionAborted` up to 5 times;
  on Unknown check the registry). IDA check: for `PoolObjectAllocatorId` read `client.getStoragePool(id).ida`;
  for a group, read its state's IDA when `ExactMatch`; otherwise defer the check to the first append (which
  fails with `AppendNotSupported`, mapped to `UnsupportedContentIda`).
- [ ] **Step 4:** Same command — PASS.
- [ ] **Step 5:** Update `docs/Design.md` "Indexes" (implemented). **Commit** `feat: create and open named indexes`.

### Task 4: Leases

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/DirectoryOptions.scala`,
  `src/main/scala/io/github/aspen_ddp/lucene/impl/LeaseManager.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/impl/LeaseManagerSuite.scala`

**Interfaces:**
- Produces:
  - `final case class DirectoryOptions(leaseRenewInterval: FiniteDuration = 5.seconds, leaseExpiry: FiniteDuration
    = 30.seconds, reclaimMargin: FiniteDuration = 20.seconds, reclaimInterval: FiniteDuration = 10.seconds,
    writeBufferSize: Int = 1024 * 1024, blockSize: Int = 64 * 1024, readAheadBlocks: Int = 8,
    ioTimeout: FiniteDuration = 60.seconds, holder: String = <local host name>, blockCache: BlockCache =
    BlockCache.shared)` (BlockCache arrives in Task 8; until then omit that field and add it there).
  - `final class LeaseManager(index: AspenIndex, options: DirectoryOptions, monotonicNanos: () => Long =
    System.nanoTime)(using ExecutionContext)`:
    `val instanceId: UUID`; `def start(): Future[Unit]` (registers: allocate lease DataObject + insert
    `leaseKey(instanceId)` → pointer in one transaction, then schedules renewals on its own daemon
    `ScheduledExecutorService`); `def renewNow(): Future[Unit]`; `def openStamp(): OpenToken` and
    `def closeStamp(t: OpenToken): Unit` where `final case class OpenToken(id: Long, stamp: HLCTimestamp,
    generation: Long)`; `def generation: Long` (incremented on re-registration); `def isLost: Boolean`;
    `def stop(): Future[Unit]` (stops renewing, removes its tree entry and frees its object, best effort).
  - `object LeaseManager`: `def readAll(index: AspenIndex, reader: ObjectReader): Future[List[LeaseState]]` and
    `def isExpired(l: LeaseState, now: HLCTimestamp, expiry: FiniteDuration): Boolean`
    (`now - l.renewedAt > expiry`).
- Rules (spec, "Deletion and reader leases"): `openStamp` takes `HLCTimestamp.now` and adds the token to the open
  set **under one lock**; a renewal takes `renewedAt = HLCTimestamp.now` and snapshots `oldestOpen` under the same
  lock, then overwrites the lease object at its last revision. Lost = no successful renewal began within
  `leaseExpiry` (monotonic clock). If the lease object is gone (renewal fails with an InvalidObject that proves
  deletion), re-register (new object, same instance id) and increment `generation`.

- [ ] **Step 1: Write failing tests** in `LeaseManagerSuite` (options with 100 ms renew, 1 s expiry):
  - `start registers a lease visible to readAll`
  - `oldestOpen is the earliest open stamp and None when nothing is open` (open two, close the first, `renewNow`,
    check)
  - `a stamp taken during a renewal is either in the snapshot or later than renewedAt` (open from 8 threads while
    renewing 50 times; every renewal satisfies the invariant)
  - `lost after leaseExpiry without a successful renewal` (injected monotonic clock advanced past 1 s)
  - `re-registers when its lease object was freed` (free the object directly, `renewNow`, generation is 1,
    readAll still has the instance)
  - `stop removes the lease`
  - `renewals of 20 instances do not disturb file table writes` (Review Focus 1: 20 managers renewing every
    100 ms while 50 sequential inserts into `index.files` all commit on their first attempt)
- [ ] **Step 2:** `sbt 'testOnly *LeaseManagerSuite'` — FAIL.
- [ ] **Step 3:** Implement. The registration transaction's insert uses `requireDoesNotExist`; mark it
  `replaySafe("a replay finds the lease key present and aborts")` if it has no other pin.
- [ ] **Step 4:** Same command — PASS.
- [ ] **Step 5:** Update `docs/Design.md` (leases as per-instance objects). **Commit** `feat: per-instance leases`.

### Task 5: Locks and writer fence

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/impl/Fence.scala` (`AspenLock`, `FenceHolder`)
- Test: `src/test/scala/io/github/aspen_ddp/lucene/impl/FenceSuite.scala`

**Interfaces:**
- Consumes: `LeaseManager.instanceId`, `LeaseManager.readAll`, `LeaseManager.isExpired`.
- Produces:
  - `final case class FenceHolder(pointer: DataObjectPointer, revision: ObjectRevision)` with
    `def guard(tx: Transaction): Unit` (= `tx.sharedLockRevision(pointer, revision)`)
  - `object Fence`: `def obtain(index: AspenIndex, lockName: String, leases: LeaseManager, options:
    DirectoryOptions)(using ExecutionContext): Future[FenceHolder]` — creates the lock's fence DataObject and
    locks-tree entry on first use (one transaction), then takes it by overwriting with `epoch + 1`, own instance
    id, `released = false`, allowed only if it is `released` or the owner's lease is absent or expired (settled
    reads); otherwise fails `LockObtainFailedException`. Pattern: amoeba-disk `DiskCatalog.takeOwnership`.
  - `final class AspenLock(holder: FenceHolder, index: AspenIndex, ...) extends org.apache.lucene.store.Lock`:
    `ensureValid()` settled-reads the fence and throws `WriterFenced` if its revision differs from
    `holder.revision` or the lease is lost; `close()` overwrites the fence with `released = true` (guarded by the
    fence revision; idempotent; a second close is a no-op).

- [ ] **Step 1: Write failing tests** in `FenceSuite`:
  - `a second obtain of a held lock fails LockObtainFailedException`
  - `obtain after close succeeds and bumps the epoch`
  - `takeover after the owner's lease expires; old ensureValid throws WriterFenced` (owner's LeaseManager stopped
    renewing, expiry 1 s)
  - `a transaction guarded by a stale FenceHolder aborts` (guard a trivial file-table insert after takeover)
  - `independent lock names do not conflict`
- [ ] **Step 2:** `sbt 'testOnly *FenceSuite'` — FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Same command — PASS.
- [ ] **Step 5:** Update `docs/Design.md` (fence, locks tree, lease as heartbeat). **Commit** `feat: fenced locks`.

### Task 6: File table operations

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/impl/FileTable.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/impl/FileTableSuite.scala`

**Interfaces:**
- Consumes: `AspenIndex` trees, `FenceHolder.guard`, `Keys`, `FileEntry`.
- Produces `final class FileTable(index: AspenIndex)(using ExecutionContext)`; every mutating method takes
  `fence: Option[FenceHolder]` and runs its own transaction unless stated:
  - `create(name: String, fence): Future[FileEntry]` — inserts a `Writing` entry with a fresh file id,
    `requireDoesNotExist`; existing name → `FileAlreadyExistsException`.
  - `prepareAddChunk(name: String, entry: FileEntry, chunk: DataObjectPointer, fence)(using Transaction):
    Future[FileEntry]` — inside the caller's transaction: insert `chunkKey(fileId, entry.chunkCount)` and update
    the entry (`chunkCount + 1`, `length`) at its read revision.
  - `complete(name: String, length: Long, fence): Future[Unit]`
  - `lookup(name: String, reader: ObjectReader): Future[Option[FileEntry]]`
  - `chunkPointers(entry: FileEntry, reader: ObjectReader): Future[Vector[DataObjectPointer]]` (key range of the
    chunks tree; length must equal `entry.chunkCount`)
  - `list(): Future[Vector[(String, FileEntry)]]`
  - `rename(src: String, dest: String, fence): Future[Unit]` — one transaction; missing src →
    `NoSuchFileException`; existing dest → `FileAlreadyExistsException`.
  - `delete(name: String, fence): Future[HLCTimestamp]` — one transaction: remove the entry, insert
    `pendingKey(D, fileId)` → entry, where D is the transaction's timestamp (use `HLCTimestamp.now` taken while
    preparing and `tx.ensureHappensAfter` it so the commit is not earlier); missing → `NoSuchFileException`.
    Returns D.

- [ ] **Step 1: Write failing tests** in `FileTableSuite`: create/lookup; create of existing name fails
  `FileAlreadyExistsException`; addChunk three times then `chunkPointers` returns them in order; complete sets
  state and length; list returns all entries; rename moves the entry and keeps its file id; rename onto an existing
  name fails `FileAlreadyExistsException`; rename/delete of missing names fail `NoSuchFileException`; delete moves
  the entry into the pending tree under `pendingKey(D, fileId)`.
- [ ] **Step 2:** `sbt 'testOnly *FileTableSuite'` — FAIL.
- [ ] **Step 3:** Implement with `TieredKeyValueList.prepareUpdates` / `TKVLInsert`.
- [ ] **Step 4:** Same command — PASS.
- [ ] **Step 5: Commit** `feat: file table operations`.

### Task 7: AspenIndexOutput

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/impl/AspenIndexOutput.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/impl/AspenIndexOutputSuite.scala`

**Interfaces:**
- Consumes: `FileTable.create / prepareAddChunk / complete`, `AspenIndex.contentAllocator`, `Blocking.await`.
- Produces: `final class AspenIndexOutput(name: String, entry: FileEntry, table: FileTable, index: AspenIndex,
  fence: () => Option[FenceHolder], options: DirectoryOptions)(using ExecutionContext) extends IndexOutput`
  (resource description `s"AspenIndexOutput(${index.name}/$name)"`).
- Behaviour: buffer `writeBufferSize` bytes; a flush appends to the current chunk (`tx.append`, keeping the
  returned `AppendPosition`), splitting at chunk boundaries; the first bytes of each new chunk are written as the
  allocation's initial content in a transaction that also calls `prepareAddChunk` and is fenced. `getChecksum`
  is a running `java.util.zip.CRC32` (Lucene's `BufferedChecksum` over CRC32). `close()` flushes, waits, and calls
  `complete`; a second close is a no-op. Appends of one output are sequential (pipelining is a later
  optimisation).

- [ ] **Step 1: Write failing tests** (chunk size 4096, buffer 1024), reading back with raw `readRange` over
  `chunkPointers`:
  - `bytes round-trip across several chunks` (10 000 random bytes, written in odd-sized slices)
  - `every chunk but the last holds exactly chunkSize bytes`
  - `getChecksum equals CRC32 of the bytes written`
  - `close completes the entry with the final length; a second close is a no-op`
  - `an empty file completes with length 0 and no chunks`
  - `round-trips with the chunk size capped by a small maxObjectSize` (Review Focus 2) — add to
    `CappedChunkSuite`: an index created with the default 8 MiB chunk size round-trips a 3 MiB file
- [ ] **Step 2:** `sbt 'testOnly *AspenIndexOutputSuite'` — FAIL.
- [ ] **Step 3:** Implement (tests run Lucene calls inside `blockingly`).
- [ ] **Step 4:** Same command — PASS.
- [ ] **Step 5:** Update `docs/Design.md` "Writing". **Commit** `feat: chunked IndexOutput`.

### Task 8: Block cache and AspenIndexInput (remote mode)

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/BlockCache.scala`,
  `src/main/scala/io/github/aspen_ddp/lucene/impl/ChunkReader.scala`,
  `src/main/scala/io/github/aspen_ddp/lucene/impl/AspenIndexInput.scala`
- Modify: `DirectoryOptions.scala` (add `blockCache`)
- Test: `src/test/scala/io/github/aspen_ddp/lucene/impl/AspenIndexInputSuite.scala`

**Interfaces:**
- Produces:
  - `final class BlockCache(maxBytes: Long)` (Scaffeine async cache weighted by block length) with
    `def get(key: BlockKey, load: => Future[Array[Byte]]): Future[Array[Byte]]`, `def stats: (hits: Long, misses:
    Long)`; `object BlockCache { val DefaultMaxBytes = 256L * 1024 * 1024; lazy val shared = BlockCache(DefaultMaxBytes) }`;
    `final case class BlockKey(fileId: UUID, chunk: Int, block: Int)`. Blocks never span chunks; a chunk's last
    block may be short.
  - `final class ChunkReader(entry: FileEntry, chunks: Vector[DataObjectPointer], reader: ObjectReader, cache:
    BlockCache, blockSize: Int)` with `def block(chunk: Int, block: Int): Future[Array[Byte]]` and
    `def read(pos: Long, dst: Array[Byte], off: Int, len: Int): Future[Unit]` (uses `readRanges` for blocks of one
    chunk).
  - `final class AspenIndexInput(...) extends IndexInput(desc) with RandomAccessInput` created by
    `object AspenIndexInput { def open(name: String, index: AspenIndex, table: FileTable, leases: LeaseManager,
    options: DirectoryOptions, context: IOContext): AspenIndexInput }` — takes `leases.openStamp()` first, then
    `table.lookup` and `chunkPointers` with `client.settledReaderBy(deadline)`; missing → `NoSuchFileException`
    (closing the stamp). `close()` of the master releases the stamp; clones and slices share state and are not
    closed. `prefetch(offset, length)` starts block loads without waiting. A `DataAccessHint.SEQUENTIAL` context
    (or merge context) reads `readAheadBlocks` ahead. A read whose chunk is gone (InvalidObject) throws `LeaseLost`
    if `leases.isLost` or the token's generation is stale, otherwise `IOException`. A `Writing` file is readable up
    to its entry's committed length.

- [ ] **Step 1: Write failing tests** (written with `AspenIndexOutput`, chunk 4096, block 512):
  - `random reads match the written bytes across chunk and block boundaries` (1 000 random `seek` + `readBytes`)
  - `slice and slice-of-slice read the right ranges; out-of-bounds slice throws IllegalArgumentException`
  - `clones read independently`
  - `reading past EOF throws EOFException`
  - `RandomAccessInput readLong/readInt at arbitrary offsets`
  - `prefetch loads blocks so later reads hit the cache` (cache stats)
  - `open of a missing file throws NoSuchFileException and leaves no open stamp`
  - `closing the master releases its open stamp`
- [ ] **Step 2:** `sbt 'testOnly *AspenIndexInputSuite'` — FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Same command — PASS.
- [ ] **Step 5:** Update `docs/Design.md` "Reading" remote mode. **Commit** `feat: remote IndexInput with block cache`.

### Task 9: AspenDirectory

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/AspenDirectory.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/AspenDirectorySuite.scala`

**Interfaces:**
- Consumes: everything above.
- Produces: `final class AspenDirectory private (val index: AspenIndex, val options: DirectoryOptions)(using
  ExecutionContext) extends org.apache.lucene.store.Directory` and
  `object AspenDirectory { def open(index: AspenIndex, options: DirectoryOptions = DirectoryOptions())(using
  ExecutionContext): AspenDirectory }` (blocking: starts its `LeaseManager`).
- Mapping: `listAll` → `FileTable.list` names sorted with `String.compareTo`; `fileLength` → entry length or
  `NoSuchFileException`; `createOutput` → `FileTable.create` + `AspenIndexOutput`; `createTempOutput(prefix,
  suffix, ctx)` → `IndexFileNames.segmentFileName(prefix, suffix + "_" + Long.toString(counter, 36), "tmp")`,
  retrying the next counter on `FileAlreadyExistsException`; `sync` and `syncMetaData` → `ensureOpen()` only
  (close already made files durable); `rename` and `deleteFile` → `FileTable`; `openInput` →
  `AspenIndexInput.open`; `obtainLock` → `Fence.obtain` + `AspenLock`, remembering the `FenceHolder` while it is
  the valid `write.lock`; `getPendingDeletions` → empty set; `close` → stop the reclaimer (Task 10), release the
  lock if held and `LeaseManager.stop()`, best effort; then `ensureOpen` throws `AlreadyClosedException`.
- Writer fence: metadata transactions pass the `write.lock` `FenceHolder` when this instance holds it.

- [ ] **Step 1: Write failing tests:**
  - `IndexWriter adds, commits; DirectoryReader searches` (100 docs, `TermQuery` count = expected)
  - `a second directory instance sees the commit after openIfChanged`
  - `listAll is sorted and excludes deleted files`
  - `use after close throws AlreadyClosedException`
  - `obtainLock(write.lock) twice from two instances fails LockObtainFailedException`
- [ ] **Step 2:** `sbt 'testOnly *AspenDirectorySuite'` — FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Same command — PASS.
- [ ] **Step 5: Commit** `feat: AspenDirectory`.

### Task 10: Reclaimer

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/impl/Reclaimer.scala`
- Modify: `AspenDirectory.scala` (start the reclaimer when `write.lock` is obtained, and run it once then; stop on
  lock close and directory close)
- Test: `src/test/scala/io/github/aspen_ddp/lucene/impl/ReclaimRuleSuite.scala`,
  `src/test/scala/io/github/aspen_ddp/lucene/impl/ReclaimerSuite.scala`

**Interfaces:**
- Produces:
  - `object ReclaimRule { def reclaimable(deletedAt: HLCTimestamp, leases: List[LeaseState], now: HLCTimestamp,
    margin: FiniteDuration, expiry: FiniteDuration): Boolean }` — with `threshold = deletedAt + margin` (add
    `margin.toMillis << 16` to `asLong`): true iff every lease is expired (`LeaseManager.isExpired`) or has
    `renewedAt > threshold` and `oldestOpen.forall(_ > threshold)`.
  - `final class Reclaimer(index: AspenIndex, fence: FenceHolder, options: DirectoryOptions)(using ExecutionContext)`
    with `def runOnce(): Future[ReclaimReport]` (`ReclaimReport(filesFreed: Int, leasesRemoved: Int)`),
    `def start(): Unit` (every `reclaimInterval`), `def stop(): Unit`. `runOnce` reads all leases settled, walks
    pending deletions oldest first and stops at the first non-reclaimable one; for each reclaimable file, in
    fenced batches of at most 64 chunks per transaction: set every chunk's refcount to 0, delete its chunk keys,
    then delete the pending key in the batch that frees the last chunks. Then removes expired leases (tree entry
    plus refcount 0 on the lease object, fenced).

- [ ] **Step 1: Write failing tests.** `ReclaimRuleSuite` (pure): no leases → true; one expired lease → true;
  renewed before threshold → false; renewed after threshold with nothing open → true; renewed after threshold with
  `oldestOpen` ≤ threshold → false; with `oldestOpen` > threshold → true. `ReclaimerSuite` (options: renew 100 ms,
  expiry 1 s, margin 200 ms):
  - `a deleted file with no readers is freed` (chunk reads then fail)
  - `an input open in another instance pins the file until it closes`
  - `an expired lease does not pin and is removed`
  - `a reader reading a reclaimed chunk after losing its lease gets LeaseLost`
  - `files are freed in deletion order and a multi-batch file is freed completely` (file of 150 chunks)
- [ ] **Step 2:** `sbt 'testOnly *ReclaimRuleSuite *ReclaimerSuite'` — FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Same command — PASS.
- [ ] **Step 5:** Update `docs/Design.md` "Deletion and reader leases". **Commit** `feat: lease-based reclaimer`.

### Task 11: Lucene conformance suite

**Files:**
- Modify: `build.sbt` (add subproject `conformance` in `conformance/`: `dependsOn(root % "compile->compile;test->test")`,
  `"org.apache.lucene" % "lucene-test-framework" % "10.6.1" % Test`, `"com.github.sbt" % "junit-interface" %
  "0.13.3" % Test`, `Test / fork := true`, `Test / javaOptions += "-ea"`)
- Create: `conformance/src/test/scala/io/github/aspen_ddp/lucene/conformance/TestAspenDirectory.scala`
- Modify: `CLAUDE.md` (Building and Testing: `sbt conformance/test`)

**Interfaces:**
- Consumes: `AspenIndex.create/open`, `AspenDirectory.open`, Aspen's `TestNetwork`.
- Produces: `class TestAspenDirectory extends BaseDirectoryTestCase` whose `getDirectory(path)` opens (creating
  on first use) an index named `path.toString` in one Aspen `TestNetwork` per class, built in `@BeforeClass` the way
  `IntegrationTestSuite.withFixture` builds it but with `StoreThreadPool(maxThreads = 3)` threading (as
  `ThreadedHostSuite`) and a dedicated thread-pool `ExecutionContext`, IDA `RandomAccessReedSolomon(5, 3, 4, 64)`,
  chunk size 4096, block size 512. Annotate thread-leak handling (`@ThreadLeakScope(Scope.SUITE)` with a
  `ThreadLeakFilters` filter for Aspen's threads, or `Scope.NONE` if filtering is not possible — say which in the
  class comment).

- [ ] **Step 1:** Write `TestAspenDirectory`.
- [ ] **Step 2:** `sbt conformance/test`. Expected first run: failures that point at contract gaps.
- [ ] **Step 3:** Fix each failure in the main code (not the test) until all 57 `BaseDirectoryTestCase` tests
  pass. If a test is inapplicable, override it in `TestAspenDirectory` with an `assumeTrue(reason, false)` and a
  comment; list each such skip in `docs/Design.md` under "Operational requirements". Expected: `sbt
  conformance/test` PASS.
- [ ] **Step 4:** `sbt test` — still PASS.
- [ ] **Step 5: Commit** `test: Lucene BaseDirectoryTestCase conformance`.

### Task 12: End-to-end and failure scenarios

**Files:**
- Test: `src/test/scala/io/github/aspen_ddp/lucene/EndToEndSuite.scala`
- Modify: main code only where a test exposes a bug

**Interfaces:**
- Consumes: `AspenDirectory`, `Fence`, `Reclaimer`, Lucene `IndexWriter`/`DirectoryReader`. Uses separate
  `AspenDirectory` instances on the suite's client for "hosts" (each has its own lease); if `TestNetwork` offers
  extra clients, use one per instance instead.

- [ ] **Step 1: Write tests** (fast lease/reclaim options):
  - `one writer, three readers refreshing while the writer commits 20 times` — every reader's doc count is
    monotone and ends at the total
  - `long-lived reader survives merges and reclamation` (Review Focus 5) — a reader opened at commit 1 keeps
    searching correctly while the writer commits 20 more times with a merge policy that merges aggressively and
    the reclaimer runs; after the reader closes, the reclaimer frees the old segments' files
  - `stolen lock aborts the old writer's commit` (Review Focus 4) — writer A's lease stops renewing; writer B takes
    over; A's `commit()` throws an `IOException`; `segments_N` listed afterwards is B's
  - `crash mid-write leaves no permanent garbage` — an output abandoned without close and its directory dropped
    without close; a new writer opens (`IndexFileDeleter` deletes the orphan); after reclaim the pending tree is
    empty and the orphan's chunks are freed
- [ ] **Step 2:** `sbt 'testOnly *EndToEndSuite'` — fix any failures in main code; then PASS.
- [ ] **Step 3: Commit** `test: end-to-end and failure scenarios`.

### Task 13: Index deletion, README and Design.md completion

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/AspenIndex.scala`, `docs/Design.md`
- Create: `README.md`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/IndexDeletionSuite.scala`

**Interfaces:**
- Produces: `object AspenIndex { def delete(client: AspenClient, name: String, force: Boolean = false)(using
  ExecutionContext): Future[Unit] }` — fails `IndexInUse` while unexpired leases exist unless `force`; sets
  `state = Deleting` (then `open` fails `NoSuchIndex`), frees every chunk, lease object, fence object and tree in
  batched transactions, unregisters the name last; calling it again after a crash resumes.

- [ ] **Step 1: Write failing tests:** `delete refuses while a directory is open`; `delete after close frees
  everything and the name becomes free`; `force delete succeeds with a live lease`; `delete resumes after
  interruption` (simulate by running the first phase only, through a package-private step function, then calling
  `delete` again).
- [ ] **Step 2:** `sbt 'testOnly *IndexDeletionSuite'` — FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `sbt test` and `sbt conformance/test` — PASS.
- [ ] **Step 5:** Fill `docs/Design.md` "Key trade-offs", "Ideal use cases", "Where it is not appropriate",
  "Operational requirements" from what was built (remote-read latency on cache misses; commit-level visibility;
  one writer; lease timing assumptions; content IDA requirement; ~10 MiB object limit and chunk count). Write
  `README.md`: what it is, the one-line change from `FSDirectory.open`, creating an index, `DirectoryOptions`, a
  minimal writer/reader example.
- [ ] **Step 6: Commit** `feat: index deletion; docs: README and Design.md`.
