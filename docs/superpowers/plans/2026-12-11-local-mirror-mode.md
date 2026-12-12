# Local Mirror Reader Mode Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A per-directory mirror mode in which `AspenDirectory` keeps a full local copy of the index, serves reads
through `MMapDirectory`, and shows a commit only once all its files are local.

**Architecture:** A new internal `LocalMirror` (owned by `AspenDirectory` when `DirectoryOptions.mirror` is set)
combines a `LocalStore` (the on-disk subdirectory: lock, manifest, files by id, temp files, mmap), a `Downloader`
(`ensureLocal` over a set of file entries) and the shown-commit, target and sweep logic. `AspenIndexOutput` writes
through to a `LocalTemp`. Remote mode is unchanged when `mirror` is `None`.

**Tech Stack:** Scala 3.7, Lucene 10.6.1 (`MMapDirectory`, `SegmentInfos`, `CodecUtil`), Aspen 0.6-SNAPSHOT, os-lib,
Scaffeine, ScalaTest (`LuceneAspenSuite` / `IntegrationTestSuite`), Lucene test-framework for conformance.

**Spec:** `docs/superpowers/specs/2026-12-11-local-mirror-mode-design.md` (read it first; this plan argues from it).

## Global Constraints

- Read `CLAUDE.md`. Scala 3 quiet syntax, indented if/then/else. Package `io.github.aspen_ddp.lucene` (internals in
  `.impl`), never under `io.github.aspen_ddp.aspen`.
- Crash-only: nothing depends on `close`. `mirror.lock` is an OS file lock, so a dead process frees it.
- Persisted formats live in `src/main/protobuf/lucene_aspen.proto`, carry `format_version` (current `FormatVersion = 1`
  in `Records.scala`), and never import Aspen's `codec.proto`.
- Local filesystem work uses os-lib (`java.nio` `FileChannel` only for fsync and locking, which os-lib lacks).
- Every Aspen step is bounded by `options.ioTimeout`. A whole download is not bounded while it progresses.
- A local disk failure never fails an Aspen write and never yields wrong bytes: it degrades to remote reads or a
  hidden commit, and is logged (scribe `logger.warn`).
- No hiding and no ghost names while the directory holds `write.lock`.
- One directory per (mirror path, index) at a time, even in one JVM: a second open fails `MirrorInUse`.
- `sbt test` and `sbt conformance/test` both pass at the end of every task that touches them.
- `docs/Design.md` is updated in the change that lands the feature (Task 7).

## Review Focus

1. **`AspenDirectory.open` failing in mirror mode** (download error, timeout, unusable path): it must stop the lease
   and release `mirror.lock` before throwing, so a retry in the same JVM does not fail `MirrorInUse`. Test in Task 5.
2. **Disk full or I/O error during a download:** the commit stays hidden, the reader keeps serving the shown one, and
   a later `listAll` retries. Test in Task 5.
3. **Many threads calling `listAll` at once** (refresh threads): one download per file, one target at a time. Test
   in Task 5.
4. **Multi-chunk files:** downloaded bytes equal the written bytes exactly across chunk boundaries and a short last
   chunk. Test in Task 3.
5. **Mirror path unusable** (a regular file, or a read-only directory): `open` fails with an `IOException` naming the
   path, not a stack of NIO errors or a hang. Test in Task 2.

---

### Task 1: Options, index id, manifest record, error

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/DirectoryOptions.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/AspenIndex.scala` (constructor; `create` and `load` pass the id)
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/Errors.scala`
- Modify: `src/main/protobuf/lucene_aspen.proto`, `src/main/scala/io/github/aspen_ddp/lucene/impl/Records.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/impl/RecordsSuite.scala`, `AspenIndexSuite.scala`

**Interfaces:**
- Produces: `final case class MirrorOptions(path: os.Path, downloadParallelism: Int = 4)` (in `DirectoryOptions.scala`,
  `require(downloadParallelism > 0)`); `DirectoryOptions.mirror: Option[MirrorOptions] = None` (last parameter);
  `AspenIndex.id: UUID` (the registry UUID); `class MirrorInUse(val path: String) extends IOException(s"Mirror directory
  $path is in use by another AspenDirectory")`; proto `message MirrorManifest { uint32 format_version = 1; bytes
  index_id = 2; }`; `case class MirrorManifest(indexId: UUID)` with `toArray` / `MirrorManifest.fromArray` (version
  checked like the other records).

- [ ] **Step 1: Write failing tests**: in `RecordsSuite`, `MirrorManifest` round-trips and a `format_version = 2`
  message fails `IOException("Unsupported MirrorManifest format version 2")`; in `AspenIndexSuite`, `create(...).id ==
  open(...).id`, and two indexes have different ids; `MirrorOptions(path, 0)` throws `IllegalArgumentException`.
- [ ] **Step 2: Run** `sbt 'testOnly *RecordsSuite *AspenIndexSuite'`. Expected: compile failure.
- [ ] **Step 3: Implement** the interfaces above.
- [ ] **Step 4: Run** `sbt test`. Expected: all pass.
- [ ] **Step 5: Commit** `feat: mirror options, index id and mirror manifest record`.

### Task 2: LocalStore, the on-disk subdirectory

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/impl/LocalStore.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/impl/LocalStoreSuite.scala` (plain `AnyFunSuite`, `os.temp.dir()`)

**Interfaces:**
- Consumes: `MirrorManifest`, `MirrorInUse` (Task 1).
- Produces:
  ```scala
  final class LocalStore private (val dir: os.Path, ...):
    def isLocal(id: UUID): Boolean
    def localIds(): Set[UUID]                  // complete files only
    def length(id: UUID): Option[Long]
    def openTemp(id: UUID): LocalTemp          // <id>.<random>.tmp
    def remove(id: UUID): Unit                 // missing is fine
    def dropMismatched(lengths: Map[UUID, Long]): Set[UUID] // deletes ids present in `lengths` whose size differs
    def openInput(id: UUID, context: IOContext): IndexInput // through an internal MMapDirectory over `dir`
    def close(): Unit                          // closes the MMapDirectory, releases the lock
    @volatile private[lucene] var beforeTempWrite: () => Unit // tests inject local failures
  final class LocalTemp: // not thread-safe; one writer
    def write(b: Array[Byte], off: Int, len: Int): Unit
    def commit(): Unit   // fsync, atomic move to <id> (if <id> exists already, delete the temp instead), fsync dir
    def abandon(): Unit  // close and delete, never throws
  object LocalStore:
    def open(root: os.Path, indexId: UUID): LocalStore
  ```
- `open`: `dir = root / indexId.toString`; create dirs; `FileChannel.tryLock` on `dir / "mirror.lock"` (a `null`
  result or `OverlappingFileLockException` → `MirrorInUse(dir.toString)`); write `manifest` via temp + move if absent,
  else check it (unknown version → the record's `IOException`; other index id → `IOException` naming both ids); delete
  every `*.tmp`. Any failure after the lock releases it. Any NIO failure is rethrown as `IOException` naming `dir`.
  Names that do not parse as a UUID (other than `mirror.lock`, `manifest`) are ignored, never deleted.

- [ ] **Step 1: Write failing tests**:
  - `open creates dir, manifest and lock; a second open fails MirrorInUse; after close it opens again`
  - `two indexes share a root`: `open(root, a)` and `open(root, b)` both succeed.
  - `manifest of another index fails open with an IOException naming both ids`
  - `temp files are deleted at open; complete files survive`
  - `commit makes the file visible; abandon leaves nothing; an uncommitted temp is not isLocal`
  - `dropMismatched deletes a truncated file and keeps a correct one`
  - `openInput reads the committed bytes` (write 10 000 random bytes, read back).
  - `unusable path`: root is a regular file → `IOException` whose message contains the path; root read-only (skip if
    running as root: `assume(!isRoot)`) → `IOException`.
  - `beforeTempWrite throwing makes write throw IOException`.
- [ ] **Step 2: Run** `sbt 'testOnly *LocalStoreSuite'`. Expected: compile failure.
- [ ] **Step 3: Implement `LocalStore`, `LocalTemp`** per the interfaces.
- [ ] **Step 4: Run** `sbt 'testOnly *LocalStoreSuite'`. Expected: pass.
- [ ] **Step 5: Commit** `feat: LocalStore, the mirror's on-disk subdirectory`.

### Task 3: Downloader

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/impl/Downloader.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/impl/DownloaderSuite.scala` (`LuceneAspenSuite`, chunk size 4096)

**Interfaces:**
- Consumes: `LocalStore`, `LocalTemp` (Task 2); `FileTable.chunkPointers`, `LeaseManager.register` / `unregister`.
- Produces:
  ```scala
  final class Downloader(index: AspenIndex, table: FileTable, leases: LeaseManager, store: LocalStore,
                         options: DirectoryOptions, parallelism: Int)(using ExecutionContext):
    /** Completes once every file is local. Fails NoSuchFileException(name) for a file deleted (missing entry
      * state, freed readers object), IOException for an entry not Complete, a bad checksum or any other failure */
    def ensureLocal(files: Seq[(String, FileEntry)]): Future[Unit]
    /** Stops starting new files of downloads begun before; files in flight finish */
    def cancelPending(): Unit
    @volatile private[lucene] var beforeFile: UUID => Unit // tests: runs before a file's registration
    private[lucene] def downloadsStarted: Long            // tests: files whose download began
  ```
- Per file: skip if `store.isLocal`; one download per file id at a time (a `ConcurrentHashMap[UUID, Future[Unit]]`;
  callers of the same id share it); at most `parallelism` files at once across all callers. Register, read chunk
  pointers, read each chunk whole (`readRange(ptr, 0, Some(chunkLength))`, **not** through the block cache), write in
  order to a `LocalTemp`, unregister best effort (logged), then `commit`. Local file writes run inside
  `scala.concurrent.blocking`. Checksum: keep a `CRC32` over bytes `[0, length - 8)`; if `length >= 16` and the 16
  bytes at `length - 16` are `CodecUtil.FOOTER_MAGIC` (big-endian int), algorithm id `0`, then the big-endian long at
  `length - 8` must equal the CRC, else `IOException("Checksum mismatch in <name>")` and `abandon`. Any failure
  abandons the temp.

- [ ] **Step 1: Write failing tests** (files written through a remote-mode `AspenDirectory`; Lucene-style files end
  with `CodecUtil.writeFooter`):
  - `downloads a multi-chunk file byte for byte`: 3.5 chunks + footer; local bytes == written bytes.
  - `a file without a footer is downloaded unchecked` (100 random bytes).
  - `a corrupt footer checksum fails IOException and leaves no local file`: write the file, then a footer with the wrong
    checksum.
  - `registration is released`: after download, `deleteFile` + writer `reclaimNow()` reports `filesFreed == 1,
    filesPinned == 0`.
  - `a deleted and reclaimed file fails NoSuchFileException naming it`: `beforeFile` deletes and reclaims it.
  - `a Writing entry fails IOException`.
  - `concurrent ensureLocal of the same file downloads it once`: 8 parallel calls, `downloadsStarted == 1`.
  - `already-local files are skipped`: second call, `downloadsStarted` unchanged.
- [ ] **Step 2: Run** `sbt 'testOnly *DownloaderSuite'`. Expected: compile failure.
- [ ] **Step 3: Implement `Downloader`.**
- [ ] **Step 4: Run** `sbt 'testOnly *DownloaderSuite'`. Expected: pass.
- [ ] **Step 5: Commit** `feat: Downloader makes a set of files local`.

### Task 4: Write-through in AspenIndexOutput

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/impl/AspenIndexOutput.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/impl/AspenIndexOutputSuite.scala`

**Interfaces:**
- Consumes: `LocalStore.openTemp`, `LocalTemp` (Task 2).
- Produces: `AspenIndexOutput(..., options, local: Option[LocalStore] = None)`. The temp is opened at construction
  (failure: logged, no write-through). Each flush writes the data to the temp before `writeOut`; a local failure logs,
  abandons the temp and stops write-through for this output. After `table.complete` succeeds in `close`, `commit` the
  temp (failure logged, abandoned). If the output breaks (Aspen failure) or `close` fails, abandon the temp.

- [ ] **Step 1: Write failing tests**:
  - `write-through: after close the local file holds the written bytes` (spanning several chunks).
  - `no local file before close` (`store.isLocal(id)` false after writes, before close).
  - `a local failure does not fail the output`: `beforeTempWrite` throws; close succeeds, entry `Complete`, not local.
  - `an Aspen failure abandons the temp`: break the output (e.g. a fenced writer, as existing tests do); no `*.tmp`
    left in `store.dir` and not local.
- [ ] **Step 2: Run** `sbt 'testOnly *AspenIndexOutputSuite'`. Expected: new tests fail.
- [ ] **Step 3: Implement** per the interface.
- [ ] **Step 4: Run** `sbt test`. Expected: pass.
- [ ] **Step 5: Commit** `feat: outputs write through to the local mirror`.

### Task 5: LocalMirror and AspenDirectory wiring

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/impl/LocalMirror.scala` (with `ShownCommit`, `ParseView`,
  `LocalIndexInput`)
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/AspenDirectory.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/MirrorDirectorySuite.scala` (`LuceneAspenSuite`, real
  `IndexWriter`s / `DirectoryReader`s, mirror path under `os.temp.dir()`)

**Interfaces:**
- Consumes: Tasks 1–4.
- Produces:
  ```scala
  final case class ShownCommit(segmentsName: String, generation: Long, files: Map[String, UUID])
  final class LocalMirror(index: AspenIndex, table: FileTable, leases: LeaseManager, options: DirectoryOptions,
                          mirror: MirrorOptions)(using ExecutionContext):
    val store: LocalStore
    val downloader: Downloader
    def start(): Unit                                   // blocking: drop mismatched, sync the newest commit
    def listAll(locked: Boolean): Array[String]         // sorted
    def openInput(name: String, context: IOContext, locked: Boolean): Option[IndexInput] // None: read remotely
    def fileDeleted(id: UUID): Unit                     // after deleteFile: remove unless an input has it open
    def shown: Option[ShownCommit]
    def close(): Unit
  ```
  `AspenDirectory`: `private val mirror = options.mirror.map(new LocalMirror(...))`. `start()` starts the lease, then
  `mirror.start()`; if that throws, close the mirror and stop the lease, then rethrow. `listAll`, `openInput`,
  `deleteFile` (look up the entry's id before deleting), `createOutput` (passes `mirror.map(_.store)`) and `close`
  delegate when `mirror` is set. `locked` is `heldLock.get().isDefined`.
- **Parsing:** `ParseView(listing: Map[String, FileEntry], localOnly: Boolean)` is a `Directory` whose `openInput`
  ensures the named file is local (`localOnly`: throws a private `NotLocal` instead of downloading), then opens it from
  the store; every other method throws `UnsupportedOperationException`. `SegmentInfos.readCommit(view, name).files(true)`
  gives the commit's names; a name absent from the listing is `NoSuchFileException`. Cache parsed `files` by the
  `segments_N` file id (Scaffeine, 64 entries).
- **`start`:** `store.dropMismatched(lengths from table.list())`; take the newest `segments_N`
  (`SegmentInfos.generationFromSegmentsFileName`); none → return. Else parse (downloading), `ensureLocal`, set `shown`.
  `NoSuchFileException` → retry with the then-newest; anything else throws.
- **`listAll`:** list the table. Newest `segments_N` newer than `shown`: if complete locally (parse with
  `localOnly = true` and all ids local), it becomes `shown` now; else it is the *wanted* target. If a target runs for an
  older generation, `downloader.cancelPending()`; when it ends, start the wanted one. A target that succeeds becomes
  `shown` if newer; one that fails is logged and dropped. At most one target runs; state changes are under one lock.
  Return: `locked` → the table names as listed; else table names minus every `segments_N` except `shown`'s, plus
  `shown`'s names missing from the table.
- **`openInput`:** not locked and `name` in `shown.files` → open that id locally. Else `table.lookup`; local id → open
  locally; else `None` (the directory then calls `AspenIndexInput.open`). Local opens return a `LocalIndexInput`
  (`FilterIndexInput`) counted per id; its `close` decrements once; it forwards `clone`, `slice`,
  `randomAccessSlice`, `prefetch`, `updateIOContext`, `isLoaded` and the bulk and primitive reads to the delegate.

- [ ] **Step 1: Write failing tests**:
  - `empty index: open returns at once and listAll has no segments_N`.
  - `open blocks until the newest commit is local`: write 3 commits remotely; open a mirror directory; every id of
    the newest commit is `store.isLocal`; `DirectoryReader.open(dir).numDocs` matches.
  - `a new commit stays hidden until its files are local`: gate `downloader.beforeFile` on a promise; writer commits
    again; `listAll` holds only the old `segments_N` and `openIfChanged` returns `null`; release; eventually
    (`eventually`, 30 s) `openIfChanged` is non-null with the new count.
  - `the shown commit survives its remote deletion`: gate as above; writer (default deletion policy) commits, deleting
    the shown `segments_N`; `listAll` still contains it; a fresh `DirectoryReader.open(dir)` searches correctly.
  - `a commit whose file is deleted mid-download is abandoned for a newer one`: gate; writer commits N+1, then N+2
    after a merge deletes N+1's files, `reclaimNow`; release; eventually `shown.generation == N+2`.
  - `read-your-writes`: mirror directory on an empty index runs the `IndexWriter`; after `writer.close()`,
    `DirectoryReader.open(dir)` sees all docs with no wait and no download (`downloadsStarted == 0`).
  - `under write.lock nothing is hidden`: gate downloads; another writer commits and closes; this directory opens an
    `IndexWriter(APPEND)`; its `maxDoc` includes the new commit.
  - `openInput is local for shown files and remote otherwise`: a commit file opens as `LocalIndexInput`; a file not
    local (written by a remote-mode directory after gating) opens as `AspenIndexInput`.
  - `restart downloads only missing files`: close, reopen on the same path: `downloadsStarted == 0`; one more commit
    then `listAll`: `downloadsStarted` equals that commit's new files.
  - `a truncated local file is downloaded again at open`.
  - `a second directory on the same path and index fails MirrorInUse; another index on the path opens`.
  - **Review Focus 1** `a failed open releases its lease and mirror lock`: `beforeFile` throws once; `open` fails;
    a second `open` on the same path succeeds, and the failed instance's lease key is gone.
  - **Review Focus 2** `a local failure during a download keeps the commit hidden and is retried`: `beforeTempWrite`
    throws for the first download; old commit still shown and searchable; clear the hook; eventually the new commit is
    shown.
  - **Review Focus 3** `concurrent listAll starts one download per file`: 16 threads call `listAll` while a download is
    gated; release; `downloadsStarted` equals the new commit's file count.
- [ ] **Step 2: Run** `sbt 'testOnly *MirrorDirectorySuite'`. Expected: compile failure.
- [ ] **Step 3: Implement `LocalMirror`** and the wiring.
- [ ] **Step 4: Run** `sbt test`. Expected: pass.
- [ ] **Step 5: Commit** `feat: mirror reader mode in AspenDirectory`.

### Task 6: The sweep

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/impl/LocalMirror.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/MirrorDirectorySuite.scala`

**Interfaces:**
- Produces: `private[impl] def sweep(seenBefore: Set[UUID], listed: Set[UUID]): Set[UUID]` (returns removed ids).
  It removes an id only if it is in `seenBefore`, not in `listed`, not in `shown` or the running target's files, and
  has no open `LocalIndexInput`. `listAll` takes `store.localIds()` **before** listing the table and sweeps after;
  `start` sweeps after its sync. `fileDeleted` removes at once unless open.

- [ ] **Step 1: Write failing tests**:
  - `files of a dropped commit are removed once no input has them open`: reader holds the old commit, a merge
    commits; after `listAll` the old files are still local; close the reader; next `listAll` removes them.
  - `a file completed after the listing began is kept`: `sweep(seenBefore = Set.empty, listed = Set.empty)` on a
    directory with a just-written local file removes nothing.
  - `deleteFile removes the local copy unless an input has it open`.
  - `start removes ids that are not in the table`: put a stray `<uuid>` file in `store.dir`; reopen; it is gone.
  - `mirror readers do not pin remote files`: a mirror reader holds commit N open; the writer merges and commits;
    `reclaimNow()` gives `filesPinned == 0`, `filesFreed > 0`; the reader still searches correctly.
- [ ] **Step 2: Run** `sbt 'testOnly *MirrorDirectorySuite'`. Expected: new tests fail.
- [ ] **Step 3: Implement** the sweep.
- [ ] **Step 4: Run** `sbt test`. Expected: pass.
- [ ] **Step 5: Commit** `feat: the mirror sweeps local files of dropped commits`.

### Task 7: End to end, conformance, docs

**Files:**
- Modify: `src/test/scala/io/github/aspen_ddp/lucene/EndToEndSuite.scala`
- Create: `conformance/src/test/scala/io/github/aspen_ddp/lucene/conformance/TestAspenMirrorDirectory.scala` (share
  the fixture with `TestAspenDirectory`: make its options overridable per path; `mirror = Some(MirrorOptions(path
  .resolve("mirror")))`)
- Modify: `docs/Design.md`, `Todo.txt`

- [ ] **Step 1: Write the end-to-end scenario** `one mirror writer, three mirror readers refreshing while the writer
  commits 20 times`, modelled on the existing remote one, with every reader's final count equal to the writer's, and a
  reader restarted midway catching up.
- [ ] **Step 2: Run** `sbt test`. Expected: pass.
- [ ] **Step 3: Add the conformance class** and run `sbt conformance/test`. Expected: both classes pass, with the same
  two self-skipping tests as today.
- [ ] **Step 4: Update `docs/Design.md`** as the spec's "Docs to update" section lists: the mirror mode as built
  (replacing *(planned)*), Status, Key trade-offs, Ideal use cases, Where it is not appropriate, Operational
  requirements, Directory contract (conformance runs in both modes), Open work. Remove item 1 from `Todo.txt` and
  renumber.
- [ ] **Step 5: Commit** `feat: mirror mode end to end and conformance; document it`.
