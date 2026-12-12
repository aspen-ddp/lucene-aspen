# Near-real-time Visibility Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Let readers on any host see a writer's flushed (uncommitted) segments at each refresh, through a writer-side
publisher and a reader-side `ReferenceManager`.

**Architecture:** The writer publishes a checkpoint record (fence epoch, `SegmentInfos` version and bytes, base commit
generation, a `FileEntry` per file) into one DataObject behind a new root key `nrt`, in one fenced transaction. Readers
pick the newer of the newest commit and the checkpoint and open it with `StandardDirectoryReader.open`, resolving the
checkpoint's files by entry (by file id), never by name. A reclaim grace keeps recently deleted files for readers still
switching; the publisher holds its latest point's files in the writer.

**Tech Stack:** Scala 3, sbt, Lucene 10.x (`StandardDirectoryReader`, `SegmentInfos`, `IndexWriter.incRefDeleter`),
Aspen (published locally), ScalaTest with Aspen's `IntegrationTestSuite`.

**Spec:** `docs/superpowers/specs/2026-12-12-nrt-visibility-design.md` (read it with this plan).

## Global Constraints

- Every Aspen transaction updates each object at most once, contains a pin, stores the pointer of every object it
  allocates; every writer transaction that changes metadata takes the shared revision lock on the fence
  (`FenceHolder.guard`, via `FileTable.guarded`).
- Persisted formats live in `src/main/protobuf/lucene_aspen.proto`, carry `format_version`, never import Aspen's
  `codec.proto`; Aspen values are bytes in Aspen's encodings.
- Crash-only: nothing depends on `close` of the publisher, the manager, or a reader.
- Scala 3 quiet syntax; indented if/then/else; Scaffeine for caches, os-lib for local files; no code under
  `io.github.aspen_ddp.aspen`.
- Defaults pinned by the spec: `reclaimGrace` = 60 s (≥ 0); an index with no commit has generation -1; an unknown
  checkpoint `format_version` is logged and ignored.
- `docs/Design.md` is updated in the same change as the behaviour (final task collects it; each task may add its part).
- `sbt test` and `sbt conformance/test` pass at the end of every task.

## Review Focus

1. **Segment-name reuse after a takeover with old leaves passed to `StandardDirectoryReader.open`** — Lucene throws
   `IllegalStateException` when an old leaf has the same segment name but another segment id; the manager must pass only
   old leaves whose name *and* id match. Test in Task 7 (takeover scenario).
2. **A mirror checkpoint download cancelled by the mirror's own target change** (`Downloader.cancelPending` cancels every
   caller's pending files) — the manager keeps the current reader and the next refresh retries; it never fails the
   refresh or skips the checkpoint. Test in Task 6.
3. **Publishing without `write.lock`, or after the writer lost it** — `IllegalStateException` (not held) or
   `WriterFenced` (taken over), and no record written. Tests in Tasks 2 and 4.
4. **A checkpoint record larger than the metadata allocator's `maxObjectSize`** — `IOException`, nothing written, the
   previous checkpoint stays. Test in Task 2.
5. **Mirror holds outliving their readers** — when a checkpoint reader is closed (last ref released) or the manager is
   closed, its held file ids are released so the sweep can remove them. Test in Task 6.

---

### Task 1: Reclaim grace

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/DirectoryOptions.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/impl/Reclaimer.scala` (`runOnce`, `pendingEntries`)
- Modify (set `reclaimGrace = Duration.Zero` in their `opts`): `ReclaimerSuite`, `EndToEndSuite`, `IndexDeletionSuite`,
  `AspenDirectorySuite`, `MirrorDirectorySuite`, `conformance/.../TestAspenDirectory.scala` (`Options`), and any other
  suite that expects a deleted file freed by the next pass
- Test: `src/test/scala/io/github/aspen_ddp/lucene/impl/ReclaimerSuite.scala`, `impl/RecordsSuite.scala`

**Interfaces:**
- Produces: `DirectoryOptions.reclaimGrace: FiniteDuration = 60.seconds`, required `>= Duration.Zero`.

- [ ] **Step 1: Write the failing tests**

In `ReclaimerSuite`:
- `atest("a pending file younger than reclaimGrace is not freed; once older it is")`: setup with
  `opts.copy(reclaimGrace = 2.seconds)`, write and delete a file, `runOnce()` → `report.filesFreed == 0`, pending entry
  still `Pending`, chunks not gone; wait until 2 s after the delete, `runOnce()` → `filesFreed == 1`, chunks gone.
- `atest("an entry already Freeing is continued regardless of reclaimGrace")`: grace 0, `runOnce(batchLimit = 1)` on a
  multi-chunk file to leave it `Freeing`, then a reclaimer with `reclaimGrace = 1.hour` `runOnce()` → freed completely.

In `RecordsSuite`'s invalid-options list: `() => DirectoryOptions(reclaimGrace = -1.second)` throws.

- [ ] **Step 2: Run them to see them fail**

Run: `sbt 'testOnly *ReclaimerSuite *RecordsSuite'` — Expected: compile error (`reclaimGrace` undefined).

- [ ] **Step 3: Implement**

Add the option and its `require`. In the pass, with `now` already taken, skip entries in phase `Pending` whose
deletion HLC (the first 8 bytes of the pending key, `HLCTimestamp(long)`) satisfies `now - deletedAt < reclaimGrace`;
because keys sort by deletion HLC, the walk over `Pending` entries may stop at the first young one, but `Freeing` entries
are always taken. Add the grace to the existing suites' options listed above.

- [ ] **Step 4: Run all tests**

Run: `sbt test conformance/test` — Expected: all pass (the two known self-skipping conformance tests skip).

- [ ] **Step 5: Commit** — `feat: reclaim grace keeps recently deleted files for a while`

---

### Task 2: Checkpoint record, its storage, and its removal by index deletion

**Files:**
- Modify: `src/main/protobuf/lucene_aspen.proto` (add `NrtCheckpoint`, `NamedFile` as in the spec)
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/impl/Records.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/impl/Keys.scala` (`val RootNrt: Key = Key("nrt")`)
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/impl/Fence.scala` (`FenceHolder` gains `epoch: Long`, set by both
  return paths of `obtain`; fix other constructors)
- Create: `src/main/scala/io/github/aspen_ddp/lucene/impl/Checkpoints.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/impl/IndexDeletion.scala` (`freeFiles` also frees the checkpoint
  object if the root has `nrt`)
- Test: `impl/RecordsSuite.scala`, create `impl/CheckpointsSuite.scala`, `IndexDeletionSuite.scala`

**Interfaces:**
- Produces:
  - `case class NrtCheckpoint(epoch: Long, version: Long, baseGeneration: Long, segmentInfos: Array[Byte], files: Vector[(String, FileEntry)])`
    with `toArray` and `NrtCheckpoint.fromArray(arr): NrtCheckpoint` (unknown version → `IOException`, as other records).
    `baseGeneration` is stored as `sint64`/`int64` (it can be -1).
  - `final case class FenceHolder(pointer: DataObjectPointer, revision: ObjectRevision, epoch: Long)`
  - `final class Checkpoints(index: AspenIndex, table: FileTable, options: DirectoryOptions)(using ExecutionContext)`:
    - `def publish(record: NrtCheckpoint, fence: FenceHolder): Future[Unit]`
    - `def read(): Future[Option[NrtCheckpoint]]` — `None` if no `nrt` key; a record of unknown version logs a warning
      and returns `None`. Caches the pointer after the first read that finds it.
    - `private[impl] var maxBytes: Option[Int] = None` — tests: overrides the allocator's `maxObjectSize` bound.

- [ ] **Step 1: Write the failing tests**

`RecordsSuite`: round trip of an `NrtCheckpoint` with two files and `baseGeneration = -1`; a record with
`format_version = 2` fails `IOException`.

`CheckpointsSuite` (writer = a `LeaseManager` + `Fence.obtain(index, "write.lock", ...)`, as `ReclaimerSuite.setup`):
- `"read is None on a fresh index"`.
- `"the first publish allocates the object and sets nrt; a second overwrites it"`: read returns each record; the root's
  `nrt` value is the same pointer after both.
- `"two racing first publishes from one holder both succeed and leave one object"`: `Future.sequence` of two publishes;
  the root's `nrt` pointer is one of them, the record is one of the two.
- `"a publish by a taken-over holder fails WriterFenced and changes nothing"`: holder A, then takeover by B (A's lease
  stopped, `fast` options as in `FenceSuite`), A's publish fails `WriterFenced`, `read()` still shows the earlier record.
- `"a record over maxBytes fails IOException and the previous record stays"`: `maxBytes = Some(100)`, publish a record
  with 10 files → `IOException`; `read()` returns the previous one.
- `"an unknown format_version is ignored"`: overwrite the object (test-only transaction) with a v2 proto; `read()` is
  `None`.

`IndexDeletionSuite`: `"delete frees the checkpoint object"`: publish, delete the index, the checkpoint pointer reads as
deleted (as the suite checks other objects).

- [ ] **Step 2: Run them to see them fail** — `sbt 'testOnly *RecordsSuite *CheckpointsSuite *IndexDeletionSuite'`:
  compile errors.

- [ ] **Step 3: Implement**

`publish`: serialize, check size against `maxBytes.getOrElse(alloc.maxObjectSize)` (fail `IOException` before any
transaction), then `table.guarded(Some(fence))` around a `LeaseManager.retrying` attempt that reads the root's `nrt`
(settled): absent → one transaction allocating the object with the record as initial content and
`tx.update(index.root, None, None, List(KeyValueUpdate.DoesNotExist(Keys.RootNrt)), List(Insert(Keys.RootNrt, ptr.toArray)))`
(replay-safe for the same reason as a lock's first use); a `DoesNotExist` failure re-reads and overwrites the winner's;
present → `tx.overwrite(ptr, revisionRead, record)`. After an unknown outcome an attempt is recognised by the object
holding exactly the bytes sent. The fence guard is the shared lock; the overwrite at its revision is the pin.

- [ ] **Step 4: Run all tests** — `sbt test conformance/test`: all pass.

- [ ] **Step 5: Commit** — `feat: store an NRT checkpoint record behind the index root`

---

### Task 3: Directory and mirror hooks for NRT

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/AspenDirectory.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/impl/LocalMirror.scala`
- Test: `AspenDirectorySuite.scala`, `MirrorDirectorySuite.scala`

**Interfaces:**
- Consumes: `Checkpoints` (Task 2).
- Produces, all on `AspenDirectory`, `private[lucene]`, blocking, each bounded like the directory's other calls:
  - `def publishCheckpoint(record: NrtCheckpoint): Unit` — `IllegalStateException` if `write.lock` is not held; the
    record's `epoch` must equal the held fence's (`IllegalArgumentException` otherwise).
  - `def writerEpoch: Long` — the held fence's epoch; `IllegalStateException` if not held.
  - `def readCheckpoint(): Option[NrtCheckpoint]`
  - `def lookupEntries(names: Iterable[String]): Map[String, FileEntry]` — `NoSuchFileException(name)` for a missing name.
  - `def newestCommitGeneration(): Long` — newest `segments_N` in the file table (both modes), -1 if none.
  - `def openEntry(name: String, entry: FileEntry, context: IOContext): IndexInput` — mirror mode: the local copy if the
    file id is local (counted like other local inputs), else remote; remote mode: `AspenIndexInput.openEntry`.
  - `def shownCommitGeneration: Option[Long]` — mirror mode: the shown commit's generation (`None` before any); remote
    mode: `None`.
  - `def ensureLocal(files: Seq[(String, FileEntry)]): Unit` — mirror mode only (`IllegalStateException` otherwise):
    waits for `Downloader.ensureLocal`; `Cancelled` and other failures propagate as thrown.
  - `def holdLocal(ids: Set[UUID]): () => Unit` — mirror mode: returns an idempotent release; remote mode: a no-op.
- On `LocalMirror`: `def hold(ids: Set[UUID]): () => Unit` (counted per id under `removal`); `inUse(id)` also true while
  held, with or without `write.lock`.

- [ ] **Step 1: Write the failing tests**

`AspenDirectorySuite`:
- `"lookupEntries returns Complete entries and fails NoSuchFileException for a missing name"`.
- `"openEntry reads a deleted file by its entry until it is reclaimed"`: write `a`, take its entry, `deleteFile("a")`,
  `openEntry("a", entry, ...)` reads the bytes.
- `"newestCommitGeneration is -1 on an empty index and N after a commit"` (commit via an `IndexWriter`).
- `"publishCheckpoint without write.lock fails IllegalStateException"`.

`MirrorDirectorySuite`:
- `"a held file is not removed by the sweep or deleteFile until released"`: mirror writer writes and downloads file `x`
  into a mirror reader's store (`ensureLocal`), `holdLocal(Set(id))`, the writer deletes `x`, reader `listAll()` (sweep)
  → still local; release; `listAll()` → removed.
- `"holds apply while the directory holds write.lock"`: same, with the mirror directory holding `write.lock`.

- [ ] **Step 2: Run them to see them fail** — `sbt 'testOnly *AspenDirectorySuite *MirrorDirectorySuite'`.

- [ ] **Step 3: Implement** the methods above; `openEntry` reuses `LocalMirror.openLocal` (make it reachable for an id
  and name) with the remote fallback `openInput` already uses.

- [ ] **Step 4: Run all tests** — `sbt test conformance/test`: all pass.

- [ ] **Step 5: Commit** — `feat: directory and mirror hooks for NRT checkpoints`

---

### Task 4: `AspenNrtPublisher`

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/AspenNrtPublisher.scala`
- Test: create `src/test/scala/io/github/aspen_ddp/lucene/NrtPublisherSuite.scala`

**Interfaces:**
- Consumes: Task 3's `publishCheckpoint`, `writerEpoch`, `lookupEntries`, `readCheckpoint`.
- Produces:
  ```scala
  final class AspenNrtPublisher(writer: IndexWriter, directory: AspenDirectory)
      extends ReferenceManager[DirectoryReader]
    def publish(): Unit   // = maybeRefreshBlocking(); public API name for adapters
  ```
  The writer-side reader is the managed reference, so the writer's host can `acquire()` the published point.

- [ ] **Step 1: Write the failing tests** (`NrtPublisherSuite`, an `IndexWriter` on an `AspenDirectory`)
- `"construction publishes the writer's current point"`: empty writer → `readCheckpoint()` has 0 segments,
  `baseGeneration == -1`, `epoch == writerEpoch`.
- `"publish after adding documents writes a record naming every file of the point with its entry"`: add 10 docs,
  `publish()`; parse `segmentInfos` bytes (`SegmentInfos.readCommit` over a `ByteBuffersIndexInput`) → 10 docs; the
  record's names equal `infos.files(false)` (no segments file); each entry equals `lookupEntries` of its name and is
  `Complete`.
- `"deletions are written to disk"`: commit 10 docs, delete 3 by term, `publish()`; the record names a `.liv` file and
  a reader opened from the record (by hand, `StandardDirectoryReader.open` over a view mapping the record's entries) has
  `numDocs == 7`.
- `"an unchanged point is not published again"`: publish twice with no change → the checkpoint object's revision is
  unchanged.
- `"the last published point's files survive merges until a newer publish"`: publish (point P), add docs and
  `forceMerge(1)` without publishing; every file of P still has its name in `lookupEntries`; `publish()`; P's merged-away
  files are now gone from the table.
- `"a fenced writer's publish fails WriterFenced"`: writer's lease stopped, another directory takes `write.lock`
  (fast options), add a doc, `publish()` → `WriterFenced` (possibly wrapped by Lucene in an `IOException`; assert the
  cause chain).
- `"concurrent publish calls run one at a time and the last caller sees its documents published"`: two threads add and
  publish; after both return, the record's version equals the writer reader's `getVersion`.

- [ ] **Step 2: Run them to see them fail** — `sbt 'testOnly *NrtPublisherSuite'`.

- [ ] **Step 3: Implement**

Constructor: `DirectoryReader.open(writer, true, true)`, then publish its point. `refreshIfNeeded(old)`:
`DirectoryReader.openIfChanged(old, writer, true)`; `null` → `null`; else publish its `getSegmentInfos`, close the new
reader and rethrow on failure. Publishing a point `infos`: `writer.incRefDeleter(infos)`; build the record (`epoch =
directory.writerEpoch`, `version = infos.getVersion`, `baseGeneration = infos.getLastGeneration`, bytes by
`infos.write(new ByteBuffersIndexOutput(...))`, files `infos.files(false)` → `lookupEntries`, each must be `Complete`
else `IOException`); `publishCheckpoint`; on success `decRefDeleter` the previously held point and keep this one; on
failure `decRefDeleter(infos)` and rethrow. `afterClose`: release the held point (best effort, logged).
`tryIncRef`/`decRef`/`getRefCount` as in Lucene's `ReaderManager`.

- [ ] **Step 4: Run all tests** — `sbt test`: all pass.

- [ ] **Step 5: Commit** — `feat: AspenNrtPublisher publishes the writer's point at each refresh`

---

### Task 5: `AspenNrtReaderManager` (remote mode)

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/AspenNrtReaderManager.scala`
- Create: `src/main/scala/io/github/aspen_ddp/lucene/impl/NrtChoice.scala`
- Create: `src/main/scala/io/github/aspen_ddp/lucene/impl/CheckpointView.scala`
- Test: create `impl/NrtChoiceSuite.scala`, `NrtReaderManagerSuite.scala`

**Interfaces:**
- Consumes: Task 3 hooks; Task 4 publisher (in tests).
- Produces:
  ```scala
  // impl/NrtChoice.scala
  enum Shown:
    case Commit(generation: Long)
    case Checkpoint(epoch: Long, version: Long)
  final case class CheckpointMeta(epoch: Long, version: Long, baseGeneration: Long)
  object NrtChoice:
    /** What to show next, or None to keep the current reader */
    def choose(shown: Option[Shown], newestCommit: Long, checkpoint: Option[CheckpointMeta],
               skipped: Set[(Long, Long)]): Option[Shown]

  // impl/CheckpointView.scala — read-only Directory over a checkpoint's files
  final class CheckpointView(directory: AspenDirectory, files: Map[String, FileEntry]) extends Directory
    // openInput -> directory.openEntry; fileLength -> entry.length; listAll -> sorted names;
    // every write, rename, delete, lock -> UnsupportedOperationException; close does nothing

  final class AspenNrtReaderManager(directory: AspenDirectory, executor: Option[ExecutorService] = None)
      extends ReferenceManager[DirectoryReader]
  ```

- [ ] **Step 1: Write the failing tests**

`NrtChoiceSuite` (pure):
- no checkpoint, commit 3, shown none → `Commit(3)`; shown `Commit(3)` → `None`.
- checkpoint (1, 7, base 3), commit 3 → `Checkpoint(1, 7)`; commit 4 → `Commit(4)` (a commit after the checkpoint wins).
- checkpoint base -1, no commit (-1) → `Checkpoint`.
- checkpoint skipped → `Commit(newest)` if newer than shown, else `None`.
- shown `Checkpoint(1, 7)` and the same record → `None`; record (2, 1, base 3) → `Checkpoint(2, 1)`.
- no commit, no checkpoint → `None`.

`NrtReaderManagerSuite` (writer directory + publisher; reader on another `AspenDirectory` instance, remote mode):
- `"a reader sees published, uncommitted documents"`: commit 5, add 5, publish, `maybeRefresh()` → 10.
- `"a commit after a checkpoint is shown"`: then commit 3 more without publishing → 13 after refresh.
- `"an empty index with a published empty point opens with 0 documents"`; `"with neither commit nor checkpoint the
  constructor fails IndexNotFoundException"`.
- `"a checkpoint whose files were freed is skipped and the reader falls back to the newest commit"`: writer
  `reclaimGrace = 0`; commit 5, add 5, publish (C1); simulate a crash of the writer (`stopLeaseRenewal`), take over with a
  second writer directory (fast options), open an `IndexWriter` (its `IndexFileDeleter` deletes C1's files), run
  `reclaimNow()`; a manager constructed now shows 5 (the commit), and C1 is not tried again on the next refresh
  (assert via a test counter of skipped checkpoints = 1 after two refreshes).
- `"a reader on a checkpoint keeps reading it while the writer merges and reclaims"`: reader acquires a searcher on a
  checkpoint, writer `forceMerge(1)`, publishes, `reclaimNow()`; the old searcher still returns all stored ids.
- `"unchanged segments' readers are reused across a refresh"`: identity of a leaf's `SegmentReader` core cache key is
  equal before and after a refresh that only added a segment.

- [ ] **Step 2: Run them to see them fail** — `sbt 'testOnly *NrtChoiceSuite *NrtReaderManagerSuite'`.

- [ ] **Step 3: Implement**

`refreshIfNeeded` (and the constructor with no current reader), as spec steps 1–4:

```
attempts = 0
loop:
  target = NrtChoice.choose(shown(current), directory.newestCommitGeneration(), meta(directory.readCheckpoint()), skipped)
  target match
    None => return null                      // constructor: IndexNotFoundException if no current reader
    Commit(g) => infos = SegmentInfos.readCommit(directory, segmentFileName(g)); dir = directory
    Checkpoint(e, v) => infos = readCommit(view, bytes as ChecksumIndexInput, record.baseGeneration); dir = view
  try return StandardDirectoryReader.open(dir, infos, reusable(current, infos), null, executor)
  catch NoSuchFileException =>
    if target is a Checkpoint then skipped += (e, v)
    attempts += 1; if attempts == 2 then return null (constructor: rethrow)
```

`reusable(current, infos)`: the current reader's leaf `SegmentReader`s whose segment name *and* `info.getId` match a
segment of `infos` (Review Focus 1). The manager records which `Shown` each reader it returns came from (a map keyed by
reader, cleared by the reader's closed listener). `skipped` is bounded (keep the newest 64).

- [ ] **Step 4: Run all tests** — `sbt test`: all pass.

- [ ] **Step 5: Commit** — `feat: AspenNrtReaderManager shows the newest checkpoint or commit`

---

### Task 6: Mirror mode in the reader manager

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/AspenNrtReaderManager.scala`
- Test: `NrtReaderManagerSuite.scala` (mirror cases) or create `NrtMirrorSuite.scala`

**Interfaces:**
- Consumes: Task 3 `shownCommitGeneration`, `ensureLocal`, `holdLocal`, `listAll`.

- [ ] **Step 1: Write the failing tests** (mirror reader directory, writer remote or mirror on its own path)
- `"a mirror reader downloads a checkpoint's files and then shows it"`: after refresh, every file id of the record is
  local in the reader's mirror store and the count includes uncommitted docs.
- `"a commit still downloading is not beaten by an older checkpoint"`: publish C (base N), then commit N+1 with a
  blocked download (`beforeFile` hook blocks); refresh → still the previous reader (not C); unblock, refresh until
  shown → commit N+1's count.
- `"a cancelled checkpoint download keeps the current reader and the next refresh succeeds"` (Review Focus 2): block the
  checkpoint download in `beforeFile`, call `localMirror.get.downloader.cancelPending()`, unblock; that refresh returns
  no change (current reader kept, no exception, not skipped); the next refresh shows the checkpoint.
- `"closing a checkpoint reader releases its held files"` (Review Focus 5): reader on checkpoint C, writer merges and
  publishes C2, manager refreshes to C2 and the old searcher is released; C's merged-away files are removed by the next
  `listAll` sweep; while the old searcher was still acquired, they were not.
- `"closing the manager releases every hold"`.

- [ ] **Step 2: Run them to see them fail.**

- [ ] **Step 3: Implement**

Mirror mode only: for `Commit(g)`, if `shownCommitGeneration < Some(g)` call `directory.listAll()` (starts or advances
the download) and return `null`; else read the commit through the directory. For `Checkpoint`, `holdLocal(ids)` first,
then `ensureLocal(entries)`; `Cancelled` (or any download failure other than `NoSuchFileException`) releases the hold,
logs, and returns `null` without skipping; `NoSuchFileException` skips as in Task 5. The hold is released by the
returned reader's closed listener (`getReaderCacheHelper().addClosedListener`), or at once if opening fails;
`afterClose` releases every hold still taken.

- [ ] **Step 4: Run all tests** — `sbt test`: all pass.

- [ ] **Step 5: Commit** — `feat: mirror readers download a checkpoint before showing it`

---

### Task 7: End-to-end scenarios and `docs/Design.md`

**Files:**
- Modify: `src/test/scala/io/github/aspen_ddp/lucene/EndToEndSuite.scala`
- Modify: `docs/Design.md`, `Todo.txt` (remove item 1, renumber)

- [ ] **Step 1: Write the scenarios**
- `atest("a writer publishing every 200 ms with merges, two remote and two mirror NRT readers")`: the writer adds
  batches with a `TieredMergePolicy` that merges often and `publish()`es every 200 ms for ~5 s, committing every 2 s;
  each reader refreshes in a loop; each reader's observed counts never decrease and end equal to the writer's final
  count after a last publish.
- `atest("segment-name reuse after a takeover never shows another file's bytes")` (Review Focus 1): writer A commits ids
  `a0..a4`, adds `a5..a9`, publishes (uncommitted `_1`), crashes (`stopLeaseRenewal`); a reader acquires a searcher on
  A's checkpoint; writer B (fast options) takes over, adds `b0..b4`, publishes (Lucene reuses segment name `_1`); the old
  searcher still returns exactly `a0..a9`; after `maybeRefresh` the reader returns exactly `a0..a4 ∪ b0..b4`, with no
  `IllegalStateException`.

- [ ] **Step 2: Run them** — `sbt 'testOnly *EndToEndSuite'`: pass (fix what fails before going on).

- [ ] **Step 3: Update `docs/Design.md`**

Remove "near-real-time visibility … (kept possible)" from Not included; add an "NRT visibility (implemented)" part
under Reading (record, publisher, reader manager, choice rules, skipping, mirror holds); add `reclaimGrace` to Deletion
(Reclaimer step 2) and to Key trade-offs ("Deferred space reclamation"); describe the `nrt` key in Storage model;
add the checkpoint object to `AspenIndex.delete` step 3; revise "Commit-level visibility", the "not appropriate" NRT line
and "Open work"; list the new suites under End-to-end scenarios.

- [ ] **Step 4: Run everything** — `sbt test conformance/test`: all pass.

- [ ] **Step 5: Commit** — `feat: NRT end-to-end scenarios; document NRT visibility`
