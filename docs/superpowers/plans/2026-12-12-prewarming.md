# Prewarming and Per-Call Download Cancellation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Warm the hot files of a reader's new segments before `AspenNrtReaderManager` (or an application, through a public helper) shows it, and make each `Downloader.ensureLocal` call cancellable on its own so a mirror commit target no longer cancels a checkpoint download.

**Architecture:** `Downloader` gains a per-call `DownloadCall` token; `LocalMirror.Target` cancels only its own token. A new `Prewarm` object opens each new segment's files of the configured extensions (through compound readers where needed), prefetches them within a byte budget, and waits for remote loads (a new waitable prefetch on `AspenIndexInput`/`ChunkReader`) up to a time limit, running on its own daemon pool. The manager calls it after opening a reader and before tracking/returning it.

**Tech Stack:** Scala 3, Lucene 10.x, Aspen, Scaffeine, ScalaTest (`LuceneAspenSuite`, `atest`, `blockingly`).

**Spec:** `docs/superpowers/specs/2026-12-12-prewarming-design.md`

## Global Constraints

- Defaults: `maxBytes` 64 MiB (`64L * 1024 * 1024`), `timeout` 5 s, `extensions` `Vector("tip", "kdi", "nvd", "liv", "tim")`; either limit 0 disables warming.
- `prewarm` is the **last** parameter of `DirectoryOptions`.
- Warming never fails a refresh except `AlreadyClosedException` (directory closed); every other failure, `NoSuchFileException` included, is logged at warn and swallowed.
- Only files the previous reader's leaves did not use are warmed, keyed by (segment id, file name).
- Budget counts file bytes asked for, cached or not.
- Mirror mode: an input that would be read remotely (`AspenIndexInput`) is closed unwarmed.
- Crash-only: a warm that outlives its time limit starts nothing new, waits for loads already started, then closes every input it opened. Nothing needs close.
- **Deviation from the spec, decided while planning:** warming runs on a JVM-wide daemon cached thread pool owned by `Prewarm` (threads named `lucene-aspen-prewarm-N`), not the directory's `ExecutionContext`: the task blocks on Aspen reads whose callbacks may need the directory's context, which could deadlock a bounded one.
- No stored-format change. No code under `io.github.aspen_ddp.aspen`. Scala 3 quiet syntax; indented if/then/else.
- `docs/Design.md` is updated in the same task as the behaviour it describes.

## Review Focus

1. The directory closes while a warm continues past its time limit: the background task must swallow `AlreadyClosedException` and still close its inputs (test in Task 3).
2. A reader with no `SegmentReader` leaves (empty commit): warming does nothing and does not throw (test in Task 3).
3. `previous` is the same reader, or a reader already closed: same reader warms nothing; a closed one is treated as no previous reader rather than throwing (tests in Task 3).
4. Extensions written as `".tip"` or `"TIP"`: rejected by `PrewarmOptions` validation, not silently never matching (test in Task 3).
5. A refresh whose warm is stuck in a slow open still shows the new reader at about the time limit (test in Task 4).

---

### Task 1: Per-call download cancellation

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/impl/Downloader.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/impl/LocalMirror.scala` (class `Target`, ~lines 320-341)
- Modify: `docs/Design.md` (Local mirror mode "Refresh" bullet, ~line 334; NRT "Mirror mode" bullet, ~line 472)
- Test: `src/test/scala/io/github/aspen_ddp/lucene/impl/DownloaderSuite.scala`, `src/test/scala/io/github/aspen_ddp/lucene/NrtMirrorSuite.scala`

**Interfaces:**
- Produces:
  - `final class DownloadCall private[impl] (private[impl] val number: Long)` in `Downloader.scala`, with `def cancel(): Unit` and `def isCancelled: Boolean`.
  - `Downloader.newCall(): DownloadCall`
  - `Downloader.ensureLocal(files: Seq[(String, FileEntry)], call: DownloadCall): Future[Unit]`; the existing `ensureLocal(files)` stays, using `newCall()`.
  - `Downloader.cancelPending()` unchanged in meaning (cancels every call numbered so far); used by `LocalMirror.close()` and existing tests.

- [ ] **Step 1: Write the failing tests** in `DownloaderSuite`, modelled on the existing "parallelism bounds..." test (parallelism 1, `beforeFile` gate):

```scala
atest("cancelling one call stops only its files not yet started"):
  // a = newCall(); first = ensureLocal(fs.take(2), a); second = ensureLocal(fs.drop(2))
  // once f1 has entered the gate: a.cancel(); open the gate
  r1.failed.get.getClass.getSimpleName should be ("Cancelled")
  r2.isSuccess should be (true)
  e.downloader.downloadsStarted should be (2L)   // f1 and f3; f2 never began

atest("a file a cancelled call queued is started by another call waiting on it"):
  // a = newCall(); first = ensureLocal(Seq(f1, f2), a); second = ensureLocal(Seq(f2))
  // once f1 has entered the gate: a.cancel(); open the gate
  r1.failed.get.getClass.getSimpleName should be ("Cancelled")
  r2.isSuccess should be (true)
  e.store.isLocal(f2.fileId) should be (true)
```

And in `NrtMirrorSuite` (writer with `parallelism = 1`, using the existing `Gate`):

```scala
atest("a newer commit cancelling the mirror's target does not cancel a running checkpoint download"):
  // commit "c" x5, awaitShown; add "u" x5, publish; withManager:
  //   before = acquire; set beforeFile = gate.hook; refresh = Future(maybeRefreshBlocking)
  //   gate.entered; add "v" x5; writer.commit(); rd.listAll()   (target for commit N+1 starts, queued)
  //   writer.commit() after adding "w" x5; rd.listAll()           (cancels that target)
  //   gate.open(); await refresh
  (after ne before, manager.skippedCount, numDocs(after)) should be ((true, 0, 10))
```

- [ ] **Step 2: Run them to verify they fail**

Run: `sbt 'testOnly *DownloaderSuite *NrtMirrorSuite -- -z "cancel"'`
Expected: the two new Downloader tests fail to compile (`newCall` undefined); after stubbing, the mirror test fails with the reader kept (`after ne before` false).

- [ ] **Step 3: Implement `DownloadCall` and route cancellation through it**

`cancelled(call)` becomes `call.isCancelled || call.number <= cancelledUpTo.get`; `ensureOne`/`download`/the shared-file `recoverWith` take the `DownloadCall` instead of the `Long`. `newCall()` numbers calls from the existing `calls` counter. In `LocalMirror.Target`, hold one `downloader.newCall()` for the target's life; `cancel()` cancels it (no `cancelPending()`); `call(requested)` passes it, and if the target was cancelled or the mirror closed afterwards, cancels it. `LocalMirror.close()` keeps `cancelPending()`.

- [ ] **Step 4: Update `docs/Design.md`**

In the Local mirror "Refresh" bullet, say a newer commit cancels the files not yet begun of the running target's own download calls only; other downloads (an NRT reader's checkpoint) are unaffected. In the NRT "Mirror mode" bullet, say a checkpoint download is cancelled only by the directory's close.

- [ ] **Step 5: Run the suites to verify they pass**

Run: `sbt 'testOnly *DownloaderSuite *NrtMirrorSuite *MirrorDirectorySuite'`
Expected: all pass, including the existing `cancelPending` tests.

- [ ] **Step 6: Commit**

```bash
git add src/main/scala/io/github/aspen_ddp/lucene/impl/Downloader.scala src/main/scala/io/github/aspen_ddp/lucene/impl/LocalMirror.scala src/test docs/Design.md
git commit -m "feat: cancel mirror downloads per call, so a commit target no longer cancels a checkpoint download"
```

---

### Task 2: Waitable prefetch for remote inputs

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/impl/ChunkReader.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/impl/AspenIndexInput.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/impl/AspenIndexInputSuite.scala`

**Interfaces:**
- Produces:
  - `ChunkReader.prefetchLoaded(pos: Long, len: Long): Future[Unit]`: as `prefetch` (clipped, only blocks not cached or loading), completing when those loads complete; fails if one fails.
  - `AspenIndexInput.prefetchLoaded(offset: Long, length: Long): Future[Unit]` (`private[lucene]`): clipped like `prefetch`, relative to the input's `base`; `ensureOpen()` first; `Future.unit` for an empty range.

- [ ] **Step 1: Write the failing tests** (file of 10 000 bytes, blockSize 512, chunk 4096, own `BlockCache`):

```scala
atest("prefetchLoaded completes once every block of the range is cached"):
  // in.prefetchLoaded(1000, 5000) awaited
  // every BlockKey covering [1000, 6000) is in cache.contains; cache.stats.hits unchanged

atest("prefetchLoaded of a slice loads the slice's range of the file"):
  // s = in.slice("s", 4096, 2000); s.prefetchLoaded(0, 2000) awaited
  // keys of chunk 1, blocks 0..3 cached; no key of chunk 0 cached

atest("prefetchLoaded of a cached range starts no load"):
  // read [0, 2048) first; misses = cache.stats.misses; prefetchLoaded(0, 2048) awaited
  cache.stats.misses should be (misses)
```

- [ ] **Step 2: Run them to verify they fail**

Run: `sbt 'testOnly *AspenIndexInputSuite -- -z "prefetchLoaded"'`
Expected: compile failure, `prefetchLoaded` not a member.

- [ ] **Step 3: Implement both methods**

`ChunkReader.prefetchLoaded` sequences the futures `fetch(from, to - from, onlyMissing = true)` returns; `prefetch` may delegate to it and drop the result.

- [ ] **Step 4: Run the suite to verify it passes**

Run: `sbt 'testOnly *AspenIndexInputSuite'`
Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add src/main/scala/io/github/aspen_ddp/lucene/impl/ChunkReader.scala src/main/scala/io/github/aspen_ddp/lucene/impl/AspenIndexInput.scala src/test/scala/io/github/aspen_ddp/lucene/impl/AspenIndexInputSuite.scala
git commit -m "feat: a prefetch of remote inputs that can be waited on"
```

---

### Task 3: `PrewarmOptions` and the `Prewarm` helper

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/DirectoryOptions.scala`
- Create: `src/main/scala/io/github/aspen_ddp/lucene/Prewarm.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/impl/CheckpointView.scala` (make `directory` a `private[lucene] val`)
- Test: create `src/test/scala/io/github/aspen_ddp/lucene/PrewarmSuite.scala`

**Interfaces:**
- Consumes: `AspenIndexInput.prefetchLoaded` (Task 2).
- Produces:
  - `final case class PrewarmOptions(maxBytes: Long = 64L * 1024 * 1024, timeout: FiniteDuration = 5.seconds, extensions: Vector[String] = Vector("tip", "kdi", "nvd", "liv", "tim"))` with `def enabled: Boolean = maxBytes > 0 && timeout > Duration.Zero`; requires `maxBytes >= 0`, `timeout >= Duration.Zero`, and each extension non-empty, lower-case, without a dot.
  - `DirectoryOptions(..., mirror, prewarm: PrewarmOptions = PrewarmOptions())`.
  - `private[lucene] final case class WarmReport(files: Vector[String], bytes: Long, skippedRemote: Int, timedOut: Boolean, finished: Future[Unit])`. `files` are the names prefetched (sub-file names for compound segments, e.g. `_0.tip`), in order; `finished` completes once the task has closed every input; `WarmReport.empty` has `finished = Future.unit`.
  - `object Prewarm`:
    - `def warm(reader: DirectoryReader, previous: Option[DirectoryReader], options: PrewarmOptions): Unit` (public).
    - `private[lucene] def run(reader: DirectoryReader, previous: Option[DirectoryReader], options: PrewarmOptions, beforeOpen: String => Unit = _ => ()): WarmReport`. `warm` calls it.

- [ ] **Step 1: Write the failing tests** in `PrewarmSuite` (remote directory, `blockSize = 512`, own `BlockCache` per test, `NoMergePolicy`, `setUseCompoundFile(false)` unless stated; documents with a `TextField`, a `LongPoint` and a `StringField`). A helper `cachedFully(dir, cache, name)` looks up the entry (`dir.lookupEntries`) and checks every `BlockKey` of `[0, length)` is in the cache.

```scala
atest("warms the listed files of a new reader's segments, in extension order"):
  r.files.map(IndexFileNames.getExtension).distinct should be (Vector("tip", "kdi", "nvd", "tim"))
  r.files.forall(cachedFully(dir, cache, _)) should be (true)
  r.files.exists(_.endsWith(".fdt")) should be (false)

atest("warms only files the previous reader did not use"):
  // reader1 on segment _0; add docs (new segment _1) and delete one doc of _0; reader2 = openIfChanged
  // run(reader2, Some(reader1), opts)
  r.files.filter(_.startsWith("_0")) should be (Vector("_0_1.liv"))
  r.files.exists(_.startsWith("_1")) should be (true)

atest("the byte budget bounds the bytes asked for"):
  // maxBytes = 1000
  r.bytes should be (1000L)          // the index's listed files exceed 1000 bytes
  r.files.head should endWith (".tip")

atest("compound segments are warmed through their entries"):
  // setUseCompoundFile(true)
  r.files should contain ("_0.tip")
  // some block of _0.cfs is cached

atest("the time limit bounds the warm; the task then closes its inputs"):
  // timeout = 300.millis; beforeOpen blocks on a latch for the second file
  elapsed should be < 3.seconds
  r.timedOut should be (true)
  // release the latch; await r.finished (completes)

atest("a failing file is logged and the others are still warmed"):
  // beforeOpen throws NoSuchFileException for the first .tip
  r.files should not contain (firstTip)
  r.files.nonEmpty should be (true)

atest("zero maxBytes or zero timeout warms nothing"):
  r.files should be (empty); cache.stats.misses should be (missesBefore)

atest("a closed directory propagates AlreadyClosedException"):
  // open reader, close dir, run(...) => an[AlreadyClosedException] should be thrownBy

atest("closing the directory during a warm past its time limit still finishes the task"):   // Review Focus 1
  // timeout 200ms, beforeOpen blocks; after run returns: close dir, release latch
  // await r.finished: completes (no failure escapes)

atest("a reader with no segments warms nothing"):                                          // Review Focus 2
  // commit an empty index; r.files should be (empty)

atest("the same reader as previous warms nothing; a closed previous counts as none"):      // Review Focus 3
  run(reader, Some(reader), o).files should be (empty)
  // previous closed: run(reader2, Some(closedReader1), o).files includes _0's listed files

test("extensions with a dot or upper case are rejected"):                                  // Review Focus 4
  an[IllegalArgumentException] should be thrownBy PrewarmOptions(extensions = Vector(".tip"))
  an[IllegalArgumentException] should be thrownBy PrewarmOptions(extensions = Vector("TIP"))

atest("warm works on a plain openIfChanged reader"):
  // Prewarm.warm(reader2, Some(reader1), opts) does not throw; _1.tip is cachedFully
```

- [ ] **Step 2: Run them to verify they fail**

Run: `sbt 'testOnly *PrewarmSuite'`
Expected: compile failure, `Prewarm`/`PrewarmOptions` undefined.

- [ ] **Step 3: Add `PrewarmOptions` and the `prewarm` parameter** in `DirectoryOptions.scala`, with the validation above.

- [ ] **Step 4: Implement `Prewarm.run`**

1. Return `WarmReport.empty` if `!options.enabled`.
2. Previous files: for each `SegmentReader` leaf of `previous` (an `AlreadyClosedException` while reading them counts as no previous reader), the pairs `(StringHelper.idToString(sci.info.getId), name)` for `name` in `sci.files()`.
3. Candidates, from the `SegmentReader` leaves of `reader` not already in `previous` (by identity): each file of `sci.files()` whose pair is not in the previous set; a `.cfs` stands for its sub-files, listed through `sci.info.getCodec.compoundFormat().getCompoundReader(sci.info.dir, sci.info)`; keep those whose extension is in `options.extensions`. Order: extension priority, then segment `maxDoc` ascending.
4. Run the task on the `Prewarm` pool: for each candidate while not stopped and budget remains, `beforeOpen(name)`, open it (`IOContext.DEFAULT`) from the segment's directory or compound reader; if the directory is mirrored (`AspenDirectory.options.mirror`, through `CheckpointView.directory` and `FilterDirectory.unwrap`) and the input is an `AspenIndexInput`, close it and count `skippedRemote`; otherwise prefetch `min(length, remaining)` from offset 0: `prefetchLoaded` for an `AspenIndexInput` (collect the future), `prefetch` for any other. A per-file `NonFatal` other than `AlreadyClosedException` is logged at warn and skipped. Afterwards wait for every collected load (failures ignored), then close every input and compound reader; complete `finished`.
5. The caller waits for the task up to `options.timeout`. On timeout, set the stop flag and return `timedOut = true`. An `AlreadyClosedException` the task hit within the time limit is rethrown by the caller; after the time limit it is swallowed.

- [ ] **Step 5: Run the suite to verify it passes**

Run: `sbt 'testOnly *PrewarmSuite'`
Expected: all pass.

- [ ] **Step 6: Commit**

```bash
git add src/main/scala/io/github/aspen_ddp/lucene/DirectoryOptions.scala src/main/scala/io/github/aspen_ddp/lucene/Prewarm.scala src/main/scala/io/github/aspen_ddp/lucene/impl/CheckpointView.scala src/test/scala/io/github/aspen_ddp/lucene/PrewarmSuite.scala
git commit -m "feat: Prewarm warms the hot files of a reader's new segments within a byte and time budget"
```

---

### Task 4: Warming in `AspenNrtReaderManager`, docs, Todo

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/AspenNrtReaderManager.scala` (`openNewest`, fields above `current = ...`)
- Modify: `docs/Design.md` (Reading, NRT visibility, Operational requirements "Memory", Open work), `Todo.txt`, `docs/superpowers/specs/2026-12-12-prewarming-design.md` (status line)
- Test: `src/test/scala/io/github/aspen_ddp/lucene/NrtReaderManagerSuite.scala`, `src/test/scala/io/github/aspen_ddp/lucene/NrtMirrorSuite.scala`

**Interfaces:**
- Consumes: `Prewarm.run`, `WarmReport`, `DirectoryOptions.prewarm` (Task 3).
- Produces (tests only): `private[lucene] @volatile var beforeWarmOpen: String => Unit` and `private[lucene] def lastWarm: Option[WarmReport]` on the manager, declared before the `current = openNewest(None)` line so they are initialized when the constructor warms.

- [ ] **Step 1: Write the failing tests**

In `NrtReaderManagerSuite` (reader directory with its own `BlockCache`):

```scala
atest("the constructor warms every segment"):
  manager.lastWarm.get.files.exists(_.endsWith(".tip")) should be (true)

atest("a refresh to a checkpoint warms its new segments before showing it"):
  // commit, manager, add + publish, maybeRefresh
  val r = manager.lastWarm.get
  r.files.exists(_.startsWith(newSegment)) should be (true)
  r.files.filter(_.startsWith(newSegment)).forall(cachedFully(rd, cache, _)) should be (true)
  r.files.exists(_.startsWith(oldSegment)) should be (false)

atest("a refresh to a commit warms its new segments"):
  // as above, with writer.commit() instead of publish

atest("a refresh stuck in warming shows the new reader at about the time limit"):       // Review Focus 5
  // rd options prewarm timeout 300ms; manager.beforeWarmOpen blocks on a latch
  // add + publish; time maybeRefreshBlocking
  elapsed should be < 3.seconds
  numDocs(manager) should be (10)
  // release the latch
```

In `NrtMirrorSuite`:

```scala
atest("in mirror mode warming skips files that are not local"):
  // rd open (mirror), gate beforeFile; add + commit; construct the manager (reads the new commit remotely)
  manager.lastWarm.get.skippedRemote should be > 0
  // open the gate

atest("a checkpoint refresh in mirror mode warms its local files"):
  manager.lastWarm.get.files.nonEmpty should be (true)
  manager.lastWarm.get.skippedRemote should be (0)
```

- [ ] **Step 2: Run them to verify they fail**

Run: `sbt 'testOnly *NrtReaderManagerSuite *NrtMirrorSuite -- -z "warm"'`
Expected: compile failure, `lastWarm` undefined.

- [ ] **Step 3: Call the warmer in `openNewest`**

After `opened` is computed and before `track`: `Prewarm.run(reader, old, directory.options.prewarm, beforeWarmOpen)`, store the report in `lastWarm`. If it throws, close the opened reader (its closed listeners release a checkpoint's hold and view files) and rethrow. Warming swallows gone files, so the existing gone-file `catch` never sees them from here.

- [ ] **Step 4: Update the docs**

- `docs/Design.md` "Reading": a **Warming** part covering when it runs (manager after open, before showing; `Prewarm.warm` for applications), what (new files by (segment id, name), the extension list and order, compound sub-files), bounds and defaults (64 MiB counted as file bytes asked for; 5 s covering opens and loads; zero disables; on timeout the task finishes in the background and closes its inputs), mirror mode (`madvise` via `prefetch`; remote inputs skipped), failures (logged; `AlreadyClosedException` propagates), its own daemon pool, and the cost (one extra registration per warmed file in remote mode).
- NRT visibility section: the refresh warms the new reader before showing it.
- Operational requirements "Memory": warming fills up to `prewarm.maxBytes` of the block cache per refresh.
- "Open work": remove the first bullet.
- `Todo.txt`: remove item 1 and renumber the rest.
- The spec's status line: `Status: implemented; docs/Design.md describes what was built.`

- [ ] **Step 5: Run the whole test suite and conformance**

Run: `sbt test conformance/test`
Expected: all pass.

- [ ] **Step 6: Publish locally**

Run: `sbt publishLocal`
Expected: success (lucene-aspen-opensearch consumes it).

- [ ] **Step 7: Commit**

```bash
git add src docs Todo.txt
git commit -m "feat: AspenNrtReaderManager warms new segments before showing a reader"
```
