# On-disk block cache tier Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** An opt-in, size-bounded, restart-surviving on-disk tier below the in-memory `BlockCache`, for remote mode.

**Architecture:** An internal `impl.DiskTier` stores one file per block (`blocks/<xx>/<fileId>.<chunk>.<offset>.<length>`,
a length-prefixed protobuf header with the key and CRC32C, then the data), indexed by a Scaffeine cache weighted by file
size whose eviction deletes the file. `BlockCache` owns an optional `DiskTier` built from `DiskCacheOptions`: a memory
miss asks the disk tier before calling the Aspen load, and a block loaded from Aspen is offered to the tier
asynchronously. `ChunkReader` batches from Aspen only the blocks in neither tier.

**Tech Stack:** Scala 3, Scaffeine/Caffeine, os-lib, ScalaPB (`src/main/protobuf/lucene_aspen.proto`), ScalaTest,
Lucene 10 test framework (conformance).

**Spec:** `docs/superpowers/specs/2026-12-13-disk-block-cache-design.md`

## Global Constraints

- Crash-only: nothing depends on `close()`; a crash leaves a tier the next open can use (temps deleted, files reindexed).
- os-lib for filesystem work; java.nio only for the file lock, and for an fsync of the manifest. Scaffeine for the index.
- Persisted formats in `lucene_aspen.proto` (must not import Aspen's `codec.proto`), each with `format_version = 1`.
- No fsync per block. The caller never waits for a disk write. Disk access only on the tier's own threads, named
  `lucene-aspen-disk-cache-N`, daemon.
- A block read from disk is never wrong bytes; a disk failure never fails a read (falls back to Aspen).
- With no disk tier, `BlockCache` behaves exactly as today; `BlockCache.shared` stays memory-only.
- Nothing in a package under `io.github.aspen_ddp.aspen`. Quiet Scala 3 syntax.
- Linux only, as for mirror mode.

## Review Focus

1. **Two `BlockCache`s on one path in one JVM** (an application constructing its cache twice): the second fails
   `DiskCacheInUse` and the first keeps its OS lock. Test in Task 2.
2. **A disk full mid-run** (writes start failing after many succeeded): reads keep working from memory/Aspen, and the
   warn log is rate-limited, not one line per block. Test in Task 2 (count log calls through the failure seam's counter).
3. **Restart onto a directory whose total exceeds a now-smaller `maxBytes`** (operator lowered the limit): after the
   scan the indexed weight is at most `maxBytes` and evicted files are gone from disk. Test in Task 3.
4. **A block evicted while a reader is fetching it from disk**: the read either returns the right bytes or falls back
   to Aspen; never fails. Test in Task 4.
5. **A `BlockCache` closed while directories still use it**: reads keep working memory-only, no exception. Test in
   Task 4.

---

## File Structure

- `src/main/protobuf/lucene_aspen.proto` — add `DiskCacheManifest`, `DiskBlockHeader`.
- `src/main/scala/io/github/aspen_ddp/lucene/impl/DiskBlockFiles.scala` (new) — pure format: block file names and
  bytes. No I/O.
- `src/main/scala/io/github/aspen_ddp/lucene/impl/DiskTier.scala` (new) — the tier: open/lock/manifest, threads, index
  and eviction, read/write, scan, close.
- `src/main/scala/io/github/aspen_ddp/lucene/DirectoryOptions.scala` — add `DiskCacheOptions`.
- `src/main/scala/io/github/aspen_ddp/lucene/Errors.scala` — add `DiskCacheInUse`.
- `src/main/scala/io/github/aspen_ddp/lucene/BlockCache.scala` — optional disk tier, `onDisk`, `diskStats`, `close`.
- `src/main/scala/io/github/aspen_ddp/lucene/impl/ChunkReader.scala` — batch only blocks in neither tier.
- Tests: `impl/DiskBlockFilesSuite.scala`, `impl/DiskTierSuite.scala`, `BlockCacheDiskSuite.scala` (new);
  `impl/AspenIndexInputSuite.scala`, `EndToEndSuite.scala` (extend); conformance `TestAspenDiskCacheDirectory.scala`
  (new), `TestAspenDirectory.scala` (thread filter).
- Docs: `docs/Design.md`, `Todo.txt`, `README.md`, the spec's Status line.

---

### Task 1: Block file format

**Files:**
- Modify: `src/main/protobuf/lucene_aspen.proto` (append)
- Create: `src/main/scala/io/github/aspen_ddp/lucene/impl/DiskBlockFiles.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/impl/DiskBlockFilesSuite.scala`

**Interfaces:**
- Produces:
  - proto `message DiskCacheManifest { uint32 format_version = 1; }`
  - proto `message DiskBlockHeader { uint32 format_version = 1; bytes file_id = 2; uint32 chunk = 3; uint32 offset = 4; uint32 length = 5; uint32 crc32c = 6; }` (`file_id` 16 bytes big-endian, as `MirrorManifest.index_id`)
  - `object DiskBlockFiles` in package `io.github.aspen_ddp.lucene.impl`:
    - `def relativePath(key: BlockKey): os.SubPath` — `<xx>/<fileId>.<chunk>.<offset>.<length>`, `<xx>` the first two
      characters of `fileId.toString`
    - `def parse(fileName: String): Option[BlockKey]` — inverse of the last path segment; `None` for anything else
      (temps `<name>.<uuid>.tmp` included)
    - `def encode(key: BlockKey, data: Array[Byte]): Array[Byte]` — 4-byte big-endian header length, header bytes, data
    - `def decode(key: BlockKey, file: Array[Byte]): Option[Array[Byte]]` — `Some(data)` only if the prefix and header
      parse, `format_version == 1`, the header's key equals `key`, exactly `key.length` bytes follow the header, and
      CRC32C (`java.util.zip.CRC32C`) of them matches; never throws

- [ ] **Step 1: Write the failing tests** (`DiskBlockFilesSuite extends AnyFunSuite with Matchers`)

```scala
private val key = BlockKey(UUID.fromString("0a1b2c3d-0000-0000-0000-000000000001"), 3, 65536, 5)
private val data = Array[Byte](1, 2, 3, 4, 5)

test("relativePath and parse are inverses; other names do not parse"):
  DiskBlockFiles.relativePath(key).toString shouldBe "0a/0a1b2c3d-0000-0000-0000-000000000001.3.65536.5"
  DiskBlockFiles.parse(DiskBlockFiles.relativePath(key).last) shouldBe Some(key)
  DiskBlockFiles.parse(DiskBlockFiles.relativePath(key).last + s".${UUID.randomUUID()}.tmp") shouldBe None
  DiskBlockFiles.parse("manifest") shouldBe None
  DiskBlockFiles.parse("0a1b2c3d-0000-0000-0000-000000000001.3.x.5") shouldBe None

test("encode then decode returns the data"):
  DiskBlockFiles.decode(key, DiskBlockFiles.encode(key, data)).map(_.toSeq) shouldBe Some(data.toSeq)

test("decode rejects damaged and foreign files"):
  val good = DiskBlockFiles.encode(key, data)
  DiskBlockFiles.decode(key, Array.emptyByteArray) shouldBe None                       // zero-length
  DiskBlockFiles.decode(key, new Array[Byte](good.length)) shouldBe None               // zero-filled
  DiskBlockFiles.decode(key, good.dropRight(1)) shouldBe None                          // truncated
  DiskBlockFiles.decode(key, good :+ 0.toByte) shouldBe None                           // trailing bytes
  DiskBlockFiles.decode(key, good.updated(good.length - 1, 9.toByte)) shouldBe None    // bad CRC
  DiskBlockFiles.decode(key.copy(chunk = 4), good) shouldBe None                       // another block's file
  DiskBlockFiles.decode(key, Array.fill(4)(0x7f.toByte) ++ good.drop(4)) shouldBe None // absurd header length
```

Also a test that a header with `format_version = 2` (built with `codec.DiskBlockHeader` directly) decodes to `None`.

- [ ] **Step 2: Run to verify they fail**

Run: `sbt 'testOnly *DiskBlockFilesSuite'`
Expected: compilation failure (`DiskBlockFiles` not found).

- [ ] **Step 3: Add the proto messages and implement `DiskBlockFiles`**

Put a comment on each message as the file's others have (`DiskCacheManifest`: the `manifest` file of a disk-tier
directory; `DiskBlockHeader`: precedes each block's bytes in its file). `decode` catches `NonFatal` → `None`.

- [ ] **Step 4: Run to verify they pass**

Run: `sbt 'testOnly *DiskBlockFilesSuite'`
Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add src/main/protobuf/lucene_aspen.proto src/main/scala/io/github/aspen_ddp/lucene/impl/DiskBlockFiles.scala src/test/scala/io/github/aspen_ddp/lucene/impl/DiskBlockFilesSuite.scala
git commit -m "feat: on-disk block file format for the disk cache tier"
```

---

### Task 2: DiskTier: open, read, write, eviction, close

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/impl/DiskTier.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/DirectoryOptions.scala`, `src/main/scala/io/github/aspen_ddp/lucene/Errors.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/impl/DiskTierSuite.scala`

**Interfaces:**
- Consumes: `DiskBlockFiles` (Task 1), `codec.DiskCacheManifest`.
- Produces:
  - `final case class DiskCacheOptions(path: os.Path, maxBytes: Long)` in package `io.github.aspen_ddp.lucene`,
    `require(maxBytes > 0, ...)` in the style of `MirrorOptions`.
  - `class DiskCacheInUse(val path: String) extends IOException(s"Disk cache directory $path is in use by another BlockCache")` in `Errors.scala`.
  - `final class DiskTier` in `impl`, with `object DiskTier { def open(options: DiskCacheOptions): DiskTier }` and:
    - `def read(key: BlockKey): Future[Option[Array[Byte]]]` — `None` on a miss, a file gone, a failed or invalid read
      (the file is deleted and the entry removed), or once closed. Completes at once with `None` when the key is not
      indexed and no scan is running (no pool hop on a plain miss). Counts a disk hit or miss.
    - `def offer(key: BlockKey, data: Array[Byte]): Unit` — best-effort asynchronous write; returns at once.
    - `def touch(key: BlockKey): Unit` — `getIfPresent` on the index, nothing else.
    - `def contains(key: BlockKey): Boolean` — the index only; never touches the filesystem.
    - `def stats: (hits: Long, misses: Long, bytes: Long)` — `bytes` the index's weighted size.
    - `def close(): Unit` — idempotent.
    - Test seams: `@volatile private[lucene] var beforeWrite: () => Unit = () => ()` (called before each temp write);
      `private[lucene] def cleanUp(): Unit` (the index's `cleanUp()`); `private[lucene] def writeFailuresLogged: Long`.

**Behaviour to implement** (spec: Layout on disk, Writing a block, The index and eviction, Threads, Close):
- `open`: `os.makeDir.all(path)`; JVM-wide registry keyed on the real path, added before opening `cache.lock` (as
  `LocalStore.open`: a held key throws `DiskCacheInUse`); `tryLock` on `cache.lock` (null or
  `OverlappingFileLockException` → `DiskCacheInUse`); manifest: if absent, `path` must contain nothing but `cache.lock`
  (else `IOException` naming the path: "not a disk cache directory"), then write it as `LocalStore` writes its manifest
  (temp, force, atomic move, fsync of the directory); if present and `format_version != 1`, `IOException`. Every
  failure after the registry add releases what was taken. Task 3 adds the scan; until then an existing `blocks/` is
  ignored.
- Threads: an *io* executor, fixed 4 daemon threads, unbounded queue, for reads, deletes and the index's maintenance
  (`Scaffeine().executor(io)`); a *write* executor, fixed 2 daemon threads, `ArrayBlockingQueue(1024)` with
  `DiscardPolicy` (a dropped write is fine). Both name threads `lucene-aspen-disk-cache-N` from one shared counter.
- Index: `Scaffeine().maximumWeight(maxBytes).weigher((_, w: Int) => w).removalListener(...)` building
  `Cache[BlockKey, Int]`, weight = encoded file size. The removal listener acts only on `RemovalCause.SIZE`: under the
  key's stripe lock (64 `ReentrantLock`s by `key.hashCode`), delete the file only if the index has no entry for the key.
- Write (`offer`): drop if closed or already indexed; on the write executor, under the stripe lock: `beforeWrite()`,
  write `encode(key, data)` to `<final>.<uuid>.tmp` (`os.write`, `createFolders = true`), `os.move(..., atomicMove =
  true, replaceExisting = true)`, then `index.put`. A failure deletes the temp and logs at warn at most once per 60 s,
  with the count suppressed since the last warn (`writeFailuresLogged` counts warns emitted).
- Read: on io, `os.read.bytes` then `decode`; a missing file → entry removed, `None`; invalid → file deleted, entry
  removed, `None`, logged at debug; any other exception → same as invalid but logged at warn.
- Close: set closed, `shutdown()` both executors (no wait), release lock, close channel, remove registry key.

- [ ] **Step 1: Write the failing tests** (`DiskTierSuite extends AnyFunSuite with Matchers with Eventually`, each test on `os.temp.dir()`, patience 10 s)

```scala
private def key(i: Int) = BlockKey(fid, 0, i * 100, 100)
private def bytes(i: Int) = Array.fill[Byte](100)(i.toByte)
private def read(t: DiskTier, k: BlockKey) = Await.result(t.read(k), 10.seconds)

test("offer then read returns the bytes; a miss is None at once"):
  val t = DiskTier.open(DiskCacheOptions(root, 1L << 20))
  t.read(key(9)).value shouldBe Some(Success(None))
  t.offer(key(1), bytes(1))
  eventually(t.contains(key(1)) shouldBe true)
  read(t, key(1)).map(_.toSeq) shouldBe Some(bytes(1).toSeq)
  os.exists(root / "blocks" / DiskBlockFiles.relativePath(key(1))) shouldBe true
  t.stats.hits shouldBe 1L

test("open creates manifest and cache.lock; a second open fails DiskCacheInUse, also through a symlink; after close it opens again")
// as LocalStoreSuite's first and symlink tests, including the child-JVM TryLock check that the OS lock survives the failed open

test("an unknown manifest version, or a non-empty directory without a manifest, fails open with IOException")
// write codec.DiskCacheManifest(formatVersion = 2) to root/"manifest"; and separately a root holding "stray.txt"

test("size eviction keeps the weight under maxBytes and deletes evicted files"):
  val w = DiskBlockFiles.encode(key(0), bytes(0)).length
  val t = DiskTier.open(DiskCacheOptions(root, 10L * w))
  (0 until 50).foreach(i => t.offer(key(i), bytes(i)))
  eventually:
    t.cleanUp()
    t.stats.bytes should be <= (10L * w)
    os.walk(root / "blocks").count(os.isFile(_)) shouldBe (t.stats.bytes / w).toInt

test("a corrupted or vanished file reads as None and leaves the index"):
  // offer key(1), key(2); overwrite key(1)'s file with zeros; delete key(2)'s file
  read(t, key(1)) shouldBe None; t.contains(key(1)) shouldBe false; os.exists(file1) shouldBe false
  read(t, key(2)) shouldBe None; t.contains(key(2)) shouldBe false

test("failing writes never throw, leave no temps and log at most once per interval"):
  t.beforeWrite = () => throw new IOException("disk full")
  (0 until 200).foreach(i => t.offer(key(i), bytes(i)))   // must not throw
  eventually(os.walk(root / "blocks").exists(_.last.endsWith(".tmp")) shouldBe false)
  Thread.sleep(500)
  t.writeFailuresLogged shouldBe 1L
  t.stats.bytes shouldBe 0L

test("after close, read is None and offer does nothing"):
  t.close(); read(t, key(1)) shouldBe None; t.offer(key(5), bytes(5)); t.close() // idempotent
```

- [ ] **Step 2: Run to verify they fail**

Run: `sbt 'testOnly *DiskTierSuite'`
Expected: compilation failure (`DiskTier`, `DiskCacheOptions` not found).

- [ ] **Step 3: Implement `DiskCacheOptions`, `DiskCacheInUse` and `DiskTier` as above**

- [ ] **Step 4: Run to verify they pass**

Run: `sbt 'testOnly *DiskTierSuite'`
Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add src/main/scala/io/github/aspen_ddp/lucene/impl/DiskTier.scala src/main/scala/io/github/aspen_ddp/lucene/DirectoryOptions.scala src/main/scala/io/github/aspen_ddp/lucene/Errors.scala src/test/scala/io/github/aspen_ddp/lucene/impl/DiskTierSuite.scala
git commit -m "feat: DiskTier stores blocks on local disk, bounded by size"
```

---

### Task 3: DiskTier: restart scan

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/impl/DiskTier.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/impl/DiskTierSuite.scala`

**Interfaces:**
- Consumes: Task 2's `DiskTier`.
- Produces: `private[lucene] def scanned: Future[Unit]` — completes when the open's scan has finished (successfully or
  not; a failed scan is logged at warn and leaves the index as far as it got).

**Behaviour:** `open` starts the scan on the io executor and returns without waiting. The scan lists
`blocks/*/` (os-lib); deletes `.tmp` files and files `DiskBlockFiles.parse` rejects; for every other file,
`index.put(key, size)` (a key already put by a lookup is simply replaced, so nothing is counted twice; a `REPLACED`
removal deletes nothing). While `scanned` is not complete, `read` of a key not in the index goes to the io executor,
checks the file exists, and if it does reads and decodes it; valid → `index.put(key, size)` and `Some`; else as an
invalid read. Once `scanned` completes, `read` of an unindexed key is `None` at once again.

- [ ] **Step 1: Write the failing tests**

```scala
test("a reopened tier serves the blocks written before"):
  val t1 = DiskTier.open(opts); (0 until 5).foreach(i => t1.offer(key(i), bytes(i)))
  eventually((0 until 5).forall(i => t1.contains(key(i))) shouldBe true); t1.close()
  val t2 = DiskTier.open(opts); Await.result(t2.scanned, 10.seconds)
  (0 until 5).foreach(i => read(t2, key(i)).map(_.toSeq) shouldBe Some(bytes(i).toSeq))
  t2.stats.bytes shouldBe 5L * w

test("the scan deletes temps and foreign names, keeps block files"):
  // before open: write root/"blocks"/"0a"/"junk", a "<blockname>.<uuid>.tmp", and one valid block file via encode
  // after scanned: junk and tmp gone, the valid block indexed

test("a reopen with a smaller maxBytes evicts down to it and deletes the evicted files"):
  // write 20 blocks with maxBytes = 20w, close; reopen with maxBytes = 5w; after scanned and cleanUp():
  t2.stats.bytes should be <= 5L * w
  os.walk(root / "blocks").count(os.isFile(_)) shouldBe (t2.stats.bytes / w).toInt

test("a lookup during the scan is served from disk"):
  // write 1 block, close; place 2000 block files directly (encode + os.write) so the scan takes a while;
  // reopen and read the first block immediately, before awaiting scanned:
  read(t2, key(0)).map(_.toSeq) shouldBe Some(bytes(0).toSeq)
  Await.result(t2.scanned, 30.seconds); t2.stats.bytes shouldBe 2001L * w   // not counted twice
```

- [ ] **Step 2: Run to verify they fail**

Run: `sbt 'testOnly *DiskTierSuite -- -z "scan"'` and `-z "reopen"`
Expected: FAIL (`scanned` not defined, then blocks not found after reopen).

- [ ] **Step 3: Implement the scan and the scan-time lookup**

- [ ] **Step 4: Run the whole suite**

Run: `sbt 'testOnly *DiskTierSuite'`
Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add src/main/scala/io/github/aspen_ddp/lucene/impl/DiskTier.scala src/test/scala/io/github/aspen_ddp/lucene/impl/DiskTierSuite.scala
git commit -m "feat: DiskTier reindexes its blocks after a restart, serving them during the scan"
```

---

### Task 4: BlockCache with a disk tier

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/BlockCache.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/BlockCacheDiskSuite.scala`

**Interfaces:**
- Consumes: `DiskTier`, `DiskCacheOptions` (Tasks 2–3).
- Produces:
  - `final class BlockCache(maxBytes: Long, disk: Option[DiskCacheOptions] = None)` — opens `DiskTier.open` in the
    constructor when `disk` is set (so construction can throw `DiskCacheInUse` / `IOException`).
  - `def contains(key: BlockKey): Boolean` — unchanged: the memory tier (cached or loading).
  - `def onDisk(key: BlockKey): Boolean` — `DiskTier.contains`; `false` without a tier.
  - `def stats: (hits: Long, misses: Long)` — unchanged (memory tier). *Deviation from the spec's "stats gains disk
    hits", to keep the existing named tuple, which tests compare whole:*
  - `def diskStats: (hits: Long, misses: Long, bytes: Long)` — the tier's, zeros without one.
  - `def close(): Unit` — closes the tier; the cache keeps working memory-only.
  - `private[lucene] def diskTier: Option[DiskTier]` — for tests.

**Behaviour:** in `get`, the Caffeine mapping function's load becomes: `tier.read(key)` then, on `Some(d)`, `d`; on
`None`, evaluate `load` (by-name, so only now) and, on its success, `tier.offer(key, bytes)`. On a hit (`loaded ==
false`) call `tier.touch(key)`. Everything else in `get` (failure removal, parasitic context, hit/miss counting) stays.
Without a tier the code path is today's.

- [ ] **Step 1: Write the failing tests** (`BlockCacheDiskSuite`; loads are fake, counted with an `AtomicInteger`)

```scala
private def get(c: BlockCache, k: BlockKey) = Await.result(c.get(k, { aspen.incrementAndGet(); Future.successful(bytes(k)) }), 10.seconds)

test("a block loaded once is served from disk after a restart, without the load"):
  val c1 = BlockCache(1L << 20, Some(DiskCacheOptions(root, 1L << 20)))
  get(c1, k1); eventually(c1.onDisk(k1) shouldBe true); c1.close()
  val c2 = BlockCache(1L << 20, Some(DiskCacheOptions(root, 1L << 20)))
  Await.result(c2.diskTier.get.scanned, 10.seconds)
  get(c2, k1).toSeq shouldBe bytes(k1).toSeq
  aspen.get shouldBe 1; c2.diskStats.hits shouldBe 1L; c2.stats.misses shouldBe 1L

test("a memory hit touches the disk index, so a hot block outlives cold ones on disk")
// disk maxBytes = 3 blocks, memory large; get k1; then get k2..k6, getting k1 (a memory hit) between each;
// after cleanUp: c.onDisk(k1) shouldBe true

test("a failed load is not written to disk and is retried")
// load fails once: Future.failed; onDisk false; next get loads again and succeeds

test("Review Focus 4: a block evicted from disk mid-read is reloaded, never failed")
// disk maxBytes = 1 block; memory tiny (1 block); loop 200 times over 3 keys in 4 threads; every get returns right bytes

test("Review Focus 5: after close the cache keeps serving, memory-only")
// c.close(); get(c, k9) returns the bytes; c.onDisk(k9) shouldBe false; no exception

test("without a disk tier: onDisk is false, diskStats zero, close is harmless")
```

- [ ] **Step 2: Run to verify they fail**

Run: `sbt 'testOnly *BlockCacheDiskSuite'`
Expected: compilation failure (`BlockCache` has no `disk` parameter).

- [ ] **Step 3: Implement as above; update the class's scaladoc to describe the tier**

- [ ] **Step 4: Run the new suite and the existing cache users**

Run: `sbt 'testOnly *BlockCacheDiskSuite *AspenIndexInputSuite *PrewarmSuite'`
Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add src/main/scala/io/github/aspen_ddp/lucene/BlockCache.scala src/test/scala/io/github/aspen_ddp/lucene/BlockCacheDiskSuite.scala
git commit -m "feat: BlockCache takes an optional on-disk tier below its memory tier"
```

---

### Task 5: ChunkReader fetches from Aspen only blocks in neither tier

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/impl/ChunkReader.scala:96-115` (`fetch`)
- Test: `src/test/scala/io/github/aspen_ddp/lucene/impl/AspenIndexInputSuite.scala`

**Interfaces:**
- Consumes: `BlockCache.contains`, `BlockCache.onDisk`, `BlockCache.diskStats`, `BlockCache.diskTier`, `DiskTier.scanned` (Tasks 3–4); `ChunkReader`'s existing constructor and `blocks`/`copy`/`prefetchLoaded`.

**Behaviour:** in `fetch`, per chunk: `notInMemory = blocks.filterNot(b => cache.contains(key(c, b)))`;
`fromAspen = notInMemory.filterNot(b => cache.onDisk(key(c, b)))`; the lazy `readRanges` batch covers `fromAspen`
only; `wanted = if onlyMissing then notInMemory else blocks`. A block in `fromAspen` gets the batch as its load; every
other block gets `loadOne` (used only if the disk read fails). Update the scaladoc of `fetch` and of the class.
(During a scan a block not yet indexed may still be in the batch; the cache serves it from disk regardless. Accepted.)

Why the test counts Aspen ranges, not cache statistics: after Task 4, a disk block wrongly included in the batch is
still *served* from disk (its cache load asks the disk tier first), so hit/miss counts look right; the defect is the
wasted Aspen transfer, visible only at the `ObjectReader`.

- [ ] **Step 1: Write the failing tests**

In `AspenIndexInputSuite`, a test-local `CountingReader(underlying: ObjectReader) extends ObjectReader` delegating
every abstract method, and adding to an `AtomicInteger rangesRead` the number of ranges of each `readRange` (1) and
`readRanges` (`ranges.size`). Build `ChunkReader(entry, pointers, CountingReader(client), cache, 512)` directly, with
`entry` from `t.lookup("f", client)` and `pointers` from `t.chunkPointers(entry, client)`; file of 10000 bytes, chunk
4096, as the suite's other tests. `cache1`/`cache2` are `BlockCache(1L << 20, Some(DiskCacheOptions(root, 1L << 20)))`
on one `os.temp.dir()`.

```scala
atest("a read fetches from Aspen only the blocks in neither tier"):
  // cache1: Await chunks1.blocks(0, 2048) (blocks 0-3 of chunk 0); eventually all four cache1.onDisk; cache1.close()
  // cache2 on the same path; Await cache2.diskTier.get.scanned; Await chunks2.blocks(2560, 512) (block 5)
  // rangesRead.set(0); val loaded = Await chunks2.blocks(0, 4096); copy into a 4096-byte buffer
  rangesRead.get shouldBe 3                     // blocks 4, 6, 7
  cache2.diskStats.hits shouldBe 4L
  buffer.toSeq shouldBe bytes.slice(0, 4096).toSeq

atest("prefetchLoaded promotes disk blocks into memory without reading Aspen"):
  // as above until blocks 0-3 are on disk only in cache2; rangesRead.set(0); Await chunks2.prefetchLoaded(0, 2048)
  (0 until 4).forall(b => cache2.contains(BlockKey(entry.fileId, 0, b * 512, 512))) shouldBe true
  cache2.diskStats.hits shouldBe 4L
  rangesRead.get shouldBe 0
```

- [ ] **Step 2: Run to verify they fail**

Run: `sbt 'testOnly *AspenIndexInputSuite -- -z "neither tier"'` and `-z "promotes"`
Expected: the first FAILs with `rangesRead` 7 (today's batch, forced by block 4's load, includes the four disk blocks).
The second already passes after Task 4 (the batch is lazy and no block forces it); it stays as a guard that the change
keeps disk blocks in `wanted` for a prefetch.

- [ ] **Step 3: Implement the change in `fetch`**

- [ ] **Step 4: Run the input and prewarm suites**

Run: `sbt 'testOnly *AspenIndexInputSuite *PrewarmSuite'`
Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add src/main/scala/io/github/aspen_ddp/lucene/impl/ChunkReader.scala src/test/scala/io/github/aspen_ddp/lucene/impl/AspenIndexInputSuite.scala
git commit -m "feat: reads batch from Aspen only blocks the disk tier does not hold"
```

---

### Task 6: Conformance, end-to-end, and documentation

**Files:**
- Create: `conformance/src/test/scala/io/github/aspen_ddp/lucene/conformance/TestAspenDiskCacheDirectory.scala`
- Modify: `conformance/src/test/scala/io/github/aspen_ddp/lucene/conformance/TestAspenDirectory.scala` (`AspenThreadsFilter`)
- Modify: `src/test/scala/io/github/aspen_ddp/lucene/EndToEndSuite.scala`
- Modify: `docs/Design.md`, `Todo.txt`, `README.md`, `docs/superpowers/specs/2026-12-13-disk-block-cache-design.md` (Status line)

**Interfaces:**
- Consumes: `BlockCache(maxBytes, Some(DiskCacheOptions(path, maxBytes)))`, `diskStats`, `close()`.

- [ ] **Step 1: Conformance subclass**

`TestAspenDiskCacheDirectory extends TestAspenDirectory`, same annotations as `TestAspenMirrorDirectory`. One
`BlockCache(16 * 1024, Some(DiskCacheOptions(<temp dir>, 64L << 20)))` for the whole suite (one per JVM, as in real
use), created in a `@BeforeClass` and closed in an `@AfterClass` of its companion object; `options(path)` returns
`TestAspenDirectory.Options.copy(blockCache = cache)`. The 16 KiB memory tier (32 blocks of 512 bytes) sends most reads
through the disk tier. `AspenThreadsFilter.reject` also returns true for names starting `lucene-aspen-disk-cache-`
(executors are shut down without waiting).

- [ ] **Step 2: Run conformance**

Run: `sbt conformance/test`
Expected: all three classes pass, each with only `testFsyncDoesntCreateNewFiles` and `testPendingDeletions` skipped.

- [ ] **Step 3: End-to-end scenario in `EndToEndSuite`**

"a remote reader restarted on its disk cache path reads its working set from disk": a writer indexes and commits
enough documents for an index several times a 64 KiB memory tier; a remote reader with
`BlockCache(64 * 1024, Some(DiskCacheOptions(path, 64L << 20)))` runs a fixed set of queries, its blocks reach disk
(`eventually` on `diskStats.bytes > 0`), then reader, directory and cache are closed; a new cache on the same path and
a new directory run the same queries with the same results. Assert: after the restart, `diskStats.hits > 0` and Aspen
loads (`stats.misses - diskStats.hits`) are fewer than before the restart.

- [ ] **Step 4: Run the full test suite**

Run: `sbt test`
Expected: all pass.

- [ ] **Step 5: Documentation**

- `docs/Design.md`: Status paragraph; in Reading (remote mode) a **Disk tier** bullet group covering configuration
  (on `BlockCache`, opt-in, `BlockCache.shared` memory-only), lookup and fill order, layout, block file format and
  verification, no fsync and why, eviction (weight = file size; filesystem allocation not counted), restart scan and
  scan-time lookups, threads, `close()` degrading to memory-only, `diskStats`, and the failure table's outcomes;
  Key trade-offs ("Remote reads or local copies": the tier as the middle option); Ideal use cases; "Where it is not
  appropriate" (drop "mirror mode has no size limit or partial cache" as a gap; point hosts without disk for the index
  to remote mode with a disk tier); Operational requirements (local disk for the tier, one tier per path at a time,
  Linux, the operator removes a tier directory no longer used, a mistyped path holding other files is refused); Open
  work (remove the item; keep "Off-heap block cache"; record the hybrid mirror mode as possible later, as `README.md`
  says).
- `Todo.txt`: remove item 1, renumber.
- `README.md`: the `blockCache` row mentions `BlockCache(maxBytes, Some(DiskCacheOptions(path, maxBytes)))`; the
  planned-tier paragraph becomes present tense.
- The spec's Status line: "implemented; docs/Design.md describes what was built."

- [ ] **Step 6: Commit**

```bash
git add conformance docs README.md Todo.txt src/test/scala/io/github/aspen_ddp/lucene/EndToEndSuite.scala
git commit -m "test, docs: disk tier conformance and end-to-end runs; Design.md describes the tier"
```

- [ ] **Step 7: Publish locally**

Run: `sbt publishLocal`
Expected: success (CLAUDE.md: the OpenSearch project consumes the library this way).
