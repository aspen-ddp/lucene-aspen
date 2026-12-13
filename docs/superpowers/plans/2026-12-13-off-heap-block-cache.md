# Off-heap Block Cache Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Move `BlockCache`'s cached bytes off-heap into a strictly bounded pool of reusable slots, with inputs reading
them in place and a per-slot generation check making reuse safe.

**Architecture:** A new `SlotMemory` owns slabs (`Arena.ofAuto` segments, allocated on demand up to the capacity),
slots, a free list and per-slot generations. `BlockCache` stores `CachedBlock` handles (`OffHeapBlock` in slots, or a
transient `HeapBlock`), frees slots from Caffeine's synchronous eviction listener, and falls back to uncached heap
blocks when no slot is free. `ChunkReader` and `AspenIndexInput` read handles and refetch on a failed generation check.

**Tech Stack:** Scala 3.7, JDK 25 FFM (`java.lang.foreign`), Caffeine 3.1.1 (via Scaffeine 5.2.1), Lucene 10, ScalaTest.

**Spec:** `docs/superpowers/specs/2026-12-13-off-heap-block-cache-design.md`

## Global Constraints

- Allocated off-heap bytes of a `BlockCache` ≤ capacity ≤ `maxBytes`, always (not "after a GC").
- `slotSize` is a positive power of two, default 16 KiB (`BlockCache.DefaultSlotSize = 16 * 1024`); capacity is
  `maxBytes` rounded down to whole slots; capacity 0 is allowed (nothing cached).
- Slab size `max(slotSize, min(4 MiB, capacity))` rounded down to whole slots; the last slab smaller so the total never
  exceeds capacity. Slabs come from `Arena.ofAuto()` and are never freed while the cache lives.
- A block of `n` bytes takes `ceil(n / slotSize)` slots; its Caffeine weight is `slots × slotSize`; failures and
  `HeapBlock`s weigh 0.
- Never trigger Caffeine eviction (`cleanUp`) inside `get`'s mapping function. Caffeine maintenance runs on the calling
  thread (`executor(Runnable::run)`).
- After 3 stale attempts in one read, the read uses uncached loads for what it still needs.
- Slab allocation `OutOfMemoryError`: treat as no slot free, no growth attempts for 60 s, warn at most once per 60 s.
- A read never fails because of the cache being full, a stale slot or a slab allocation failure.
- CLAUDE.md: quiet syntax, crash-only, Scaffeine for caching, `docs/Design.md` updated in the same change, no code in
  `io.github.aspen_ddp.aspen`.

## Review Focus

1. A clone or slice holding a block across an eviction and refill of its slots: its next `readByte`/`readInt(p)`/
   `readBytes` must return the file's bytes, not the new occupant's (Task 3 tests).
2. A single read larger than the whole cache (`readBytes` of many blocks, cache of 2 slots): must complete with the right
   bytes, not loop forever (Task 3 test).
3. A disk-tier hit completing synchronously inside `get` with the cache full: must not throw `IllegalStateException`
   (recursive update) or deadlock; it serves a `HeapBlock` (Task 2 test).
4. Many threads missing and evicting at once in a small cache: no wrong byte, allocated never above capacity (Task 4).
5. Blocks shorter than a slot and blocks spanning several slots, `readShort/Int/Long(p)` straddling a slot boundary
   (Task 1 and Task 3 tests).

---

### Task 1: `SlotMemory` and `CachedBlock`

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/CachedBlock.scala`
- Create: `src/main/scala/io/github/aspen_ddp/lucene/impl/SlotMemory.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/impl/SlotMemorySuite.scala`

**Interfaces:**
- Produces (package `io.github.aspen_ddp.lucene`, all `private[lucene]`):
  ```scala
  sealed trait CachedBlock:
    def length: Int
    def byteAt(i: Int): Byte                                       // unchecked: follow with valid
    def copyTo(i: Int, dst: Array[Byte], off: Int, n: Int): Unit   // unchecked: follow with valid
    def valid(i: Int, n: Int): Boolean  // acquire fence, then the generations of the slots covering [i, i + n) unchanged
  final class HeapBlock(val data: Array[Byte]) extends CachedBlock   // valid is always true
  final class OffHeapBlock private[lucene] (...) extends CachedBlock  // built only by SlotMemory
  ```
- Produces (package `impl`):
  ```scala
  final class SlotMemory(maxBytes: Long, val slotSize: Int,
                         allocateSlab: Long => MemorySegment = n => Arena.ofAuto().allocate(n, 8),
                         now: () => Long = () => System.nanoTime()):
    val capacity: Long
    def slotsFor(n: Int): Int
    def fill(data: Array[Byte]): Option[OffHeapBlock]  // None: not enough free slots and no room (or growth paused)
    def free(b: OffHeapBlock): Unit                     // at most once per block (atomic flag on the block)
    def stats: (capacity: Long, allocated: Long, used: Long)
  ```

- [ ] **Step 1: Write the failing tests** in `SlotMemorySuite` (plain `AnyFunSuite with Matchers`, `TestLoggingConfig`
  as other suites):
  - `"capacity is maxBytes rounded down to whole slots; nothing allocated until used"`:
    `SlotMemory(1000, 64)` → `capacity == 960`, `stats == (960, 0, 0)`; `SlotMemory(10, 64).capacity == 0` and
    `fill(Array[Byte](1)) == None`.
  - `"slabs are allocated on demand and never exceed capacity"`: count calls to an injected `allocateSlab` summing
    sizes; `SlotMemory(10L << 20, 16384)` filling 64 KiB blocks until `None` → total allocated `== 10L << 20`,
    slab sizes `Seq(4 MiB, 4 MiB, 2 MiB)`, `stats.used == stats.allocated`.
  - `"a block round-trips through slots, including short and multi-slot blocks"`: for lengths `1, 63, 64, 65, 200`
    with slot 64, `fill(data)` then `copyTo(0, buf, 0, n)` equals `data`, every `byteAt(i) == data(i)`, `valid(0, n)`.
  - `"free advances the generation: a held block becomes invalid once its slots are reused"`: fill `a`, `free(a)`, fill
    `b` with different bytes taking the same slots → `a.valid(0, a.length) == false`, `b.valid(...) == true`;
    `stats.used` back to one block's slots.
  - `"free is idempotent"`: `free(a); free(a)` → `stats.used == 0`, a second fill and a third fill take distinct slots.
  - `"a slab allocation failure is no room, and growth pauses for 60 s"`: `allocateSlab` throws `OutOfMemoryError`
    on first call; `fill` → `None`, no throw; with `now` advanced 59 s still `None` without calling `allocateSlab`
    again; at 61 s it is called again.

- [ ] **Step 2: Run them to see them fail**
  Run: `sbt 'testOnly *SlotMemorySuite'`  Expected: compilation failure (`SlotMemory` not found).

- [ ] **Step 3: Implement `CachedBlock`, `HeapBlock`, `OffHeapBlock` and `SlotMemory`**
  - Generations: one `AtomicIntegerArray(capacity / slotSize)`; `free` does `incrementAndGet` per slot *before*
    pushing the slots on the free list (the free list is a `synchronized` int stack); `fill` pops slots, then writes
    data (`MemorySegment.copy(data, ..., ValueLayout.JAVA_BYTE ...)`). This orders "generation advanced" before "new
    bytes written" for a seqlock-style reader.
  - `OffHeapBlock` keeps per slot its slab segment, base offset and generation at fill, plus `slotShift` (log2 of
    `slotSize`) for `i >>> slotShift`; `valid` calls `VarHandle.acquireFence()` then compares.
  - Growth: when the free list is short, allocate whole slabs while `allocated + nextSlab ≤ capacity`; on
    `OutOfMemoryError` set `growthPausedUntil = now + 60 s` and log at warn at most once per 60 s (allocated bytes and
    the error message), with `scribe` as elsewhere.
  - `fill` of more slots than `capacity / slotSize` returns `None` immediately.

- [ ] **Step 4: Run the tests to see them pass**
  Run: `sbt 'testOnly *SlotMemorySuite'`  Expected: all pass.

- [ ] **Step 5: Commit**
  ```bash
  git add src/main/scala/io/github/aspen_ddp/lucene/CachedBlock.scala src/main/scala/io/github/aspen_ddp/lucene/impl/SlotMemory.scala src/test/scala/io/github/aspen_ddp/lucene/impl/SlotMemorySuite.scala
  git commit -m "feat: off-heap slot memory with per-slot generations"
  ```

---

### Task 2: `BlockCache` stores blocks in slots

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/BlockCache.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/impl/ChunkReader.scala` (types only; stale handling is Task 3)
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/impl/AspenIndexInput.scala` (types only, see Step 3)
- Modify: `src/test/scala/io/github/aspen_ddp/lucene/BlockCacheDiskSuite.scala` (its `get` helper)
- Test: `src/test/scala/io/github/aspen_ddp/lucene/BlockCacheSuite.scala`

**Interfaces:**
- Consumes: Task 1's `SlotMemory`, `CachedBlock`, `HeapBlock`, `OffHeapBlock`.
- Produces:
  ```scala
  final class BlockCache(maxBytes: Long, disk: Option[DiskCacheOptions] = None,
                         slotSize: Int = BlockCache.DefaultSlotSize):
    private[lucene] def get(key: BlockKey, load: => Future[Array[Byte]]): Future[CachedBlock]
    private[lucene] def getUncached(key: BlockKey, load: => Future[Array[Byte]]): Future[CachedBlock] // HeapBlock;
                                       // disk tier then load, offered to disk, counted as a miss, never cached
    def memoryStats: (capacity: Long, allocated: Long, used: Long)
    private[lucene] def evictAll(): Unit  // tests: setMaximum(0), cleanUp(), setMaximum(capacity) — real evictions
    // contains, stats, onDisk, diskStats, close unchanged
  object BlockCache: val DefaultSlotSize: Int = 16 * 1024
  ```
  `ChunkReader.block`/`blocks` now carry `CachedBlock` instead of `Array[Byte]`.

- [ ] **Step 1: Write the failing tests** in `BlockCacheSuite` (style of `BlockCacheDiskSuite`; a helper
  `bytesOf(b: CachedBlock): Array[Byte]` that copies with `copyTo` and asserts `valid`):
  - `"a loaded block is served from off-heap slots on later gets"`: `BlockCache(1L << 20, slotSize = 64)`; `get` twice
    → second returns an `OffHeapBlock` with the loaded bytes, one load, `stats == (1, 1)`,
    `memoryStats.used == slotsFor(len) * 64`.
  - `"allocated memory never exceeds maxBytes"`: `BlockCache(10 * 64 + 30, slotSize = 64)`, get 100 distinct 100-byte
    keys → every returned block has the right bytes; after each, `memoryStats.allocated <= 640` and
    `memoryStats.capacity == 640`.
  - `"eviction frees slots and invalidates handles to them"`: get `k1`, keep its handle, `evictAll()`, get `k2` with
    other bytes → `h1.valid(0, h1.length) == false`; `get(k1)` loads again (2 loads) with `k1`'s bytes.
  - `"with no free slot a block is served on the heap and not kept"`: `BlockCache(0, slotSize = 64)` → `get` returns
    a `HeapBlock` with the bytes, `contains(k) == false` afterwards, a second get loads again; `memoryStats.used == 0`.
  - `"a block completing inside the mapping function with the cache full is served, without eviction there"`: a cache
    of 2 slots (`BlockCache(128, slotSize = 64)`), fill it with two blocks, then `get(k3, Future.successful(bytes))`
    (completes synchronously inside `compute`) → returns `k3`'s bytes, no exception; then a later get of a new key
    through an async load (`Future { bytes }`) gets an `OffHeapBlock` (eviction ran outside the mapping function).
  - `"getUncached reads disk then load, offers to disk, counts a miss, caches nothing"`: with a disk tier
    (`DiskCacheOptions(os.temp.dir(), 1L << 20)`): `getUncached` → `HeapBlock`, one load, `stats.misses == 1`,
    `contains == false`, eventually `onDisk == true`; a second `getUncached` is a disk hit with no load.
  - `"a failed load is not kept"` (moved semantics): failing load → failed future, next get loads again.

- [ ] **Step 2: Run them to see them fail**
  Run: `sbt 'testOnly *BlockCacheSuite'`  Expected: compilation failure (no `slotSize` parameter / `memoryStats`).

- [ ] **Step 3: Implement**
  - Caffeine value `Try[CachedBlock]`; weigher `Success(o: OffHeapBlock) => memory.slotsFor(o.length) * slotSize`, else
    0; `maximumWeight(memory.capacity)`; `executor(Runnable::run)`; synchronous `evictionListener` that calls
    `memory.free` for `Success(o: OffHeapBlock)` (use `.underlying`/Caffeine's builder if Scaffeine lacks either).
    With capacity 0, `get` delegates to `getUncached` (nothing could be kept; avoids a zero-weight Caffeine).
  - `get`: a `ThreadLocal[Boolean]` "in mapping" set around `cache.get`. The mapping function returns
    `fetch(key, load).map(fill)`; `fill(data)` = `memory.fill(data)`, else (only if not "in mapping")
    `cache.synchronous().cleanUp()` and `memory.fill(data)` again, else `HeapBlock(data)`. After completion, a failure
    *or* a `HeapBlock` is removed with `cache.asMap().remove(key, cf)` (as failures are today).
  - `fetch` unchanged in behaviour (disk then load, offer to disk); `getUncached` is `fetch(...).map(HeapBlock(_))`
    plus `misses.incrementAndGet()`.
  - `ChunkReader`: change types (`block: Future[CachedBlock]`, `blocks: Future[Vector[(Long, CachedBlock)]]`, `copy`
    takes `CachedBlock` and uses `copyTo`). `AspenIndexInput`: hold `block: CachedBlock` and read through
    `byteAt`/`copyTo` — no stale handling yet (Task 3), so the existing suites still pass with large caches.
  - `BlockCacheDiskSuite.get` helper: return `bytesOf(Await.result(c.get(...)))`, so its `.toSeq` assertions stand.
    Tests that construct tiny caches (e.g. `BlockCacheDiskSuite`'s `BlockCache(100, ...)`) pass `slotSize = 64` if
    their intent needs blocks kept in memory.

- [ ] **Step 4: Run the tests**
  Run: `sbt 'testOnly *BlockCacheSuite *BlockCacheDiskSuite *AspenIndexInputSuite'`  Expected: all pass.

- [ ] **Step 5: Commit**
  ```bash
  git add -A src
  git commit -m "feat: BlockCache keeps blocks in off-heap slots, strictly bounded"
  ```

---

### Task 3: Inputs detect stale slots and refetch

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/impl/AspenIndexInput.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/impl/ChunkReader.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/impl/AspenIndexInputSuite.scala`

**Interfaces:**
- Consumes: `CachedBlock.valid`, `BlockCache.get`/`getUncached`/`evictAll` (Task 2).
- Produces:
  ```scala
  // ChunkReader
  def blockUncached(chunk: Int, block: Int): Future[CachedBlock]   // via cache.getUncached, same length check
  def copy(loaded: Vector[(Long, CachedBlock)], pos: Long, dst: Array[Byte], off: Int, len: Int): Vector[Long]
    // copies every block, returns the start positions of blocks that failed `valid` (their bytes in dst are wrong)
  ```

- [ ] **Step 1: Write the failing tests** in `AspenIndexInputSuite` (file of 20000 random bytes, `opts.blockSize`
  512; cache `BlockCache(1L << 20, slotSize = 128)` so a block spans 4 slots; a second file `g` of other bytes used to
  refill the slots):
  - `"an input holding a block whose slots were evicted and reused reads the file's bytes"`: read byte 0 (block held),
    `cache.evictAll()`, read all of `g` through another input (refills the slots), then `readByte()` at 1,
    `readInt(130)` (straddles slots 1–2 of the block), `readLong(508)` (straddles the next block),
    `readBytes(buf, 0, 400)` from 600 → all equal the file's bytes.
  - `"a clone holding a block across eviction reads the right bytes"`: as above with `in.clone()` taken before the
    eviction.
  - `"a multi-block read whose blocks were evicted before the copy is redone"`: a `ChunkReader`-level test, or via an
    input with a cache of 4 slots (`BlockCache(512, slotSize = 128)`, one block): `readBytes` of 5000 bytes at 0 →
    equals the file's bytes (blocks evicted by the read's own later blocks are refetched).
  - `"a read larger than the whole cache completes"`: cache `BlockCache(256, slotSize = 128)` (smaller than a block,
    so every block is a `HeapBlock`) and `BlockCache(512, slotSize = 128)`: `readBytes` of all 20000 bytes → equal.
  - `"after 3 stale attempts a read uses an uncached load"`: a cache whose test hook evicts on every fill (e.g. call
    `evictAll()` from the `load` of the next block via a wrapping `ObjectReader` as other tests in this suite do, or
    a `private[lucene] var afterFill: () => Unit` hook on `BlockCache` run after each fill) → `readByte()` returns the
    right byte, and `cache.stats.misses` shows the uncached load.

- [ ] **Step 2: Run them to see them fail**
  Run: `sbt 'testOnly *AspenIndexInputSuite -- -z "stale" -z "evicted" -z "whole cache" -z "uncached"'`
  Expected: wrong bytes (no stale handling yet).

- [ ] **Step 3: Implement stale handling**
  - Every read from the held block ends with `block.valid(at, n)`; on false, drop the held block and `load` again.
    `load` counts attempts per read: attempts 1–3 use `chunks.block`, after that `chunks.blockUncached`.
  - `littleEndian` within one block reads bytes with `byteAt` (or `copyTo` into `scratch`) then checks `valid`.
  - `copyAt`'s bulk path: `chunks.copy` returns stale starts; for each, redo the overlap of that block through the
    per-block path (which retries as above). The "a failed read writes nothing into dst" guarantee is unchanged: only
    stale redo writes `dst` twice.
  - `clone()` copies the held handle (handles are immutable; validity is checked per read).

- [ ] **Step 4: Run the input and cache suites**
  Run: `sbt 'testOnly *AspenIndexInputSuite *BlockCacheSuite *PrewarmSuite *EndToEndSuite'`  Expected: all pass.

- [ ] **Step 5: Commit**
  ```bash
  git add -A src
  git commit -m "feat: inputs detect reused slots and refetch their block"
  ```

---

### Task 4: Concurrency stress and full verification

**Files:**
- Create: `src/test/scala/io/github/aspen_ddp/lucene/OffHeapStressSuite.scala`

**Interfaces:**
- Consumes: everything above; `LuceneAspenSuite` fixtures (`newIndex`, `blockingly`) as `AspenIndexInputSuite` uses.

- [ ] **Step 1: Write the stress test** `"16 threads reading random ranges through a cache far smaller than the data
  read only the written bytes, within the bound"`: 4 files of 64 KiB random bytes (block 512), cache
  `BlockCache(8 * 1024, slotSize = 256)`; 16 threads, each with a clone of one master per file, 2000 iterations of
  random `readByte`/`readInt(p)`/`readBytes` (up to 3000 bytes) compared with the expected bytes; a monitor thread
  samples `memoryStats.allocated <= 8192` throughout. Assert zero mismatches, zero exceptions, max sampled allocated
  ≤ 8192.
- [ ] **Step 2: Run it**  Run: `sbt 'testOnly *OffHeapStressSuite'`  Expected: pass. A failure here is a real race:
  debug it (superpowers:systematic-debugging), do not loosen the test.
- [ ] **Step 3: Full run**  Run: `sbt test` then `sbt conformance/test`  Expected: both pass.
- [ ] **Step 4: Commit**
  ```bash
  git add src/test/scala/io/github/aspen_ddp/lucene/OffHeapStressSuite.scala
  git commit -m "test: off-heap block cache under concurrent eviction"
  ```

---

### Task 5: Documentation and publish

**Files:**
- Modify: `docs/Design.md` (Status line; Reading → "Block cache" bullet, input bullet, Disk tier's *Statistics* and
  *Threads* where they mention arrays; a new "Off-heap memory" sub-bullet list; operational requirements)
- Modify: `docs/superpowers/specs/2026-12-13-off-heap-block-cache-design.md` (Status: implemented)
- Modify: `Todo.txt` (remove item 1, leaving the header)

- [ ] **Step 1: Update `docs/Design.md`** to describe what was built: slots and slabs (sizes, on-demand growth,
  capacity), generation check and stale refetch (3 attempts, then uncached), eviction listener and caller-thread
  maintenance, full-cache `HeapBlock` fallback, slab `OutOfMemoryError` handling, `memoryStats`, `slotSize`
  parameter and default, what stays on heap (Caffeine entries and handles, the disk tier's write queue, transient
  Aspen arrays), and the requirement `-XX:MaxDirectMemorySize ≥ sum of every BlockCache's maxBytes + other direct
  allocations` with container sizing (heap + caches' `maxBytes` + JVM overheads).
- [ ] **Step 2: Mark the spec implemented and update `Todo.txt`.**
- [ ] **Step 3: Publish**  Run: `sbt publishLocal`  Expected: success.
- [ ] **Step 4: Commit**
  ```bash
  git add docs Todo.txt
  git commit -m "docs: Design.md describes the off-heap block cache"
  ```
