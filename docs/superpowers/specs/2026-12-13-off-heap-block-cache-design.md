# Off-heap block cache: design

Item 1 of `Todo.txt`. Status: implemented.

## Intent

The block cache (`BlockCache`, 256 MiB per JVM by default, often configured larger) holds every cached block as an
on-heap `Array[Byte]`. A large cache is long-lived old-generation data that the GC must scan, copy and account for, and
it inflates the heap an application must configure. This change moves the cached bytes into off-heap memory
(`java.lang.foreign.MemorySegment`), with inputs reading from it directly, while Scaffeine stays the index and the
eviction policy.

The cache is sized against container memory limits, so **its off-heap use must be strictly bounded**: the bytes it
allocates never exceed its configured `maxBytes`, at any moment, regardless of GC timing.

## Goals

- Cached block bytes live off-heap; the heap holds only small per-block bookkeeping (Caffeine entries, handles).
- A strict bound: the off-heap memory a `BlockCache` allocates is at most `maxBytes`, always.
- Memory is allocated as it is needed, not all at construction, so a large configured cache that is barely used does
  not take its full size (and `BlockCache.shared`, built by any JVM that uses the library, costs nothing until used).
- Inputs read cached bytes in place, with no copy into a per-input heap buffer.
- Eviction makes a block's memory reusable immediately; nothing waits on readers.
- A read never returns wrong bytes, even when the memory it was reading was evicted and reused meanwhile.
- A full cache never fails a read.

## Non-goals

- An on-heap option. Off-heap becomes the only memory tier (one read path to build and test).
- Moving the disk tier's write queue off-heap: queued writes keep their heap array (Aspen's), as today, up to 1024
  blocks.
- Avoiding the transient heap array of each load: Aspen returns a heap array; it is copied into the cache once and
  becomes young-generation garbage.
- Releasing memory back to the OS while the cache lives: memory once allocated stays with the cache (still within the
  bound) until the cache itself is unreachable.
- Changing the disk tier's format or behaviour.

## Anti-goals

- A bound that holds only "eventually" or "after a GC".
- Wrong bytes from a reused slot, or a JVM crash from reading freed memory.
- A noticeably slower read path for cache hits.
- Reference counts or anything else an input must release: Lucene never closes clones and slices, and the library is
  crash-only.

## Constraints

- JDK 25 (FFM API final). Scaffeine/Caffeine (Aspen's version, Caffeine 3.1.x) for the index and eviction.
- Crash-only: nothing an input holds must be released for memory to be reused.
- `BaseDirectoryTestCase` must still pass in both modes and with the disk tier.

## Approaches considered

Freeing memory on eviction is unsafe while an input still reads the block, which inputs do today: each holds its current
block's array, and the GC keeps it alive after eviction.

1. **GC-freed segments** (`Arena.ofAuto` per block): eviction drops the reference and the GC frees the memory once no
   input holds it. Simple, but actual use exceeds `maxBytes` until a GC runs. Rejected: the bound must be strict.
2. **Reference counting per read** over reusable slots: each read pins, copies and unpins its slot; eviction frees a slot
   only at count zero. Inputs cannot keep a pin between calls (unclosed clones would leak slots), so every `readByte`
   pays two atomic operations, and eviction becomes deferred freeing. Rejected: costlier and more failure modes than 3
   for the same guarantee.
3. **Reusable slots with a generation check** (chosen): a fixed budget of slots; each slot has a generation, advanced
   when the slot is freed. An input holds (slot, generation), reads, then checks the generation is unchanged; if it
   changed, the bytes are discarded and the block fetched again. Eviction frees at once; nothing is ever released by
   readers. Cost: one generation load (after an acquire fence) per read.
4. A shared arena per block, closed on eviction: rejected, closing a shared arena is a JVM-wide handshake, far too costly
   at eviction rates.

## Design

### Memory: slabs and slots

- The cache's memory is **slots** of `slotSize` bytes (a new constructor parameter, a power of two, default 16 KiB).
  Its **capacity** is `maxBytes` rounded down to a whole number of slots. A capacity of zero is allowed: nothing is
  cached, every block is served uncached (below).
- Slots are carved from **slabs**, each `MemorySegment` allocated from an `Arena.ofAuto()` (so slabs are freed only when
  the cache and every handle into them are unreachable: no handle can ever touch freed memory). A slab is
  `slabSize = max(slotSize, min(4 MiB, capacity))` rounded to whole slots, the last slab smaller so the total never
  exceeds capacity. Slabs are allocated on demand, when no free slot is left and the capacity allows another slab, and
  are never freed while the cache lives. So allocated off-heap memory ≤ capacity ≤ `maxBytes`, always.
- A block of `n` bytes takes `ceil(n / slotSize)` slots, not necessarily contiguous; its weight in Caffeine is
  `slots × slotSize`, so the slot waste of short blocks (last block of a chunk, small files) counts against the bound.
  The 16 KiB default keeps that waste at most 16 KiB per block while a 64 KiB block takes 4 slots.
- Free slots are kept in a free list (a simple synchronized int stack is enough: allocation happens once per load).
- Each slot has a **generation** (a `long` in an array accessed through a `VarHandle`, or `AtomicLongArray`).

### Freeing and the generation check

- **Freeing** a slot (on eviction): increment its generation (release), then push it on the free list. Its memory is
  reused by the next allocation.
- **Filling** a block: allocate its slots, copy the loaded bytes into them, and build a handle `OffHeapBlock(slots,
  generations as read at allocation, length)`. The handle reaches readers through the load's future, so they see the
  bytes written before it.
- **Reading** from a slot: copy the bytes (or read the value), then `VarHandle.acquireFence()`, then load the slot's
  generation; if it differs from the handle's, the read is **stale**: the bytes are discarded and the block is fetched
  again through the cache (normally a new load, as the block was evicted). The memory read meanwhile may have been
  rewritten, but it is always live memory of a slab, so it is never a crash, and the check guarantees its bytes are
  never used.
- A reader can be stale repeatedly only if its block is evicted again between fetch and read each time. After 3 stale
  attempts in one read, the read falls back to an **uncached load** for the blocks it still needs, so it always
  completes. This covers the multi-block path too: a read of more blocks than the cache can hold (whose early blocks
  may be evicted before `copy` reaches them) completes correctly, if slowly. *(Builder's call.)*
- How often stale happens: Caffeine admits a new entry into its window (about 1% of capacity) and only later decides
  whether to keep it, so a fresh block survives at least a window's worth of later inserts; the callers that loaded it
  read it long before that. In a large cache stale reads are rare; in a cache of a few slots (tests) they are common,
  and the fallback keeps those correct.
- An **uncached load** (`BlockCache` internal, used by the fallback and for `HeapBlock`s) is the cache's `fetch`
  without the memory tier: the disk tier first, then the given load, a block loaded from Aspen offered to disk as
  usual. It counts as a miss in `stats`. *(Builder's call.)*

### The cache

- Values are a `CachedBlock`: `OffHeapBlock` (slots and generations) or, for blocks not cached, `HeapBlock(array)`. A
  `HeapBlock` is always valid.
- Caffeine `maximumWeight(capacity)`, weigher `slots × slotSize` (0 for failures and `HeapBlock`s), built with
  Caffeine's own builder where Scaffeine does not expose what is needed (the code already uses `.underlying`).
  Maintenance runs on the calling thread (`executor(Runnable::run)`), not the common pool, so evictions, and so freed
  slots, follow the writes that cause them without lag. An `evictionListener` (Caffeine's synchronous one, run during
  eviction) frees the slots of an evicted value only if it is a completed `Success(OffHeapBlock)`; each
  `OffHeapBlock` frees its slots at most once (an atomic flag on the handle). Only evictions free slots: explicit
  removals are of failures and `HeapBlock`s, which hold none.
- **Where the fill runs.** `BlockCache.get` calls the mapping function inside Caffeine's `compute`, and with the
  parasitic context an already-complete load (a disk hit, a test fixture) would run the fill there too. The fill must
  never trigger eviction inside a `compute` (re-entrant map updates are an `IllegalStateException` or a deadlock in
  Caffeine). So: the fill only takes slots from the free list and allocates slabs; it calls `cache.cleanUp()` only
  when it is not running inside `get`'s mapping function (a thread-local flag set around the `cache.get` call), and
  otherwise goes straight to the `HeapBlock` fallback below. *(Builder's call; an equivalent structure, such as filling
  after `cache.get` returns, is fine if it keeps eviction out of `compute`.)*
- **When no slot is free** at fill time (Caffeine weighs an entry only after its future completes, so a fill can find
  the slots taken by entries Caffeine has not yet evicted, or by concurrent fills): run `cache.cleanUp()` (if allowed,
  above) and retry once; if still short, the block is a `HeapBlock`: returned to the callers waiting on it, then
  removed from the cache (as failures are), so it is never kept and never counted. A full cache serves reads; it never
  fails them. Under heavy concurrent churn in a small cache some blocks are served this way; that is accepted, not
  prevented by reserving slots before loads. A block needing more slots than the capacity is always a `HeapBlock`.
- **Slab allocation failing** (`OutOfMemoryError` from the direct-memory limit, below, or from the OS) is treated as no
  slot free: the block is a `HeapBlock`, the cache stops trying to grow for 60 s, and a warning is logged at most once
  per 60 s with the bytes allocated and the limit hit. A misconfigured limit degrades caching; it never fails reads.
- Everything else is unchanged: one load per concurrent miss, failures removed before callers see them, stats,
  `contains`, the disk tier below (blocks read from disk are heap arrays, copied into slots like Aspen's; blocks
  offered to disk are Aspen's arrays, before the copy).
- `get` returns `Future[CachedBlock]` (internal API: `private[lucene]`). Statistics gain `memoryStats: (capacity,
  allocated, used)`: the capacity, the bytes of slabs allocated, and the bytes of slots holding blocks.

### Inputs and the chunk reader

- `AspenIndexInput` holds its current block as a handle plus, for an `OffHeapBlock`, its current slot's segment slice,
  generation and file range, instead of an array. Every read from it ends with the generation check; on stale it drops
  the held block and refetches. `readByte` reads one byte then checks; `readShort/Int/Long(p)` within one slot read
  the value with a little-endian unaligned layout then check, falling back to the byte-wise path across slot
  boundaries; `readBytes` copies with `MemorySegment.copy` slot by slot, checking after each slot. A stale read may
  have written bytes into `dst` before it is redone with the right bytes; a read that *fails* (I/O error, timeout)
  still leaves `dst` untouched, as now.
- `ChunkReader.blocks` returns handles; `copy` copies from them and reports a stale block, which the input refetches
  (by itself, through `block`) and copies again.
- A `HeapBlock` is read as today's arrays are.

### Operational

- FFM native allocation counts against `-XX:MaxDirectMemorySize` (verified on JDK 25: `Arena.ofAuto().allocate`
  beyond it throws `OutOfMemoryError: Cannot reserve ... bytes of direct buffer memory`). Its default is the max heap
  size. `Design.md` states that it must be at least the sum of every `BlockCache`'s `maxBytes` plus what else the
  application allocates directly (Lucene's own direct buffers, Netty, Aspen); below that, caching degrades as above. Container sizing: heap + cache `maxBytes` + the disk tier's write queue (on heap) + the usual JVM
  overheads.
- `Design.md`'s Reading section is updated (block cache bullet, an off-heap subsection, Statistics), as is its list of
  defaults.

### Tests

- Slot allocator: capacity rounding, slabs on demand, never more than capacity allocated, generations advance on free.
- Stale detection: an input holding a block whose slots are evicted and refilled with other bytes reads the right
  bytes (refetched), for `readByte`, `readBytes`, random-access reads, across slot boundaries, and through `copy` of a
  multi-block read.
- Full cache: fills with no free slot after `cleanUp` serve a `HeapBlock` and do not stay cached; capacity zero works.
- Concurrency stress: many threads reading random ranges of several files through a cache far smaller than the data,
  checking every byte against the expected content and `memoryStats.allocated ≤ maxBytes` throughout.
- Slab allocation failure: a cache whose slab allocation throws `OutOfMemoryError` serves every read correctly.
- Existing suites and `conformance/test` pass. Tests that build tiny caches, such as `BlockCache(2048)` (capacity 0 at
  16 KiB slots: nothing cached), keep their intent; their sizes may be changed freely. No user project calls
  `BlockCache.get` directly (checked), so it becomes `private[lucene]`.

## Left to the builder

- Exact data structures (free list, generation array), slab size tuning, names.
- How stale retries are threaded through `AspenIndexInput` and `ChunkReader.copy`.
- Whether `slotSize` is also exposed through `DirectoryOptions` (it is a property of the cache, so likely not).

## Changes during implementation

- **Full cache: reserve and coldest removal, not `cleanUp()` and retry.** Caffeine evicts only when its weight is
  strictly above its maximum, so a cache at its maximum would never free a slot however often `cleanUp()` ran. Caffeine's
  maximum is instead `(totalSlots - totalSlots / 32) * slotSize`, a reserve of 1/32 of the slots (none under 32 slots),
  so its own eviction normally leaves free slots. A fill outside `get`'s mapping function that still finds none removes
  the coldest entries (`policy().eviction().coldest`) one at a time and frees their slots itself; if that fails too, the
  block is served as a `HeapBlock`. Inside the mapping function nothing is removed (Caffeine's `compute` is running).
- **Stale handling is per block within a read:** after 3 stale cached attempts a block is loaded uncached, and
  read-ahead starts only on a read's first attempt.
