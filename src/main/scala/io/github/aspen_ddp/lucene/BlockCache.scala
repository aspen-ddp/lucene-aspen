package io.github.aspen_ddp.lucene

import com.github.benmanes.caffeine.cache as caffeine
import com.github.blemale.scaffeine.Scaffeine
import io.github.aspen_ddp.lucene.impl.{DiskTier, SlotMemory}

import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.FutureConverters.*
import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal

/** The bytes `[offset, offset + length)` of chunk `chunk` of file `fileId`. A key names exact bytes, so inputs with
  * different block sizes, or of a `Writing` file opened before and after it grew (a shorter last block), never get
  * each other's blocks. Blocks never span chunks.
  */
final case class BlockKey(fileId: UUID, chunk: Int, offset: Int, length: Int)

/** Blocks of file content, shared by every input given it. Files never change once written, so blocks are never
  * invalidated, only evicted. Concurrent misses of one block share one load, and a failed load is not kept. See
  * "Reading" in docs/Design.md
  *
  * Blocks are kept off-heap, in slots of `slotSize` bytes (a power of two) of a `SlotMemory`: the off-heap bytes
  * allocated never exceed `maxBytes` rounded down to whole slots (the capacity). A block of `n` bytes takes
  * `ceil(n / slotSize)` slots, weighed as their bytes; a reserve of 1/32 of the slots is kept free. A block is
  * returned as a `CachedBlock`: an `OffHeapBlock` whose slots are freed, and reused, once it is evicted (readers check
  * `valid` after reading), or, when no slots could be had, a `HeapBlock` served to the callers waiting on it and not
  * kept. A capacity of zero caches nothing.
  *
  * With `disk` set, blocks are also kept on local disk below the memory tier, bounded by `disk.maxBytes`: a block
  * missing from memory is read from disk, and only on a disk miss loaded by `load`; a block loaded is offered to disk in
  * the background (best effort, never awaited), and a memory hit marks the block used on disk too, so blocks hot in
  * memory are not evicted from disk. A disk failure only falls back to `load`. Construction opens the disk tier, so it
  * fails with `DiskCacheInUse` when another cache holds the directory, or with an `IOException`. After `close` the cache
  * keeps working, memory-only.
  */
final class BlockCache(maxBytes: Long, disk: Option[DiskCacheOptions] = None,
                       slotSize: Int = BlockCache.DefaultSlotSize):
  private val memory = SlotMemory(maxBytes, slotSize)

  /** Caffeine's maximum: the capacity less a reserve of 1/32 of the slots (none in a cache under 32 slots). Caffeine
    * weighs a block only once filled, and evicts only above its maximum, so the reserve is what leaves free slots for
    * the next fills
    */
  private val maxWeight: Long =
    val totalSlots = memory.capacity / slotSize
    (totalSlots - totalSlots / 32) * slotSize

  /** Loads complete with their outcome rather than failing, so Caffeine does not log failures the caller handles.
    * Caffeine weighs a value, and passes it to the eviction listener, only once its future has completed. Maintenance,
    * so eviction, runs on the calling thread, so freed slots follow the writes that cause them. Evictions free slots
    * through the listener; `takeRoom`'s explicit removals free their own; the other entries removed explicitly
    * (failures and `HeapBlock`s) hold none
    */
  private val cache: caffeine.AsyncCache[BlockKey, Try[CachedBlock]] =
    Scaffeine()
      .maximumWeight(maxWeight)
      .weigher[BlockKey, Try[CachedBlock]]((_, v) => v match
        case Success(o: OffHeapBlock) => memory.slotsFor(o.length) * slotSize
        case _ => 0)
      .executor(_.run())
      .evictionListener[BlockKey, Try[CachedBlock]]((_, v, _) => v match
        case Success(o: OffHeapBlock) => memory.free(o)
        case _ => ())
      .buildAsync[BlockKey, Try[CachedBlock]]().underlying

  private lazy val eviction = cache.synchronous().policy().eviction().get()

  private val hits = new AtomicLong
  private val misses = new AtomicLong

  private[lucene] val diskTier: Option[DiskTier] = disk.map(DiskTier.open)

  /** From disk if the tier has the block, else from `load`, evaluated only then; a successful load is offered to disk */
  private def fetch(key: BlockKey, load: => Future[Array[Byte]])(using ExecutionContext): Future[Array[Byte]] =
    def loadNow = try load catch case NonFatal(e) => Future.failed(e)
    diskTier match
      case None => loadNow
      case Some(tier) =>
        // The tier never fails a read; should it, the block is loaded
        tier.read(key).recover { case NonFatal(_) => None }.flatMap:
          case Some(data) => Future.successful(data)
          case None =>
            val f = loadNow
            f.foreach(tier.offer(key, _))
            f

  /** The block, from the cache or else from `load`, which is evaluated only on a miss */
  private[lucene] def get(key: BlockKey, load: => Future[Array[Byte]]): Future[CachedBlock] =
    if memory.capacity == 0 then
      getUncached(key, load)
    else
      given ExecutionContext = ExecutionContext.parasitic
      var loaded = false
      // Caffeine runs the mapping function on this thread, inside the call (and inside its `compute`), and only when
      // the key is absent. A load already complete is filled there too, where nothing may evict: the flag says so
      val wasInMapping = BlockCache.inMapping.get
      BlockCache.inMapping.set(true)
      val cf: CompletableFuture[Try[CachedBlock]] =
        try
          cache.get(key, (_, _) =>
            loaded = true
            fetch(key, load).map(fill).transform(Success(_)).asJava.toCompletableFuture)
        catch case NonFatal(e) => CompletableFuture.completedFuture(Failure(e))
        finally BlockCache.inMapping.set(wasInMapping)
      if loaded then
        misses.incrementAndGet()
      else
        hits.incrementAndGet()
        diskTier.foreach(_.touch(key))
      // A failure or a `HeapBlock` is removed before any caller sees it, so the next `get` loads again
      cf.asScala.transform: r =>
        val outcome = r.flatten
        outcome match
          case Success(_: OffHeapBlock) => ()
          case _ => cache.asMap().remove(key, cf)
        outcome

  /** The block from the disk tier or `load`, as on a miss of `get`, never kept in memory: a `HeapBlock`. Counts as a
    * miss
    */
  private[lucene] def getUncached(key: BlockKey, load: => Future[Array[Byte]]): Future[CachedBlock] =
    given ExecutionContext = ExecutionContext.parasitic
    misses.incrementAndGet()
    fetch(key, load).map(HeapBlock(_))

  /** Tests: every block filled into slots has them freed at once, so every block served from slots is stale */
  @volatile private[lucene] var freeAfterFill = false

  /** The bytes in slots; else, outside `get`'s mapping function, in slots freed by `takeRoom`; else on the heap */
  private def fill(data: Array[Byte]): CachedBlock =
    val filled = memory.fill(data)
      .orElse:
        if BlockCache.inMapping.get || memory.slotsFor(data.length).toLong * slotSize > memory.capacity then
          None
        else
          takeRoom(data)
    if freeAfterFill then filled.foreach(memory.free)
    filled.getOrElse(HeapBlock(data))

  /** Normally the reserve leaves free slots; when concurrent fills, or blocks filled but not yet weighed, have taken
    * them, the coldest blocks are removed, and their slots freed, one at a time until `data` fits or no block is left
    * to remove. Each removal is of exactly the entry seen, so a block replaced meanwhile is left alone. Never inside a
    * Caffeine `compute`: the removals update the map
    */
  private def takeRoom(data: Array[Byte]): Option[OffHeapBlock] =
    var filled: Option[OffHeapBlock] = None
    var progress = true
    while filled.isEmpty && progress do
      progress = false
      val it = eviction.coldest(BlockCache.ColdestBatch).entrySet().iterator()
      while filled.isEmpty && it.hasNext do
        val e = it.next()
        e.getValue match
          case v @ Success(o: OffHeapBlock) =>
            val cf = cache.asMap().get(e.getKey)
            if cf != null && cf.isDone && (cf.getNow(null) eq v) && cache.asMap().remove(e.getKey, cf) then
              memory.free(o)
              progress = true
              filled = memory.fill(data)
          case _ => ()
    filled

  /** Evicts every block kept (tests): their slots are freed, as on any eviction */
  private[lucene] def evictAll(): Unit =
    eviction.setMaximum(0)
    eviction.setMaximum(maxWeight)

  /** The capacity, the bytes of slabs allocated, and the bytes of slots holding blocks */
  def memoryStats: (capacity: Long, allocated: Long, used: Long) = memory.stats

  /** True when the block is cached or being loaded */
  def contains(key: BlockKey): Boolean = cache.getIfPresent(key) != null

  /** Calls of `get` so far that found the block (cached or being loaded), and those that loaded it */
  def stats: (hits: Long, misses: Long) = (hits = hits.get, misses = misses.get)

  /** True when the block is on disk (indexed by the disk tier); false without one */
  def onDisk(key: BlockKey): Boolean = diskTier.exists(_.contains(key))

  /** The disk tier's lookups that found a valid block, those that did not, and the bytes of its block files; zeros
    * without a tier
    */
  def diskStats: (hits: Long, misses: Long, bytes: Long) =
    diskTier.fold((hits = 0L, misses = 0L, bytes = 0L))(_.stats)

  /** Closes the disk tier, releasing its directory; the cache keeps working, memory-only. Crash-only: nothing depends
    * on it
    */
  def close(): Unit = diskTier.foreach(_.close())

object BlockCache:
  val DefaultMaxBytes: Long = 256L * 1024 * 1024
  val DefaultSlotSize: Int = 16 * 1024

  /** The coldest blocks `takeRoom` looks at per pass */
  private val ColdestBatch = 16

  /** True on a thread running any cache's `get` mapping function, inside Caffeine's `compute`, where nothing may evict */
  private val inMapping: ThreadLocal[Boolean] = ThreadLocal.withInitial(() => false)

  /** The per-JVM cache every directory uses unless its options name another */
  lazy val shared: BlockCache = BlockCache(DefaultMaxBytes)
