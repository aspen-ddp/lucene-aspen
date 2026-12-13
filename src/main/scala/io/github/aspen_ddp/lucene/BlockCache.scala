package io.github.aspen_ddp.lucene

import com.github.benmanes.caffeine.cache as caffeine
import com.github.blemale.scaffeine.Scaffeine
import io.github.aspen_ddp.lucene.impl.DiskTier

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

/** Blocks of file content, shared by every input given it, bounded by their total bytes. Files never change once
  * written, so blocks are never invalidated, only evicted. Concurrent misses of one block share one load, and a failed
  * load is not kept. See "Reading" in docs/Design.md
  *
  * With `disk` set, blocks are also kept on local disk below the memory tier, bounded by `disk.maxBytes`: a block
  * missing from memory is read from disk, and only on a disk miss loaded by `load`; a block loaded is offered to disk in
  * the background (best effort, never awaited), and a memory hit marks the block used on disk too, so blocks hot in
  * memory are not evicted from disk. A disk failure only falls back to `load`. Construction opens the disk tier, so it
  * fails with `DiskCacheInUse` when another cache holds the directory, or with an `IOException`. After `close` the cache
  * keeps working, memory-only.
  */
final class BlockCache(maxBytes: Long, disk: Option[DiskCacheOptions] = None):
  /** Loads complete with their outcome rather than failing, so Caffeine does not log failures the caller handles */
  private val cache: caffeine.AsyncCache[BlockKey, Try[Array[Byte]]] =
    Scaffeine().maximumWeight(maxBytes).weigher[BlockKey, Try[Array[Byte]]]((_, v) => v.fold(_ => 0, _.length))
      .buildAsync[BlockKey, Try[Array[Byte]]]().underlying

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
  def get(key: BlockKey, load: => Future[Array[Byte]]): Future[Array[Byte]] =
    given ExecutionContext = ExecutionContext.parasitic
    var loaded = false
    // Caffeine runs the mapping function on this thread, inside the call, and only when the key is absent
    val cf: CompletableFuture[Try[Array[Byte]]] =
      try
        cache.get(key, (_, _) =>
          loaded = true
          fetch(key, load).transform(Success(_)).asJava.toCompletableFuture)
      catch case NonFatal(e) => CompletableFuture.completedFuture(Failure(e))
    if loaded then
      misses.incrementAndGet()
    else
      hits.incrementAndGet()
      diskTier.foreach(_.touch(key))
    // A failure is removed before any caller sees it, so the next `get` loads again
    cf.asScala.transform: r =>
      val outcome = r.flatten
      if outcome.isFailure then cache.asMap().remove(key, cf)
      outcome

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
  /** The per-JVM cache every directory uses unless its options name another */
  lazy val shared: BlockCache = BlockCache(DefaultMaxBytes)
