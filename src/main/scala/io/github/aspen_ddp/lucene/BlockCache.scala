package io.github.aspen_ddp.lucene

import com.github.benmanes.caffeine.cache as caffeine
import com.github.blemale.scaffeine.Scaffeine

import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.FutureConverters.*
import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal

/** Block `block` of chunk `chunk` of file `fileId`, `length` bytes long. Blocks never span chunks; a chunk's last block
  * may be short. The length is part of the key because a file still being written grows: an input opened earlier
  * reads a shorter last block than one opened later, and each must get the bytes it asked for
  */
final case class BlockKey(fileId: UUID, chunk: Int, block: Int, length: Int)

/** Blocks of file content, shared by every input given it, bounded by their total bytes. Files never change once
  * written, so blocks are never invalidated, only evicted. Concurrent misses of one block share one load, and a failed
  * load is not kept. See "Reading" in docs/Design.md
  */
final class BlockCache(maxBytes: Long):
  /** Loads complete with their outcome rather than failing, so Caffeine does not log failures the caller handles */
  private val cache: caffeine.AsyncCache[BlockKey, Try[Array[Byte]]] =
    Scaffeine().maximumWeight(maxBytes).weigher[BlockKey, Try[Array[Byte]]]((_, v) => v.fold(_ => 0, _.length))
      .buildAsync[BlockKey, Try[Array[Byte]]]().underlying

  private val hits = new AtomicLong
  private val misses = new AtomicLong

  /** The block, from the cache or else from `load`, which is evaluated only on a miss */
  def get(key: BlockKey, load: => Future[Array[Byte]]): Future[Array[Byte]] =
    given ExecutionContext = ExecutionContext.parasitic
    var loaded = false
    // Caffeine runs the mapping function on this thread, inside the call, and only when the key is absent
    val cf: CompletableFuture[Try[Array[Byte]]] =
      try
        cache.get(key, (_, _) =>
          loaded = true
          val f = try load catch case NonFatal(e) => Future.failed(e)
          f.transform(Success(_)).asJava.toCompletableFuture)
      catch case NonFatal(e) => CompletableFuture.completedFuture(Failure(e))
    if loaded then misses.incrementAndGet() else hits.incrementAndGet()
    // A failure is removed before any caller sees it, so the next `get` loads again
    cf.asScala.transform: r =>
      val outcome = r.flatten
      if outcome.isFailure then cache.asMap().remove(key, cf)
      outcome

  /** True when the block is cached or being loaded */
  def contains(key: BlockKey): Boolean = cache.getIfPresent(key) != null

  /** Calls of `get` so far that found the block (cached or being loaded), and those that loaded it */
  def stats: (hits: Long, misses: Long) = (hits = hits.get, misses = misses.get)

object BlockCache:
  val DefaultMaxBytes: Long = 256L * 1024 * 1024
  /** The per-JVM cache every directory uses unless its options name another */
  lazy val shared: BlockCache = BlockCache(DefaultMaxBytes)
