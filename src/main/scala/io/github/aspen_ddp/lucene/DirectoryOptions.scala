package io.github.aspen_ddp.lucene

import java.net.InetAddress
import scala.concurrent.duration.*
import scala.util.Try

/** A local mirror of the index's files: the directory it lives in and how many files are downloaded at once */
final case class MirrorOptions(path: os.Path, downloadParallelism: Int = 4):
  require(downloadParallelism > 0, s"downloadParallelism ($downloadParallelism) must be positive")

/** An on-disk tier of a `BlockCache`: the directory it lives in and the most bytes of block files it keeps there */
final case class DiskCacheOptions(path: os.Path, maxBytes: Long):
  require(maxBytes > 0, s"maxBytes ($maxBytes) must be positive")

/** Warming of the files a new reader's segments use (see `Prewarm`): at most `maxBytes` of them per warm, within
  * `timeout`, of the `extensions` in priority order. Either limit at zero disables warming
  */
final case class PrewarmOptions(maxBytes: Long = 64L * 1024 * 1024,
                                timeout: FiniteDuration = 5.seconds,
                                extensions: Vector[String] = Vector("tip", "kdi", "nvd", "tim")):
  require(maxBytes >= 0, s"maxBytes ($maxBytes) must not be negative")
  require(timeout >= Duration.Zero, s"timeout ($timeout) must not be negative")
  extensions.foreach: e =>
    require(e.nonEmpty && !e.contains('.') && e == e.toLowerCase,
      s"extension '$e' must be non-empty, lower-case and without a dot")

  def enabled: Boolean = maxBytes > 0 && timeout > Duration.Zero

/** Tuning of an `AspenDirectory`. The defaults are the design's: see `docs/Design.md` */
final case class DirectoryOptions(leaseRenewInterval: FiniteDuration = 5.seconds,
                                  leaseExpiry: FiniteDuration = 30.seconds,
                                  reclaimInterval: FiniteDuration = 10.seconds,
                                  reclaimBatch: Int = 64,
                                  reclaimGrace: FiniteDuration = 60.seconds,
                                  writeBufferSize: Int = 1024 * 1024,
                                  blockSize: Int = 64 * 1024,
                                  readAheadBlocks: Int = 8,
                                  blockCache: BlockCache = BlockCache.shared,
                                  ioTimeout: FiniteDuration = 60.seconds,
                                  holder: String = DirectoryOptions.localHostName,
                                  mirror: Option[MirrorOptions] = None,
                                  prewarm: PrewarmOptions = PrewarmOptions(),
                                  lockWait: FiniteDuration = Duration.Zero):
  // Leases store their expiry in whole milliseconds, and the renewal is scheduled in them
  require(leaseRenewInterval >= 1.milli, s"leaseRenewInterval ($leaseRenewInterval) must be at least 1 millisecond")
  require(leaseRenewInterval < leaseExpiry,
    s"leaseRenewInterval ($leaseRenewInterval) must be shorter than leaseExpiry ($leaseExpiry)")
  require(leaseExpiry.toMillis >= 1, s"leaseExpiry ($leaseExpiry) must be at least 1 millisecond")
  require(reclaimInterval >= 1.milli, s"reclaimInterval ($reclaimInterval) must be at least 1 millisecond")
  require(ioTimeout > Duration.Zero, s"ioTimeout ($ioTimeout) must be positive")
  require(reclaimGrace >= Duration.Zero, s"reclaimGrace ($reclaimGrace) must not be negative")
  require(reclaimBatch > 0, s"reclaimBatch ($reclaimBatch) must be positive")
  require(writeBufferSize > 0, s"writeBufferSize ($writeBufferSize) must be positive")
  require(blockSize > 0, s"blockSize ($blockSize) must be positive")
  require(lockWait >= Duration.Zero, s"lockWait ($lockWait) must not be negative")
  require(readAheadBlocks >= 0, s"readAheadBlocks ($readAheadBlocks) must not be negative")

object DirectoryOptions:
  /** Names the instance's host in its lease, for operators; nothing depends on it */
  def localHostName: String = Try(InetAddress.getLocalHost.getHostName).getOrElse("unknown")
