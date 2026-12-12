package io.github.aspen_ddp.lucene

import java.net.InetAddress
import scala.concurrent.duration.*
import scala.util.Try

/** Tuning of an `AspenDirectory`. The defaults are the design's: see `docs/Design.md` */
final case class DirectoryOptions(leaseRenewInterval: FiniteDuration = 5.seconds,
                                  leaseExpiry: FiniteDuration = 30.seconds,
                                  reclaimInterval: FiniteDuration = 10.seconds,
                                  reclaimBatch: Int = 64,
                                  writeBufferSize: Int = 1024 * 1024,
                                  blockSize: Int = 64 * 1024,
                                  readAheadBlocks: Int = 8,
                                  blockCache: BlockCache = BlockCache.shared,
                                  ioTimeout: FiniteDuration = 60.seconds,
                                  holder: String = DirectoryOptions.localHostName):
  require(leaseRenewInterval < leaseExpiry,
    s"leaseRenewInterval ($leaseRenewInterval) must be shorter than leaseExpiry ($leaseExpiry)")

object DirectoryOptions:
  /** Names the instance's host in its lease, for operators; nothing depends on it */
  def localHostName: String = Try(InetAddress.getLocalHost.getHostName).getOrElse("unknown")
