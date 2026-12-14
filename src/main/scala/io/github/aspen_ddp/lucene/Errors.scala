package io.github.aspen_ddp.lucene

import java.io.IOException
import org.apache.lucene.store.LockObtainFailedException

class IndexNameInUse(val name: String) extends IOException(s"Index name already in use: $name")

class NoSuchIndex(val name: String) extends IOException(s"No such index: $name")

class UnsupportedContentIda(val ida: String)
  extends IOException(s"Content allocator IDA must be Replication or RandomAccessReedSolomon, found: $ida")

class IndexInUse(val name: String, val liveLeases: Int)
  extends IOException(s"Index $name is in use by $liveLeases live reader lease(s)")

class WriterFenced(msg: String) extends IOException(msg)

class LeaseLost(msg: String) extends IOException(msg)

class MirrorInUse(val path: String)
  extends IOException(s"Mirror directory $path is in use by another AspenDirectory")

class DiskCacheInUse(val path: String)
  extends IOException(s"Disk cache directory $path is in use by another BlockCache")

/** A lock that another instance holds under a live lease: it may be free once that lease expires, unlike a lock this
  * directory holds itself
  */
private[lucene] final class LockHeldElsewhere(msg: String) extends LockObtainFailedException(msg)

/** A lock whose fence a higher token has taken: never obtainable with this token */
final class LockSuperseded(msg: String) extends LockObtainFailedException(msg)
