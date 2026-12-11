package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.objects.Key

import java.nio.ByteBuffer
import java.util.UUID

object Keys:
  val RootConfig: Key = Key("config")
  val RootState: Key = Key("state")
  val FilesTree: Key = Key("files")
  val ChunksTree: Key = Key("chunks")
  val PendingTree: Key = Key("pending")
  val LeasesTree: Key = Key("leases")
  val LocksTree: Key = Key("locks")

  def fileKey(name: String): Key = Key(name)

  def chunkKey(fileId: UUID, index: Int): Key =
    val bb = ByteBuffer.allocate(20)
    bb.putLong(fileId.getMostSignificantBits).putLong(fileId.getLeastSignificantBits).putInt(index)
    Key(bb.array())

  /** All chunk keys of the file: start inclusive, end exclusive. Chunk indexes are non-negative, so the end key
    * (index -1, all bits set) sorts above every one of them under unsigned byte order
    */
  def chunkRange(fileId: UUID): (Key, Key) = (chunkKey(fileId, 0), chunkKey(fileId, -1))

  def pendingKey(deletedAt: HLCTimestamp, fileId: UUID): Key =
    val bb = ByteBuffer.allocate(24)
    bb.putLong(deletedAt.asLong).putLong(fileId.getMostSignificantBits).putLong(fileId.getLeastSignificantBits)
    Key(bb.array())

  def leaseKey(id: UUID): Key = Key(id)

  def lockKey(name: String): Key = Key(name)

  def readerKey(instanceId: UUID, seq: Long): Key =
    val bb = ByteBuffer.allocate(24)
    bb.putLong(instanceId.getMostSignificantBits).putLong(instanceId.getLeastSignificantBits).putLong(seq)
    Key(bb.array())

  def parseReaderKey(k: Key): (UUID, Long) =
    val bb = ByteBuffer.wrap(k.bytes)
    (new UUID(bb.getLong(), bb.getLong()), bb.getLong())
