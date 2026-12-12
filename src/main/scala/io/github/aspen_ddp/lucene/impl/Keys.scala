package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.objects.Key

import java.nio.ByteBuffer
import java.util.UUID

/** UUIDs as 16 big-endian bytes, most significant half first, as in every key and record that holds one */
object Uuids:
  val Size = 16

  def put(bb: ByteBuffer, id: UUID): ByteBuffer = bb.putLong(id.getMostSignificantBits).putLong(id.getLeastSignificantBits)

  def get(bb: ByteBuffer): UUID = new UUID(bb.getLong(), bb.getLong())

  def toArray(id: UUID): Array[Byte] = put(ByteBuffer.allocate(Size), id).array()

/** The keys of the index root and of its trees. Every tree orders its keys by unsigned bytes */
object Keys:
  val RootConfig: Key = Key("config")
  val RootState: Key = Key("state")
  /** The pointer of the NRT checkpoint object, inserted by the first publish and never changed */
  val RootNrt: Key = Key("nrt")
  val FilesTree: Key = Key("files")
  val ChunksTree: Key = Key("chunks")
  val PendingTree: Key = Key("pending")
  val LeasesTree: Key = Key("leases")
  val LocksTree: Key = Key("locks")

  /** A chunk key: the file id, then the chunk index (big-endian, so keys sort by index) */
  private val ChunkKeySize = Uuids.Size + Integer.BYTES
  /** A pending key: the deletion HLC (big-endian, so keys sort by deletion time), then the file id */
  private val PendingKeySize = java.lang.Long.BYTES + Uuids.Size
  /** A reader key: the instance id, then its sequence number */
  private val ReaderKeySize = Uuids.Size + java.lang.Long.BYTES

  def fileKey(name: String): Key = Key(name)

  def chunkKey(fileId: UUID, index: Int): Key =
    Key(Uuids.put(ByteBuffer.allocate(ChunkKeySize), fileId).putInt(index).array())

  /** The chunk index of a chunk key */
  def chunkIndexOf(k: Key): Int = ByteBuffer.wrap(k.bytes).getInt(Uuids.Size)

  /** All chunk keys of the file: start inclusive, end exclusive. Chunk indexes are non-negative, so the end key
    * (index -1, all bits set) sorts above every one of them under unsigned byte order
    */
  def chunkRange(fileId: UUID): (Key, Key) = (chunkKey(fileId, 0), chunkKey(fileId, -1))

  def pendingKey(deletedAt: HLCTimestamp, fileId: UUID): Key =
    Key(Uuids.put(ByteBuffer.allocate(PendingKeySize).putLong(deletedAt.asLong), fileId).array())

  def leaseKey(id: UUID): Key = Key(id)

  def lockKey(name: String): Key = Key(name)

  def readerKey(instanceId: UUID, seq: Long): Key =
    Key(Uuids.put(ByteBuffer.allocate(ReaderKeySize), instanceId).putLong(seq).array())

  def parseReaderKey(k: Key): (UUID, Long) =
    val bb = ByteBuffer.wrap(k.bytes)
    (Uuids.get(bb), bb.getLong())
