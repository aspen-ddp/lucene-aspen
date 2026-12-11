package io.github.aspen_ddp.lucene.impl

import com.google.protobuf.ByteString
import io.github.aspen_ddp.aspen.client.ObjectAllocatorId
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.objects.KeyValueObjectPointer
import io.github.aspen_ddp.lucene.codec

import java.nio.ByteBuffer
import java.util.UUID

private def uuidBytes(id: UUID): ByteString =
  ByteString.copyFrom(ByteBuffer.allocate(16).putLong(id.getMostSignificantBits).putLong(id.getLeastSignificantBits).array())

private def uuidFrom(bs: ByteString): UUID =
  val bb = bs.asReadOnlyByteBuffer()
  new UUID(bb.getLong(), bb.getLong())

private val FormatVersion = 1

private def checkVersion(v: Int, what: String): Unit =
  if v != FormatVersion then throw new java.io.IOException(s"Unsupported $what format version $v")

case class IndexConfigRecord(metadataAllocator: ObjectAllocatorId, contentAllocator: ObjectAllocatorId, chunkSize: Int):
  def toArray: Array[Byte] =
    codec.IndexConfigRecord(FormatVersion, ByteString.copyFrom(metadataAllocator.toArray),
      ByteString.copyFrom(contentAllocator.toArray), chunkSize).toByteArray

object IndexConfigRecord:
  def fromArray(arr: Array[Byte]): IndexConfigRecord =
    val m = codec.IndexConfigRecord.parseFrom(arr)
    checkVersion(m.formatVersion, "IndexConfigRecord")
    IndexConfigRecord(ObjectAllocatorId(m.metadataAllocator.toByteArray), ObjectAllocatorId(m.contentAllocator.toByteArray),
      m.chunkSize)

enum IndexState:
  case Active, Deleting

enum FileState:
  case Writing, Complete

enum ReclaimPhase:
  case Pending, Freeing

case class FileEntry(fileId: UUID, state: FileState, length: Long, chunkSize: Int, chunkCount: Int,
                     readers: KeyValueObjectPointer):
  private[impl] def toMessage: codec.FileEntry =
    codec.FileEntry(FormatVersion, uuidBytes(fileId),
      state match
        case FileState.Writing => codec.FileState.FILE_WRITING
        case FileState.Complete => codec.FileState.FILE_COMPLETE,
      length, chunkSize, chunkCount, ByteString.copyFrom(readers.toArray))

  def toArray: Array[Byte] = toMessage.toByteArray

object FileEntry:
  private[impl] def fromMessage(m: codec.FileEntry): FileEntry =
    checkVersion(m.formatVersion, "FileEntry")
    val state = m.state match
      case codec.FileState.FILE_COMPLETE => FileState.Complete
      case _ => FileState.Writing
    FileEntry(uuidFrom(m.fileId), state, m.length, m.chunkSize, m.chunkCount, KeyValueObjectPointer(m.readers.toByteArray))

  def fromArray(arr: Array[Byte]): FileEntry = fromMessage(codec.FileEntry.parseFrom(arr))

case class PendingEntry(entry: FileEntry, phase: ReclaimPhase):
  def toArray: Array[Byte] =
    codec.PendingEntry(FormatVersion, Some(entry.toMessage),
      phase match
        case ReclaimPhase.Pending => codec.ReclaimPhase.RECLAIM_PENDING
        case ReclaimPhase.Freeing => codec.ReclaimPhase.RECLAIM_FREEING).toByteArray

object PendingEntry:
  def fromArray(arr: Array[Byte]): PendingEntry =
    val m = codec.PendingEntry.parseFrom(arr)
    checkVersion(m.formatVersion, "PendingEntry")
    val phase = m.phase match
      case codec.ReclaimPhase.RECLAIM_FREEING => ReclaimPhase.Freeing
      case _ => ReclaimPhase.Pending
    PendingEntry(FileEntry.fromMessage(m.getEntry), phase)

case class FenceState(epoch: Long, owner: UUID, released: Boolean):
  def toArray: Array[Byte] = codec.FenceState(FormatVersion, epoch, uuidBytes(owner), released).toByteArray

object FenceState:
  val Initial: FenceState = FenceState(0, new UUID(0, 0), true)

  def fromArray(arr: Array[Byte]): FenceState =
    val m = codec.FenceState.parseFrom(arr)
    checkVersion(m.formatVersion, "FenceState")
    FenceState(m.epoch, uuidFrom(m.owner), m.released)

case class LeaseState(instanceId: UUID, holder: String, renewedAt: HLCTimestamp, openFloor: Long):
  def toArray: Array[Byte] =
    codec.LeaseState(FormatVersion, uuidBytes(instanceId), holder, renewedAt.asLong, openFloor).toByteArray

object LeaseState:
  def fromArray(arr: Array[Byte]): LeaseState =
    val m = codec.LeaseState.parseFrom(arr)
    checkVersion(m.formatVersion, "LeaseState")
    LeaseState(uuidFrom(m.instanceId), m.holder, HLCTimestamp(m.renewedAt), m.openFloor)
