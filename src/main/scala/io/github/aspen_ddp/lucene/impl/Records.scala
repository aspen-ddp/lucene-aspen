package io.github.aspen_ddp.lucene.impl

import com.google.protobuf.ByteString
import io.github.aspen_ddp.aspen.client.ObjectAllocatorId
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.objects.KeyValueObjectPointer
import io.github.aspen_ddp.lucene.{LogPosition, codec}

import java.util.UUID
import scala.concurrent.duration.{DurationLong, FiniteDuration}

private[impl] def uuidBytes(id: UUID): ByteString = ByteString.copyFrom(Uuids.toArray(id))

private[impl] def uuidFrom(bs: ByteString): UUID = Uuids.get(bs.asReadOnlyByteBuffer())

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

private def unknownEnum(what: String, v: Any): Nothing =
  throw new java.io.IOException(s"Unrecognised $what value: $v")

enum IndexState:
  case Active, Deleting

  /** The stored form: an `IndexStateRecord` */
  def toArray: Array[Byte] = codec.IndexStateRecord(FormatVersion, toProto).toByteArray

  private[impl] def toProto: codec.IndexState = this match
    case Active => codec.IndexState.INDEX_ACTIVE
    case Deleting => codec.IndexState.INDEX_DELETING

object IndexState:
  def fromArray(arr: Array[Byte]): IndexState =
    val m = codec.IndexStateRecord.parseFrom(arr)
    checkVersion(m.formatVersion, "IndexStateRecord")
    fromProto(m.state)

  private[impl] def fromProto(p: codec.IndexState): IndexState = p match
    case codec.IndexState.INDEX_ACTIVE => Active
    case codec.IndexState.INDEX_DELETING => Deleting
    case other => unknownEnum("IndexState", other)

enum FileState:
  case Writing, Complete

  private[impl] def toProto: codec.FileState = this match
    case Writing => codec.FileState.FILE_WRITING
    case Complete => codec.FileState.FILE_COMPLETE

object FileState:
  private[impl] def fromProto(p: codec.FileState): FileState = p match
    case codec.FileState.FILE_WRITING => Writing
    case codec.FileState.FILE_COMPLETE => Complete
    case other => unknownEnum("FileState", other)

enum ReclaimPhase:
  case Pending, Freeing

  private[impl] def toProto: codec.ReclaimPhase = this match
    case Pending => codec.ReclaimPhase.RECLAIM_PENDING
    case Freeing => codec.ReclaimPhase.RECLAIM_FREEING

object ReclaimPhase:
  private[impl] def fromProto(p: codec.ReclaimPhase): ReclaimPhase = p match
    case codec.ReclaimPhase.RECLAIM_PENDING => Pending
    case codec.ReclaimPhase.RECLAIM_FREEING => Freeing
    case other => unknownEnum("ReclaimPhase", other)

case class FileEntry(fileId: UUID, state: FileState, length: Long, chunkSize: Int, chunkCount: Int,
                     readers: KeyValueObjectPointer):
  private[impl] def toMessage: codec.FileEntry =
    codec.FileEntry(FormatVersion, uuidBytes(fileId),
      state.toProto,
      length, chunkSize, chunkCount, ByteString.copyFrom(readers.toArray))

  def toArray: Array[Byte] = toMessage.toByteArray

object FileEntry:
  private[impl] def fromMessage(m: codec.FileEntry): FileEntry =
    checkVersion(m.formatVersion, "FileEntry")
    FileEntry(uuidFrom(m.fileId), FileState.fromProto(m.state), m.length, m.chunkSize, m.chunkCount, KeyValueObjectPointer(m.readers.toByteArray))

  def fromArray(arr: Array[Byte]): FileEntry = fromMessage(codec.FileEntry.parseFrom(arr))

case class PendingEntry(entry: FileEntry, phase: ReclaimPhase):
  def toArray: Array[Byte] =
    codec.PendingEntry(FormatVersion, Some(entry.toMessage),
      phase.toProto).toByteArray

object PendingEntry:
  def fromArray(arr: Array[Byte]): PendingEntry =
    val m = codec.PendingEntry.parseFrom(arr)
    checkVersion(m.formatVersion, "PendingEntry")
    PendingEntry(FileEntry.fromMessage(m.getEntry), ReclaimPhase.fromProto(m.phase))

/** A writer lock's fence. `token` is the fencing token of the last takeover: a takeover with a lower token is refused,
  * one with a higher token needs no lease to expire. 0 when never set
  */
case class FenceState(epoch: Long, owner: UUID, released: Boolean, token: Long = 0):
  def toArray: Array[Byte] = codec.FenceState(FormatVersion, epoch, uuidBytes(owner), released, token).toByteArray

object FenceState:
  val Initial: FenceState = FenceState(0, new UUID(0, 0), true)

  def fromArray(arr: Array[Byte]): FenceState =
    val m = codec.FenceState.parseFrom(arr)
    checkVersion(m.formatVersion, "FenceState")
    FenceState(m.epoch, uuidFrom(m.owner), m.released, m.token)

/** One instance's lease. `leaseExpiry` is the holder's own: every judge of the lease uses it, never its own options */
case class LeaseState(instanceId: UUID, holder: String, renewedAt: HLCTimestamp, openFloor: Long,
                      leaseExpiry: FiniteDuration):
  def toArray: Array[Byte] =
    codec.LeaseState(FormatVersion, uuidBytes(instanceId), holder, renewedAt.asLong, openFloor,
      leaseExpiry.toMillis).toByteArray

object LeaseState:
  def fromArray(arr: Array[Byte]): LeaseState =
    val m = codec.LeaseState.parseFrom(arr)
    checkVersion(m.formatVersion, "LeaseState")
    if m.leaseExpiryMillis <= 0 then throw new java.io.IOException(s"Malformed LeaseState: lease expiry ${m.leaseExpiryMillis}")
    LeaseState(uuidFrom(m.instanceId), m.holder, HLCTimestamp(m.renewedAt), m.openFloor, m.leaseExpiryMillis.millis)

/** The mirror directory's claim to one index: a mirror is never reused for another */
case class MirrorManifest(indexId: UUID):
  def toArray: Array[Byte] = codec.MirrorManifest(FormatVersion, uuidBytes(indexId)).toByteArray

object MirrorManifest:
  def fromArray(arr: Array[Byte]): MirrorManifest =
    val m = codec.MirrorManifest.parseFrom(arr)
    checkVersion(m.formatVersion, "MirrorManifest")
    MirrorManifest(uuidFrom(m.indexId))

/** A writer's latest near-real-time point: the `SegmentInfos` bytes and the entry of every file they name, so a reader
  * opens the files by id. `generation` is the one in the bytes' header, to pass to `SegmentInfos.readCommit`; it is
  * not `baseGeneration` while a commit is pending. Equality compares `segmentInfos` by content
  */
case class NrtCheckpoint(epoch: Long, version: Long, baseGeneration: Long, generation: Long, segmentInfos: Array[Byte],
                         files: Vector[(String, FileEntry)]):
  def toArray: Array[Byte] =
    codec.NrtCheckpoint(formatVersion = FormatVersion, epoch = epoch, version = version,
      baseGeneration = baseGeneration, segmentInfos = ByteString.copyFrom(segmentInfos),
      files = files.map((n, e) => codec.NamedFile(n, Some(e.toMessage))), generation = generation).toByteArray

  override def equals(other: Any): Boolean = other match
    case o: NrtCheckpoint =>
      epoch == o.epoch && version == o.version && baseGeneration == o.baseGeneration && generation == o.generation &&
        java.util.Arrays.equals(segmentInfos, o.segmentInfos) && files == o.files
    case _ => false

  override def hashCode: Int = (epoch, version, baseGeneration, generation, java.util.Arrays.hashCode(segmentInfos), files).hashCode

object NrtCheckpoint:
  def fromArray(arr: Array[Byte]): NrtCheckpoint =
    val m = codec.NrtCheckpoint.parseFrom(arr)
    checkVersion(m.formatVersion, "NrtCheckpoint")
    NrtCheckpoint(m.epoch, m.version, m.baseGeneration, m.generation, m.segmentInfos.toByteArray,
      m.files.map(f => f.name -> FileEntry.fromMessage(f.getEntry)).toVector)

/** The anchor of a log: its history, and the first position still held */
final case class LogState(historyId: String, start: LogPosition):
  def toArray: Array[Byte] =
    codec.LogStateRecord(FormatVersion, historyId, start.segment, start.offset).toByteArray

object LogState:
  def fromArray(arr: Array[Byte]): LogState =
    val m = codec.LogStateRecord.parseFrom(arr)
    checkVersion(m.formatVersion, "LogStateRecord")
    LogState(m.historyId, LogPosition(m.startSegment, m.startOffset))

/** The header at the start of every log segment object.
  *
  * @param firstFrame the offset of the first frame that starts in the segment, `Some(0)` if none does; `None` for a
  *                   version-1 header, which does not record it (written only as such, by tests). Explicit, so no
  *                   header claims "no frame starts here" by omission; `LogFrames.segmentHeaderLength` gives the
  *                   length, which does not depend on it
  */
final case class LogSegmentHeader(historyId: String, segment: Long, firstFrame: Option[Int]):
  def toArray: Array[Byte] = firstFrame match
    case Some(f) =>
      codec.LogSegmentHeaderRecord(LogSegmentHeader.FormatVersion, historyId, segment, Some(f)).toByteArray
    case None => codec.LogSegmentHeaderRecord(1, historyId, segment, None).toByteArray

object LogSegmentHeader:
  /** Version 2 records `first_frame`; version 1 is still read */
  val FormatVersion = 2

  def fromArray(arr: Array[Byte]): LogSegmentHeader =
    val m = codec.LogSegmentHeaderRecord.parseFrom(arr)
    m.formatVersion match
      case 1 => LogSegmentHeader(m.historyId, m.segment, None)
      case FormatVersion =>
        val f = m.firstFrame.getOrElse(throw new java.io.IOException("LogSegmentHeaderRecord has no first_frame"))
        if f < 0 then throw new java.io.IOException(s"LogSegmentHeaderRecord has an impossible first_frame $f")
        LogSegmentHeader(m.historyId, m.segment, Some(f))
      case v => throw new java.io.IOException(s"Unsupported LogSegmentHeaderRecord format version $v")
