package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.aspen.client.PoolObjectAllocatorId
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, KeyValueObjectPointer, ObjectId}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import io.github.aspen_ddp.lucene.codec
import com.google.protobuf.ByteString

import io.github.aspen_ddp.lucene.LogPosition

import java.io.IOException
import java.util.UUID

class RecordsSuite extends AnyFunSuite with Matchers:
  private val ord = ByteArrayKeyOrdering
  private def lt(a: Key, b: Key): Boolean = ord.compare(a, b) < 0

  private val pool = PoolId(UUID.randomUUID())
  private def kvp = KeyValueObjectPointer(ObjectId(UUID.randomUUID()), pool, Array[Byte](1, 2, 3))
  private def entry(state: FileState) = FileEntry(UUID.randomUUID(), state, 1L << 40, 8 << 20, 7, kvp)

  test("IndexConfigRecord round-trips"):
    val r = IndexConfigRecord(PoolObjectAllocatorId(PoolId(UUID.randomUUID())),
      PoolObjectAllocatorId(PoolId(UUID.randomUUID())), 8 << 20)
    IndexConfigRecord.fromArray(r.toArray) shouldBe r

  test("FileEntry and PendingEntry round-trip"):
    for s <- FileState.values do
      val e = entry(s)
      FileEntry.fromArray(e.toArray) shouldBe e
      for p <- ReclaimPhase.values do
        val pe = PendingEntry(e, p)
        PendingEntry.fromArray(pe.toArray) shouldBe pe

  test("FenceState and LeaseState round-trip"):
    val f = FenceState(42, UUID.randomUUID(), false)
    FenceState.fromArray(f.toArray) shouldBe f
    FenceState.fromArray(FenceState.Initial.toArray) shouldBe FenceState.Initial
    val tokened = FenceState(4, f.owner, false, 7)
    FenceState.fromArray(tokened.toArray) shouldBe tokened
    val l = LeaseState(UUID.randomUUID(), "host-1", HLCTimestamp(123456789L), 77L, scala.concurrent.duration.Duration(30, "s"))
    LeaseState.fromArray(l.toArray) shouldBe l
    // A lease without its holder's expiry cannot be judged
    an [IOException] should be thrownBy LeaseState.fromArray(codec.LeaseState.parseFrom(l.toArray).withLeaseExpiryMillis(0).toByteArray)

  test("MirrorManifest round-trips and rejects another format version"):
    val m = MirrorManifest(UUID.randomUUID())
    MirrorManifest.fromArray(m.toArray) shouldBe m
    val bad = codec.MirrorManifest(2, ByteString.copyFrom(new Array[Byte](16))).toByteArray
    val e = intercept[IOException](MirrorManifest.fromArray(bad))
    e.getMessage shouldBe "Unsupported MirrorManifest format version 2"

  test("NrtCheckpoint round-trips and rejects another format version"):
    val c = NrtCheckpoint(3, 17, -1, 2, Array[Byte](9, 8, 7), Vector("_0.cfs" -> entry(FileState.Complete),
      "_0.si" -> entry(FileState.Complete)))
    NrtCheckpoint.fromArray(c.toArray) shouldBe c
    val bad = codec.NrtCheckpoint.parseFrom(c.toArray).withFormatVersion(2).toByteArray
    an [IOException] should be thrownBy NrtCheckpoint.fromArray(bad)

  test("chunk keys sort by index and fall in the file's range"):
    val id = UUID.randomUUID()
    val other = UUID.randomUUID()
    lt(Keys.chunkKey(id, 1), Keys.chunkKey(id, 2)) shouldBe true
    lt(Keys.chunkKey(id, 2), Keys.chunkKey(id, 256)) shouldBe true
    val (start, end) = Keys.chunkRange(id)
    for i <- Seq(0, 1, 2, 256, 65536, Int.MaxValue) do
      val k = Keys.chunkKey(id, i)
      (ord.compare(k, start) >= 0 && lt(k, end)) shouldBe true
      val o = Keys.chunkKey(other, i)
      (ord.compare(o, start) >= 0 && lt(o, end)) shouldBe false

  test("pending keys sort by deletion time"):
    val a = UUID.randomUUID()
    val b = UUID.randomUUID()
    lt(Keys.pendingKey(HLCTimestamp(10), a), Keys.pendingKey(HLCTimestamp(11), b)) shouldBe true
    lt(Keys.pendingKey(HLCTimestamp(10), b), Keys.pendingKey(HLCTimestamp(11), a)) shouldBe true

  test("reader keys parse"):
    val id = UUID.randomUUID()
    Keys.parseReaderKey(Keys.readerKey(id, 99L)) shouldBe (id, 99L)

  test("reader keys sort by instance, then by sequence; an instance's keys are contiguous"):
    val a = new UUID(1L, 0L)
    val b = new UUID(1L, 1L)
    lt(Keys.readerKey(a, 1L), Keys.readerKey(a, 2L)) shouldBe true
    lt(Keys.readerKey(a, 255L), Keys.readerKey(a, 256L)) shouldBe true
    lt(Keys.readerKey(a, Long.MaxValue), Keys.readerKey(b, 0L)) shouldBe true

  test("pending keys of one deletion time sort by file id"):
    val t = HLCTimestamp(42)
    lt(Keys.pendingKey(t, new UUID(0L, 1L)), Keys.pendingKey(t, new UUID(0L, 2L))) shouldBe true
    lt(Keys.pendingKey(t, new UUID(Long.MaxValue, 0L)), Keys.pendingKey(HLCTimestamp(43), new UUID(0L, 0L))) shouldBe true

  test("chunk keys give back their index"):
    val id = UUID.randomUUID()
    for i <- Seq(0, 1, 255, 256, Int.MaxValue) do Keys.chunkIndexOf(Keys.chunkKey(id, i)) shouldBe i

  test("UUIDs pack to 16 bytes, most significant half first, and back"):
    val id = new UUID(0x0102030405060708L, 0x090a0b0c0d0e0f10L)
    Uuids.toArray(id).toSeq shouldBe (1 to 16).map(_.toByte)
    Uuids.get(java.nio.ByteBuffer.wrap(Uuids.toArray(id))) shouldBe id

  test("IndexState maps to and from its proto enum"):
    for s <- IndexState.values do IndexState.fromProto(s.toProto) shouldBe s

  test("a record with a different format_version is rejected"):
    val bad = codec.FenceState(2, 1, ByteString.copyFrom(new Array[Byte](16)), false).toByteArray
    an [IOException] should be thrownBy FenceState.fromArray(bad)

  test("a FenceState written without a token reads token 0"):
    val u = UUID.randomUUID()
    val old = codec.FenceState(FormatVersion, 4, uuidBytes(u), false).toByteArray
    FenceState.fromArray(old) shouldBe FenceState(4, u, false, 0)

  test("an unknown enum value is rejected"):
    val bad = FileEntry(UUID.randomUUID(), FileState.Complete, 1, 1, 1, kvp).toMessage
      .withState(codec.FileState.Unrecognized(99))
    an [IOException] should be thrownBy FileEntry.fromArray(bad.toByteArray)
    an [IOException] should be thrownBy PendingEntry.fromArray(
      codec.PendingEntry(1, Some(FileEntry(UUID.randomUUID(), FileState.Complete, 1, 1, 1, kvp).toMessage),
        codec.ReclaimPhase.Unrecognized(99)).toByteArray)
    an [IOException] should be thrownBy IndexState.fromProto(codec.IndexState.Unrecognized(99))

  test("IndexState is stored as a versioned record: a bare enum byte is rejected"):
    for s <- IndexState.values do IndexState.fromArray(s.toArray) shouldBe s
    an [IOException] should be thrownBy IndexState.fromArray(Array[Byte](1))
    an [IOException] should be thrownBy IndexState.fromArray(Array[Byte](0))

  test("DirectoryOptions requires leaseRenewInterval < leaseExpiry"):
    import scala.concurrent.duration.*
    an [IllegalArgumentException] should be thrownBy
      io.github.aspen_ddp.lucene.DirectoryOptions(leaseRenewInterval = 30.seconds, leaseExpiry = 30.seconds)

  test("DirectoryOptions rejects durations and sizes a directory cannot work with"):
    import scala.concurrent.duration.*
    import io.github.aspen_ddp.lucene.DirectoryOptions
    val bad: Seq[() => DirectoryOptions] = Seq(
      // Leases store their expiry in whole milliseconds, and a stored expiry of 0 is malformed
      () => DirectoryOptions(leaseRenewInterval = 100.micros, leaseExpiry = 999.micros),
      () => DirectoryOptions(leaseRenewInterval = Duration.Zero),
      () => DirectoryOptions(leaseRenewInterval = 500.micros),
      () => DirectoryOptions(reclaimInterval = Duration.Zero),
      () => DirectoryOptions(reclaimBatch = 0),
      () => DirectoryOptions(reclaimGrace = -1.second),
      () => DirectoryOptions(writeBufferSize = 0),
      () => DirectoryOptions(blockSize = 0),
      () => DirectoryOptions(readAheadBlocks = -1),
      () => DirectoryOptions(ioTimeout = Duration.Zero),
      () => DirectoryOptions(ioTimeout = -1.second))
    bad.foreach(make => an [IllegalArgumentException] should be thrownBy make())
    DirectoryOptions(leaseRenewInterval = 1.milli, leaseExpiry = 2.millis, readAheadBlocks = 0).leaseExpiry shouldBe 2.millis

  test("LogState and LogSegmentHeader round-trip"):
    val s = LogState("uuid-1", LogPosition(7, 4096))
    LogState.fromArray(s.toArray) shouldBe s
    val h = LogSegmentHeader("uuid-1", 7, Some(57))
    LogSegmentHeader.fromArray(h.toArray) shouldBe h
    LogSegmentHeader.fromArray(h.copy(firstFrame = Some(0)).toArray) shouldBe h.copy(firstFrame = Some(0))

  test("a version-1 LogSegmentHeader reads with its first frame unknown; first_frame does not change the length"):
    LogSegmentHeader.fromArray(codec.LogSegmentHeaderRecord(1, "h", 3).toByteArray) shouldBe
      LogSegmentHeader("h", 3, None)
    LogSegmentHeader("h", 3, Some(0)).toArray.length shouldBe LogSegmentHeader("h", 3, Some(4000)).toArray.length

  test("log records of an unknown format version are refused"):
    val bad = codec.LogStateRecord(2, "h", 0, 0).toByteArray
    an[IOException] should be thrownBy LogState.fromArray(bad)
    val badHeader = codec.LogSegmentHeaderRecord(3, "h", 0).toByteArray
    an[IOException] should be thrownBy LogSegmentHeader.fromArray(badHeader)

  test("a log's state key sorts before its segment keys, segments sort by number, and the range holds only them"):
    lt(Keys.logStateKey("translog"), Keys.logSegmentKey("translog", 0)) shouldBe true
    lt(Keys.logSegmentKey("translog", 1), Keys.logSegmentKey("translog", 256)) shouldBe true
    val (lo, hi) = Keys.logSegmentRange("translog")
    lt(Keys.logStateKey("translog"), lo) shouldBe true
    lt(Keys.logSegmentKey("translog", Long.MaxValue), hi) shouldBe true
    lt(hi, Keys.logStateKey("translog2")) shouldBe true
    Keys.segmentNumberOf(Keys.logSegmentKey("translog", 300)) shouldBe 300L

  test("log names must be non-empty and free of control characters"):
    an[IllegalArgumentException] should be thrownBy Keys.requireLogName("")
    an[IllegalArgumentException] should be thrownBy Keys.requireLogName("a\u0001b")
    Keys.requireLogName("translog")

  test("LogPosition orders by segment, then offset"):
    val ps = List(LogPosition(1, 5), LogPosition(0, 9), LogPosition(1, 0))
    ps.sorted shouldBe List(LogPosition(0, 9), LogPosition(1, 0), LogPosition(1, 5))
