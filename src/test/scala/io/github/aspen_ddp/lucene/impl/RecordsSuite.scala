package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.aspen.client.PoolObjectAllocatorId
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, KeyValueObjectPointer, ObjectId}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import io.github.aspen_ddp.lucene.codec
import com.google.protobuf.ByteString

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
    val l = LeaseState(UUID.randomUUID(), "host-1", HLCTimestamp(123456789L), 77L, scala.concurrent.duration.Duration(30, "s"))
    LeaseState.fromArray(l.toArray) shouldBe l
    // A lease without its holder's expiry cannot be judged
    an [IOException] should be thrownBy LeaseState.fromArray(codec.LeaseState.parseFrom(l.toArray).withLeaseExpiryMillis(0).toByteArray)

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

  test("IndexState maps to and from its proto enum"):
    for s <- IndexState.values do IndexState.fromProto(s.toProto) shouldBe s

  test("a record with a different format_version is rejected"):
    val bad = codec.FenceState(2, 1, ByteString.copyFrom(new Array[Byte](16)), false).toByteArray
    an [IOException] should be thrownBy FenceState.fromArray(bad)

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
