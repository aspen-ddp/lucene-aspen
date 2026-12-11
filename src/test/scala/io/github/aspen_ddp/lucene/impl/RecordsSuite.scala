package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.aspen.client.PoolObjectAllocatorId
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, KeyValueObjectPointer, ObjectId}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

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
    val l = LeaseState(UUID.randomUUID(), "host-1", HLCTimestamp(123456789L), 77L)
    LeaseState.fromArray(l.toArray) shouldBe l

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
