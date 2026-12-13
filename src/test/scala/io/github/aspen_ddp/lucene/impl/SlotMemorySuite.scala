package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.aspen.TestLoggingConfig
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.lang.foreign.{Arena, MemorySegment}
import scala.collection.mutable.ArrayBuffer

class SlotMemorySuite extends AnyFunSuite with Matchers:
  // Silences logging in the forked test JVM, as the other suites do
  TestLoggingConfig

  test("capacity is maxBytes rounded down to whole slots; nothing allocated until used"):
    val m = SlotMemory(1000, 64)
    m.capacity shouldBe 960
    m.stats shouldBe (960L, 0L, 0L)
    val none = SlotMemory(10, 64)
    none.capacity shouldBe 0
    none.fill(Array[Byte](1)) shouldBe None

  test("slabs are allocated on demand and never exceed capacity"):
    val sizes = ArrayBuffer.empty[Long]
    val m = SlotMemory(10L << 20, 16384, n => { sizes += n; Arena.ofAuto().allocate(n, 8) })
    m.stats.allocated shouldBe 0
    val block = new Array[Byte](64 << 10)
    var held = 0
    while m.fill(block).isDefined do held += 1
    held shouldBe 160
    sizes.sum shouldBe (10L << 20)
    sizes.toSeq shouldBe Seq(4L << 20, 4L << 20, 2L << 20)
    m.stats.used shouldBe m.stats.allocated

  test("a block round-trips through slots, including short and multi-slot blocks"):
    val m = SlotMemory(64 * 16, 64)
    for n <- Seq(1, 63, 64, 65, 200) do
      val data = Array.tabulate[Byte](n)(i => (i * 7 + n).toByte)
      val b = m.fill(data).get
      b.length shouldBe n
      val buf = new Array[Byte](n)
      b.copyTo(0, buf, 0, n)
      buf.toSeq shouldBe data.toSeq
      (0 until n).foreach(i => b.byteAt(i) shouldBe data(i))
      b.valid(0, n) shouldBe true
      if n > 70 then
        val part = new Array[Byte](10)
        b.copyTo(60, part, 0, 10)
        part.toSeq shouldBe data.slice(60, 70).toSeq
      m.free(b)

  test("shortAt, intAt and longAt read little-endian at every offset, within and across slots, on and off the heap"):
    val m = SlotMemory(64 * 16, 16)
    val data = new Array[Byte](200)
    new scala.util.Random(5).nextBytes(data)
    val le = java.nio.ByteBuffer.wrap(data).order(java.nio.ByteOrder.LITTLE_ENDIAN)
    for b <- Seq(m.fill(data).get, new io.github.aspen_ddp.lucene.HeapBlock(data)) do
      for i <- 0 to 200 - 8 do
        (b.shortAt(i), b.intAt(i), b.longAt(i)) shouldBe ((le.getShort(i), le.getInt(i), le.getLong(i)))
      for i <- 192 to 198 do
        b.shortAt(i) shouldBe le.getShort(i)

  test("valid is false for any range touching a freed slot, within one slot or across several"):
    val m = SlotMemory(64 * 16, 16)
    val a = m.fill(new Array[Byte](64)).get
    m.free(a)
    Seq((0, 1), (5, 8), (15, 1), (14, 4), (0, 64), (40, 20)).foreach((i, n) => a.valid(i, n) shouldBe false)
    a.valid(3, 0) shouldBe true

  test("free advances the generation: a held block becomes invalid once its slots are reused"):
    val m = SlotMemory(64, 64)
    val a = m.fill(Array.fill[Byte](64)(1)).get
    m.free(a)
    val b = m.fill(Array.fill[Byte](64)(2)).get
    a.valid(0, a.length) shouldBe false
    b.valid(0, b.length) shouldBe true
    m.stats.used shouldBe 64

  test("a freed block is invalid even before its slots are reused"):
    val m = SlotMemory(128, 64)
    val a = m.fill(new Array[Byte](64)).get
    a.valid(0, 64) shouldBe true
    m.free(a)
    a.valid(0, 64) shouldBe false

  test("free is idempotent"):
    val m = SlotMemory(128, 64)
    val a = m.fill(Array.fill[Byte](64)(1)).get
    m.free(a)
    m.free(a)
    m.stats.used shouldBe 0
    val b = m.fill(Array.fill[Byte](64)(2)).get
    val c = m.fill(Array.fill[Byte](64)(3)).get
    val bb, cc = new Array[Byte](64)
    b.copyTo(0, bb, 0, 64)
    c.copyTo(0, cc, 0, 64)
    bb.toSet shouldBe Set[Byte](2)
    cc.toSet shouldBe Set[Byte](3)
    m.fill(new Array[Byte](1)) shouldBe None

  test("a block larger than capacity is not stored"):
    val m = SlotMemory(128, 64)
    m.fill(new Array[Byte](129)) shouldBe None
    m.stats.allocated shouldBe 0

  test("a slab allocation failure is no room, and growth pauses for 60 s"):
    var clock = 0L
    var calls = 0
    val m = SlotMemory(
      1 << 20, 64,
      n => { calls += 1; if calls == 1 then throw new OutOfMemoryError("test") else Arena.ofAuto().allocate(n, 8) },
      () => clock
    )
    m.fill(new Array[Byte](10)) shouldBe None
    calls shouldBe 1
    clock = 59L * 1000000000L
    m.fill(new Array[Byte](10)) shouldBe None
    calls shouldBe 1
    clock = 61L * 1000000000L
    m.fill(new Array[Byte](10)).isDefined shouldBe true
    calls shouldBe 2

  test("a negative maxBytes, or more slots than an Int counts, is rejected with a clear message"):
    the[IllegalArgumentException] thrownBy SlotMemory(-1, 64) should have message "requirement failed: maxBytes -1 is negative"
    (the[IllegalArgumentException] thrownBy SlotMemory(Long.MaxValue, 64)).getMessage should include ("use a larger slotSize")
