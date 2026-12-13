package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.lucene.LogPosition
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.io.IOException
import scala.collection.mutable
import scala.util.Random

class LogFramesSuite extends AnyFunSuite with Matchers:
  private val history = "history-1"

  /** An in-memory log: applies successive layouts as AspenLog's transactions would */
  private class MemLog(val segmentSize: Int, val historyId: String = history):
    val segs = mutable.TreeMap[Long, Array[Byte]]()
    var end: LogPosition = LogPosition.Zero

    def append(records: Seq[Array[Byte]]): Seq[LogPosition] =
      val l = LogFrames.layout(records, end, segs.contains(end.segment), segmentSize, historyId)
      if segs.contains(end.segment) then
        segs(end.segment) = segs(end.segment) ++ l.tail
      else
        l.tail shouldBe empty
      l.newSegments.foreach((n, b) => segs(n) = b)
      l.newSegments.foreach(_._2.length should be <= segmentSize)
      segs.values.foreach(_.length should be <= segmentSize)
      end = l.end
      l.positions

    def decoded(from: LogPosition = LogPosition.Zero): Seq[(LogPosition, Array[Byte])] =
      LogFrames.decode(from, historyId, segs.iterator).toSeq

  private def bytes(r: Random, n: Int): Array[Byte] =
    val a = new Array[Byte](n)
    r.nextBytes(a)
    a

  test("records round-trip in order across many segments, with their positions"):
    val r = new Random(42)
    val log = new MemLog(1024)
    val records = Seq.fill(500)(bytes(r, r.nextInt(701)))
    val positions = mutable.ArrayBuffer[LogPosition]()
    var rest = records
    while rest.nonEmpty do
      val (batch, others) = rest.splitAt(1 + r.nextInt(20))
      positions ++= log.append(batch)
      rest = others
    log.segs.size should be > 100
    val decoded = log.decoded()
    decoded.map(_._2.toSeq) shouldBe records.map(_.toSeq)
    decoded.map(_._1) shouldBe positions.toSeq

  test("a record larger than several segments spans them and decodes whole"):
    val r = new Random(1)
    val log = new MemLog(512)
    val big = bytes(r, 5000)
    val pos = log.append(Seq(big))
    pos shouldBe Seq(LogPosition(0, LogFrames.segmentHeader(LogSegmentHeader(history, 0)).length))
    log.segs.size should be >= 10
    val decoded = log.decoded()
    decoded.size shouldBe 1
    decoded.head._1 shouldBe pos.head
    decoded.head._2.toSeq shouldBe big.toSeq

  test("a frame header is never split"):
    for room <- 1 to 7 do
      val r = new Random(room)
      val log = new MemLog(256)
      val hdr = LogFrames.segmentHeader(LogSegmentHeader(history, 0)).length
      // frame of 8 + n bytes leaves `room` bytes in segment 0
      val n = 256 - hdr - LogFrames.FrameHeaderBytes - room
      val a = bytes(r, n)
      val b = bytes(r, 10)
      log.append(Seq(a)) shouldBe Seq(LogPosition(0, hdr))
      log.end shouldBe LogPosition(0, 256 - room)
      log.segs(0).length shouldBe 256 - room
      val pb = log.append(Seq(b))
      val hdr1 = LogFrames.segmentHeader(LogSegmentHeader(history, 1)).length
      pb shouldBe Seq(LogPosition(1, hdr1))
      val decoded = log.decoded()
      decoded.map(_._1) shouldBe Seq(LogPosition(0, hdr), LogPosition(1, hdr1))
      decoded.map(_._2.toSeq) shouldBe Seq(a.toSeq, b.toSeq)
      // a position in the short segment's unused tail means the next segment's first frame
      log.decoded(LogPosition(0, 256 - room)).map(_._1) shouldBe Seq(LogPosition(1, hdr1))

  test("a record exactly filling a segment"):
    val r = new Random(7)
    val log = new MemLog(256)
    val hdr = LogFrames.segmentHeader(LogSegmentHeader(history, 0)).length
    val a = bytes(r, 256 - hdr - LogFrames.FrameHeaderBytes)
    val b = bytes(r, 20)
    log.append(Seq(a)) shouldBe Seq(LogPosition(0, hdr))
    log.end shouldBe LogPosition(0, 256)
    val hdr1 = LogFrames.segmentHeader(LogSegmentHeader(history, 1)).length
    log.append(Seq(b)) shouldBe Seq(LogPosition(1, hdr1))
    val decoded = log.decoded()
    decoded.map(_._1) shouldBe Seq(LogPosition(0, hdr), LogPosition(1, hdr1))
    decoded.map(_._2.toSeq) shouldBe Seq(a.toSeq, b.toSeq)

  test("a corrupted payload byte fails IOException"):
    val r = new Random(3)
    val log = new MemLog(1024)
    log.append(Seq(bytes(r, 100), bytes(r, 100)))
    val seg = log.segs(0).clone()
    seg(seg.length - 5) = (seg(seg.length - 5) ^ 0x01).toByte
    log.segs(0) = seg
    an[IOException] should be thrownBy log.decoded()

  test("decode from a record's position returns that record first"):
    val r = new Random(5)
    val log = new MemLog(300)
    val records = Seq.fill(40)(bytes(r, r.nextInt(200)))
    val positions = log.append(records)
    for i <- Seq(0, 1, 17, 39) do
      val decoded = log.decoded(positions(i))
      decoded.map(_._1) shouldBe positions.drop(i)
      decoded.map(_._2.toSeq) shouldBe records.drop(i).map(_.toSeq)
    // a position inside the header means the segment's first frame
    log.decoded(LogPosition(0, 1)).map(_._1) shouldBe positions

  test("a segment of another history fails IOException"):
    val r = new Random(9)
    val a = new MemLog(256)
    a.append(Seq(bytes(r, 600)))
    val other = new MemLog(256, "other-history")
    other.append(Seq(bytes(r, 600)))
    a.segs.size should be >= 3
    a.segs(1) = other.segs(1)
    an[IOException] should be thrownBy a.decoded()

  test("segments all of another history than the one expected fail IOException, the first included"):
    val r = new Random(10)
    val other = new MemLog(256, "other-history")
    other.append(Seq(bytes(r, 600)))
    an[IOException] should be thrownBy LogFrames.decode(LogPosition.Zero, history, other.segs.iterator).toSeq
    // Even a read starting past the first segment checks each header it enters
    an[IOException] should be thrownBy LogFrames.decode(LogPosition(2, 0), history, other.segs.iterator).toSeq

  test("a gap in segment numbers fails IOException"):
    val r = new Random(11)
    val log = new MemLog(256)
    log.append(Seq(bytes(r, 800)))
    log.segs.remove(1)
    an[IOException] should be thrownBy log.decoded()

  test("a frame running past the last segment fails IOException"):
    val r = new Random(13)
    val log = new MemLog(256)
    log.append(Seq(bytes(r, 800)))
    log.segs.remove(log.segs.lastKey)
    an[IOException] should be thrownBy log.decoded()

  test("a corrupted frame length fails IOException without a huge allocation"):
    for len <- Seq(0x7FFFFFFF, 0xFFFFFFFF, 5 * 1024 * 1024) do
      val log = new MemLog(1024)
      val pos = log.append(Seq(new Array[Byte](50)))
      val seg = log.segs(0).clone()
      java.nio.ByteBuffer.wrap(seg, pos.head.offset, 4).putInt(len)
      log.segs(0) = seg
      an[IOException] should be thrownBy log.decoded()

  test("an empty payload round-trips"):
    val log = new MemLog(256)
    val positions = log.append(Seq(Array.emptyByteArray, Array[Byte](1), Array.emptyByteArray))
    val decoded = log.decoded()
    decoded.map(_._1) shouldBe positions
    decoded.map(_._2.toSeq) shouldBe Seq(Seq(), Seq[Byte](1), Seq())

  test("decode pulls a segment only when it reaches it"):
    val r = new Random(17)
    val log = new MemLog(256)
    val positions = log.append(Seq.fill(200)(bytes(r, 100)))
    log.segs.size should be > 50
    var pulled = 0
    val counted = log.segs.iterator.map: s =>
      pulled += 1
      s
    val it = LogFrames.decode(LogPosition.Zero, history, counted)
    it.next()._1 shouldBe positions.head
    pulled should be <= 2
    it.drop(99).next()._1 shouldBe positions(100)
    pulled should be <= log.segs.size / 2 + 2
    it.size shouldBe 99
    pulled shouldBe log.segs.size

  test("decoding an empty log yields nothing"):
    LogFrames.decode(LogPosition.Zero, history, Iterator.empty).toSeq shouldBe empty

  /** The first frame each segment's header records: `None` for none, as `first_frame` 0 means */
  private def firstFrames(log: MemLog): Map[Long, Option[Int]] =
    log.segs.toMap.map((n, b) => n -> LogFrames.readHeader(n, b)._1.firstFrame.get).map((n, f) => n -> Option.when(f != 0)(f))

  test("each segment header records the first frame starting in it, across many random layouts"):
    val r = new Random(23)
    val log = new MemLog(512)
    var rest = Seq.fill(400)(bytes(r, r.nextInt(1500)))
    while rest.nonEmpty do
      val (batch, others) = rest.splitAt(1 + r.nextInt(10))
      log.append(batch)
      rest = others
    val decoded = log.decoded().map(_._1)
    firstFrames(log).foreach: (n, recorded) =>
      decoded.find(_.segment == n) match
        case Some(first) => recorded shouldBe Some(first.offset)
        // The end's segment may record where the next frame will start, at its end
        case None => recorded.foreach(f => (n, f) shouldBe (log.end.segment, log.end.offset))
    firstFrames(log).values.count(_.isEmpty) should be > 10

  test("first_frame: a continuation ending exactly at the segment's end leaves 0"):
    val r = new Random(29)
    val log = new MemLog(256)
    val hdr0 = LogFrames.segmentHeader(LogSegmentHeader(history, 0)).length
    val hdr1 = LogFrames.segmentHeader(LogSegmentHeader(history, 1)).length
    log.append(Seq(bytes(r, (256 - hdr0 - LogFrames.FrameHeaderBytes) + (256 - hdr1))))
    log.end shouldBe LogPosition(1, 256)
    firstFrames(log) shouldBe Map(0L -> Some(hdr0), 1L -> None)
    // The next record starts the next segment, right after its header
    val hdr2 = LogFrames.segmentHeader(LogSegmentHeader(history, 2)).length
    log.append(Seq(bytes(r, 10))) shouldBe Seq(LogPosition(2, hdr2))
    firstFrames(log)(2L) shouldBe Some(hdr2)

  test("first_frame: fewer than 8 bytes left after a continuation leaves 0; 8 bytes record the next frame"):
    val hdr0 = LogFrames.segmentHeader(LogSegmentHeader(history, 0)).length
    val hdr1 = LogFrames.segmentHeader(LogSegmentHeader(history, 1)).length
    for room <- 0 to LogFrames.FrameHeaderBytes do
      val r = new Random(room)
      val log = new MemLog(256)
      val continued = 256 - hdr1 - room
      log.append(Seq(bytes(r, (256 - hdr0 - LogFrames.FrameHeaderBytes) + continued), bytes(r, 0)))
      val expected = Option.when(room >= LogFrames.FrameHeaderBytes)(hdr1 + continued)
      firstFrames(log)(1L) shouldBe expected
      log.decoded().map(_._1).find(_.segment == 1).map(_.offset) shouldBe expected

  test("first_frame: a continuation that leaves room records where the next batch's frame will start"):
    val r = new Random(31)
    val log = new MemLog(256)
    val hdr1 = LogFrames.segmentHeader(LogSegmentHeader(history, 1)).length
    log.append(Seq(bytes(r, 300)))
    val recorded = firstFrames(log)(1L)
    recorded shouldBe Some(log.end.offset)
    log.append(Seq(bytes(r, 10))) shouldBe Seq(LogPosition(1, recorded.get))
    recorded.get should be > hdr1

  test("first_frame: a segment a batch starts for a frame records the offset right after its header"):
    val r = new Random(37)
    val log = new MemLog(256)
    val hdr0 = LogFrames.segmentHeader(LogSegmentHeader(history, 0)).length
    // The log's first segment
    log.append(Seq(bytes(r, 10)))
    firstFrames(log) shouldBe Map(0L -> Some(hdr0))
    // A frame that does not fit the room left starts segment 1
    log.append(Seq(bytes(r, 256 - log.end.offset - LogFrames.FrameHeaderBytes - 3)))
    log.append(Seq(bytes(r, 10)))
    val hdr1 = LogFrames.segmentHeader(LogSegmentHeader(history, 1)).length
    firstFrames(log)(1L) shouldBe Some(hdr1)

  test("a version-1 segment header records no first frame and still decodes"):
    val r = new Random(41)
    val log = new MemLog(256)
    val record = bytes(r, 20)
    log.append(Seq(record))
    val (h, after) = LogFrames.readHeader(0, log.segs(0))
    val v1 = LogFrames.segmentHeader(h.copy(firstFrame = None))
    log.segs(0) = v1 ++ log.segs(0).drop(after)
    LogFrames.readHeader(0, log.segs(0))._1.firstFrame shouldBe None
    log.decoded().map(_._2.toSeq) shouldBe Seq(record.toSeq)
