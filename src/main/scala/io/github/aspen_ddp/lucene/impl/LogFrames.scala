package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.lucene.LogPosition

import java.io.{ByteArrayOutputStream, IOException}
import java.nio.ByteBuffer
import java.util.zip.CRC32

/** The result of placing records after a log's end.
  *
  * @param positions   the position of each record, in order
  * @param tail        bytes to append to the segment at the old end (empty when that segment did not exist)
  * @param newSegments segments to create, ascending, each a segment header followed by bytes
  * @param end         the position after the last byte written
  */
final case class Layout(positions: Seq[LogPosition], tail: Array[Byte],
                        newSegments: Seq[(Long, Array[Byte])], end: LogPosition)

/** Pure layout and decoding of record frames: `length (u32) | crc32 of payload (u32) | payload`, big-endian. A payload
  * that does not fit continues right after the next segment's header; a frame header is never split across segments
  */
object LogFrames:
  val FrameHeaderBytes = 8

  /** A segment's first bytes: u32 length of the header record, then LogSegmentHeader.toArray */
  def segmentHeader(h: LogSegmentHeader): Array[Byte] =
    val body = h.toArray
    ByteBuffer.allocate(4 + body.length).putInt(body.length).put(body).array()

  private def crcOf(payload: Array[Byte], off: Int, len: Int): Int =
    val c = new CRC32
    c.update(payload, off, len)
    c.getValue.toInt

  def layout(records: Seq[Array[Byte]], end: LogPosition, endIsInSegment: Boolean, segmentSize: Int,
             historyId: String): Layout =
    val maxHeader = segmentHeader(LogSegmentHeader(historyId, Long.MaxValue)).length
    require(segmentSize > maxHeader + FrameHeaderBytes, s"segmentSize $segmentSize is too small")
    require(!endIsInSegment || (end.offset >= 0 && end.offset <= segmentSize), s"end $end is outside its segment")

    val tail = new ByteArrayOutputStream()
    val created = Vector.newBuilder[(Long, ByteArrayOutputStream)]
    var segNo = end.segment
    var out: ByteArrayOutputStream = tail
    var size = end.offset

    def startSegment(n: Long): Unit =
      val hdr = segmentHeader(LogSegmentHeader(historyId, n))
      val s = new ByteArrayOutputStream()
      s.write(hdr)
      created += ((n, s))
      segNo = n
      out = s
      size = hdr.length

    if !endIsInSegment then
      startSegment(end.segment)

    val positions = Vector.newBuilder[LogPosition]
    for rec <- records do
      if segmentSize - size < FrameHeaderBytes then
        startSegment(segNo + 1)
      positions += LogPosition(segNo, size)
      val fh = ByteBuffer.allocate(FrameHeaderBytes).putInt(rec.length).putInt(crcOf(rec, 0, rec.length)).array()
      out.write(fh)
      size += FrameHeaderBytes
      var done = 0
      while done < rec.length do
        if size == segmentSize then
          startSegment(segNo + 1)
        val n = math.min(rec.length - done, segmentSize - size)
        out.write(rec, done, n)
        done += n
        size += n

    Layout(positions.result(), tail.toByteArray, created.result().map((n, s) => (n, s.toByteArray)),
      LogPosition(segNo, size))

  def decode(from: LogPosition, segments: Seq[(Long, Array[Byte])]): Iterator[(LogPosition, Array[Byte])] =
    val segs = segments.toVector
    var idx = 0 // index of the current segment in segs
    var pos = 0 // offset in the current segment
    var started = false
    var historyId: String = null

    /** Moves to segment `i`, validating it, and returns the offset just after its header */
    def enter(i: Int): Int =
      val (n, bytes) = segs(i)
      if i > 0 && n != segs(i - 1)._1 + 1 then
        throw new IOException(s"log segments are not contiguous: ${segs(i - 1)._1} then $n")
      if bytes.length < 4 then
        throw new IOException(s"log segment $n is shorter than its header length")
      val hlen = ByteBuffer.wrap(bytes, 0, 4).getInt
      if hlen < 0 || hlen > bytes.length - 4 then
        throw new IOException(s"log segment $n has a truncated header")
      val h =
        try LogSegmentHeader.fromArray(java.util.Arrays.copyOfRange(bytes, 4, 4 + hlen))
        catch
          case e: IOException => throw e
          case e: Exception => throw new IOException(s"log segment $n has an unreadable header", e)
      if h.segment != n then
        throw new IOException(s"log segment $n holds the header of segment ${h.segment}")
      if historyId == null then historyId = h.historyId
      else if h.historyId != historyId then
        throw new IOException(s"log segment $n is of history ${h.historyId}, not $historyId")
      idx = i
      4 + hlen

    def next(): Option[(LogPosition, Array[Byte])] =
      if !started then
        started = true
        if segs.isEmpty then
          return None
        val i = segs.indexWhere(_._1 >= from.segment)
        if i < 0 then
          return None
        if segs(i)._1 != from.segment then
          throw new IOException(s"log segment ${from.segment} is missing, the first one is ${segs(i)._1}")
        // validate the first segment's history against segs.head's
        if i > 0 then
          enter(0)
        val hdrEnd = enter(i)
        pos = math.max(from.offset, hdrEnd)
      else if segs.isEmpty then
        return None

      if segs(idx)._2.length - pos < FrameHeaderBytes then
        if idx + 1 >= segs.length then
          return None
        pos = enter(idx + 1)
        if segs(idx)._2.length - pos < FrameHeaderBytes then
          throw new IOException(s"log segment ${segs(idx)._1} has no room for a frame")

      val start = LogPosition(segs(idx)._1, pos)
      val bb = ByteBuffer.wrap(segs(idx)._2, pos, FrameHeaderBytes)
      val lenL = bb.getInt.toLong & 0xFFFFFFFFL
      val crc = bb.getInt
      if lenL > Int.MaxValue then
        throw new IOException(s"log frame at $start has an impossible length $lenL")
      val len = lenL.toInt
      pos += FrameHeaderBytes
      // a corrupted length must not reach the allocation: the segments must hold that many bytes
      var available = (segs(idx)._2.length - pos).toLong
      var j = idx + 1
      while j < segs.length && available < len do
        val b = segs(j)._2
        val hl = if b.length >= 4 then ByteBuffer.wrap(b, 0, 4).getInt else b.length
        available += math.max(0, b.length - 4 - math.max(0, hl))
        j += 1
      if available < len then
        throw new IOException(s"log frame at $start runs past the last segment")
      val payload = new Array[Byte](len)
      var done = 0
      while done < len do
        val seg = segs(idx)._2
        if pos >= seg.length then
          if idx + 1 >= segs.length then
            throw new IOException(s"log frame at $start runs past the last segment")
          pos = enter(idx + 1)
        val n = math.min(len - done, segs(idx)._2.length - pos)
        if n <= 0 then
          throw new IOException(s"log frame at $start runs past the last segment")
        System.arraycopy(segs(idx)._2, pos, payload, done, n)
        done += n
        pos += n
      if crcOf(payload, 0, len) != crc then
        throw new IOException(s"log frame at $start fails its checksum")
      Some((start, payload))

    Iterator.continually(next()).takeWhile(_.isDefined).map(_.get)
