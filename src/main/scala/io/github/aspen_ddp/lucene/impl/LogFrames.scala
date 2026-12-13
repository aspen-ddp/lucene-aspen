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
  * that does not fit continues right after the next segment's header; a frame header is never split across segments.
  * Each segment's header records the offset of the first frame that starts in it (`LogSegmentHeader.firstFrame`)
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

  /** The length of segment `segment`'s header (as `segmentHeader` writes it) in a log of `historyId`, whatever its
    * `firstFrame`: the field is fixed-width and always present
    */
  def segmentHeaderLength(historyId: String, segment: Long): Int =
    segmentHeader(LogSegmentHeader(historyId, segment, Some(0))).length

  /** Whether a segment of `segmentSize` bytes has room, after a header of `historyId`, for a frame header and a byte */
  def fitsSegment(historyId: String, segmentSize: Int): Boolean =
    segmentSize > segmentHeaderLength(historyId, Long.MaxValue) + FrameHeaderBytes

  /** The header at the start of segment `n`'s `bytes` (which may be only the header) and the offset just after it.
    * `IOException` if the bytes are too short for it or it is unreadable; its history and number are not checked
    */
  def readHeader(n: Long, bytes: Array[Byte]): (LogSegmentHeader, Int) =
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
    (h, 4 + hlen)

  def layout(records: Seq[Array[Byte]], end: LogPosition, endIsInSegment: Boolean, segmentSize: Int,
             historyId: String): Layout =
    require(fitsSegment(historyId, segmentSize), s"segmentSize $segmentSize is too small")
    require(!endIsInSegment || (end.offset >= 0 && end.offset <= segmentSize), s"end $end is outside its segment")

    val tail = new ByteArrayOutputStream()
    val created = Vector.newBuilder[(Long, ByteArrayOutputStream)]
    var segNo = end.segment
    var out: ByteArrayOutputStream = tail
    var size = end.offset

    /** Starts segment `n`, `continuing` bytes of a record's payload still to write into it (0 when a frame starts it).
      * The header's length does not depend on `firstFrame`'s value
      */
    def startSegment(n: Long, continuing: Int): Unit =
      val headerBytes = segmentHeaderLength(historyId, n)
      val after = headerBytes.toLong + continuing
      // No frame starts here if the continuation reaches the end, or leaves no room for a frame header
      val firstFrame = if segmentSize - after < FrameHeaderBytes then 0 else after.toInt
      val hdr = segmentHeader(LogSegmentHeader(historyId, n, Some(firstFrame)))
      val s = new ByteArrayOutputStream()
      s.write(hdr)
      created += ((n, s))
      segNo = n
      out = s
      size = hdr.length

    if !endIsInSegment then
      startSegment(end.segment, 0)

    val positions = Vector.newBuilder[LogPosition]
    for rec <- records do
      if segmentSize - size < FrameHeaderBytes then
        startSegment(segNo + 1, 0)
      positions += LogPosition(segNo, size)
      val fh = ByteBuffer.allocate(FrameHeaderBytes).putInt(rec.length).putInt(crcOf(rec, 0, rec.length)).array()
      out.write(fh)
      size += FrameHeaderBytes
      var done = 0
      while done < rec.length do
        if size == segmentSize then
          startSegment(segNo + 1, rec.length - done)
        val n = math.min(rec.length - done, segmentSize - size)
        out.write(rec, done, n)
        done += n
        size += n

    Layout(positions.result(), tail.toByteArray, created.result().map((n, s) => (n, s.toByteArray)),
      LogPosition(segNo, size))

  /** The records at or after `from`, decoding `segments` (ascending, contiguous, from `from.segment` or before) as it
    * goes: a segment is pulled from `segments` only when the walk reaches it, or when the frame being read continues
    * into it, so at most the segments one record spans are held at once. Fails `IOException` on consumption for a gap,
    * a segment whose header is not of `historyId`, a frame running past the last segment or a checksum mismatch.
    * Yields nothing if `segments` ends before `from.segment`
    */
  def decode(from: LogPosition, historyId: String,
             segments: Iterator[(Long, Array[Byte])]): Iterator[(LogPosition, Array[Byte])] =
    // Segments pulled to check that a frame's bytes are there, not entered yet
    val ahead = scala.collection.mutable.Queue.empty[(Long, Array[Byte])]
    var curNo = -1L
    var cur: Array[Byte] = null // the current segment, null before the first is entered
    var pos = 0 // offset in the current segment
    var started = false

    def pull(): Option[(Long, Array[Byte])] =
      if ahead.nonEmpty then Some(ahead.dequeue())
      else if segments.hasNext then Some(segments.next())
      else None

    /** The payload bytes a segment holds after its header, for the check that a frame's bytes are there */
    def payloadBytes(b: Array[Byte]): Long =
      val hl = if b.length >= 4 then ByteBuffer.wrap(b, 0, 4).getInt else b.length
      math.max(0, b.length - 4 - math.max(0, hl)).toLong

    /** Makes `seg` the current segment, validating it, and returns the offset just after its header */
    def enter(seg: (Long, Array[Byte])): Int =
      val (n, bytes) = seg
      if cur != null && n != curNo + 1 then
        throw new IOException(s"log segments are not contiguous: $curNo then $n")
      val (h, after) = readHeader(n, bytes)
      if h.segment != n then
        throw new IOException(s"log segment $n holds the header of segment ${h.segment}")
      if h.historyId != historyId then
        throw new IOException(s"log segment $n is of history ${h.historyId}, not $historyId")
      curNo = n
      cur = bytes
      after

    def next(): Option[(LogPosition, Array[Byte])] =
      if !started then
        started = true
        // Segments before from's are entered only to validate them
        var hdrEnd = -1
        while hdrEnd < 0 do
          pull() match
            case None => return None
            case Some(seg) =>
              if seg._1 > from.segment then
                throw new IOException(s"log segment ${from.segment} is missing, the first one is ${seg._1}")
              val e = enter(seg)
              if seg._1 == from.segment then hdrEnd = e
        pos = math.max(from.offset, hdrEnd)
      else if cur == null then
        return None

      if cur.length - pos < FrameHeaderBytes then
        pull() match
          case None => return None
          case Some(seg) =>
            pos = enter(seg)
            if cur.length - pos < FrameHeaderBytes then
              throw new IOException(s"log segment $curNo has no room for a frame")

      val start = LogPosition(curNo, pos)
      val bb = ByteBuffer.wrap(cur, pos, FrameHeaderBytes)
      val lenL = bb.getInt.toLong & 0xFFFFFFFFL
      val crc = bb.getInt
      if lenL > Int.MaxValue then
        throw new IOException(s"log frame at $start has an impossible length $lenL")
      val len = lenL.toInt
      pos += FrameHeaderBytes
      // a corrupted length must not reach the allocation: the segments must hold that many bytes
      var available = (cur.length - pos).toLong
      val pulled = ahead.iterator
      while pulled.hasNext && available < len do
        available += payloadBytes(pulled.next()._2)
      while available < len && segments.hasNext do
        val seg = segments.next()
        ahead.enqueue(seg)
        available += payloadBytes(seg._2)
      if available < len then
        throw new IOException(s"log frame at $start runs past the last segment")
      val payload = new Array[Byte](len)
      var done = 0
      while done < len do
        if pos >= cur.length then
          pull() match
            case None => throw new IOException(s"log frame at $start runs past the last segment")
            case Some(seg) => pos = enter(seg)
        val n = math.min(len - done, cur.length - pos)
        if n <= 0 then
          throw new IOException(s"log frame at $start runs past the last segment")
        System.arraycopy(cur, pos, payload, done, n)
        done += n
        pos += n
      if crcOf(payload, 0, len) != crc then
        throw new IOException(s"log frame at $start fails its checksum")
      Some((start, payload))

    Iterator.continually(next()).takeWhile(_.isDefined).map(_.get)
