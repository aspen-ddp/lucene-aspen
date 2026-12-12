package io.github.aspen_ddp.lucene

/** A place in a log: a segment number and an offset counted from that segment object's first byte, header included.
  * A position whose offset is inside a segment's header means the first frame of that segment
  */
final case class LogPosition(segment: Long, offset: Int)

object LogPosition:
  val Zero: LogPosition = LogPosition(0, 0)

  given Ordering[LogPosition] = Ordering.by(p => (p.segment, p.offset))
