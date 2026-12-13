package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.lucene.{LogCursor, LogPosition}

import java.io.IOException
import scala.concurrent.duration.FiniteDuration

/** Settled reads of the records of the log `store.name`, of history `historyId`, up to a given end: what `AspenLog` and
  * `AspenLogReader` share. Each segment is read only when decoding reaches it, so at most the segments one record spans
  * are held at once. Reads block, bounded by `ioTimeout` × 2 per Aspen read, and fail `IOException`
  */
final class LogStream(store: LogStore, historyId: String, ioTimeout: FiniteDuration):
  private val name = store.name

  /** A cursor over the records from `from` up to `upTo`; it lists the segments on first use */
  def cursor(from: LogPosition, upTo: LogPosition): LogCursor = new SegmentCursor(from, upTo)

  /** The record at `position`, which the caller has checked is before `upTo` */
  def readAt(position: LogPosition, upTo: LogPosition): Array[Byte] =
    streamed(position, upTo).nextOption() match
      case Some((_, record)) => record
      case None => throw new IOException(s"Log $name has no complete record at $position")

  /** The records from `from` up to `upTo`. A non-empty range always holds its end's segment: a listing without it means
    * the range was freed after `upTo` was read (a trim or a new history), which fails `IOException` rather than reading
    * as empty
    */
  private def streamed(from: LogPosition, upTo: LogPosition): Iterator[(LogPosition, Array[Byte])] =
    if Ordering[LogPosition].gteq(from, upTo) then Iterator.empty
    else
      val listed = Blocking.await(store.segments(from.segment, upTo.segment, store.settled()), ioTimeout * 2,
        s"listing segments of log $name")
      if !listed.lastOption.exists(_.number == upTo.segment) then
        throw new IOException(s"Log $name no longer holds segment ${upTo.segment}, the end's: the records from $from " +
          s"to $upTo were freed")
      LogFrames.decode(from, historyId, listed.iterator.map(s => load(s, upTo)))

  /** A segment's bytes, cut at `upTo` if it is the end's segment */
  private def load(segment: LogSegment, upTo: LogPosition): (Long, Array[Byte]) =
    val bytes = Blocking.await(store.readSegment(segment.pointer, store.settled()), ioTimeout * 2,
      s"reading segment ${segment.number} of log $name")
    val cut =
      if segment.number == upTo.segment && bytes.length > upTo.offset then java.util.Arrays.copyOf(bytes, upTo.offset)
      else bytes
    (segment.number, cut)

  private final class SegmentCursor(from: LogPosition, upTo: LogPosition) extends LogCursor:
    private lazy val records: Iterator[(LogPosition, Array[Byte])] = streamed(from, upTo)
    private var closed = false

    override def hasNext: Boolean = !closed && records.hasNext

    override def next(): (LogPosition, Array[Byte]) =
      if closed then throw new NoSuchElementException(s"Cursor over log $name is closed")
      records.next()

    override def close(): Unit = closed = true
