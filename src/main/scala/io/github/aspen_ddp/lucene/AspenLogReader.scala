package io.github.aspen_ddp.lucene

import io.github.aspen_ddp.lucene.impl.{Blocking, Keys, LogFrames, LogState, LogStore, LogStream}

import java.io.IOException
import scala.concurrent.{ExecutionContext, Future}

/** A read-only view of the log `name` of a directory's index, as of `AspenLogReader.open`: its history, `start`, `end`
  * and the records between them. It needs no `write.lock`, takes no fence and never writes, so it works on any
  * directory, a writer's or a reader's (remote or mirror mode), and while another instance writes the log.
  *
  * Reads are settled, so the view holds every batch committed before `open`; records appended after it are not seen.
  * Records are read only when asked for: a writer that trims or starts a new history after `open` can free segments
  * the view still covers, and a read reaching one fails `IOException`; reads never return another history's records.
  * Reads block, bounded by the directory's `ioTimeout`, and fail `IOException`. See "Durable operation log" in
  * docs/Design.md
  */
final class AspenLogReader private (val name: String, val historyId: String, val start: LogPosition,
                                    val end: LogPosition, store: LogStore, ioTimeout: scala.concurrent.duration.FiniteDuration):
  private val reading = new LogStream(store, historyId, ioTimeout)

  /** The records at or after `from` (from `start`, if `from` is before it), in order, up to `end` */
  def read(from: LogPosition): LogCursor = reading.cursor(Ordering[LogPosition].max(from, start), end)

  /** The record at `position`. `IllegalArgumentException` if it is outside [`start`, `end`) */
  def readAt(position: LogPosition): Array[Byte] =
    require(Ordering[LogPosition].gteq(position, start) && Ordering[LogPosition].lt(position, end),
      s"Position $position is outside log $name's records [$start, $end)")
    reading.readAt(position, end)

  /** The position of the first record that starts in `segment` within [`start`, `end`), `None` if none does (a record
    * covers the segment, the segment is outside the view, or its first frame is not appended yet). Reads only the
    * segment's header, which records where its first frame starts; so the tail of a log is found by reading from the
    * last segment for which this is defined. `IOException` if the segment is missing, or its header is of another
    * history or of a version that does not record its first frame
    */
  def firstRecordIn(segment: Long): Option[LogPosition] =
    if segment < start.segment || segment > end.segment || !Ordering[LogPosition].lt(start, end) then None
    else
      val listed = Blocking.await(store.segments(segment, segment, store.settled()), ioTimeout * 2,
        s"looking up segment $segment of log $name")
      val pointer = listed.headOption.getOrElse(throw new IOException(s"Log $name has no segment $segment"))
      val bytes = Blocking.await(store.readSegmentHeader(pointer.pointer, store.settled()), ioTimeout * 2,
        s"reading the header of segment $segment of log $name")
      val (header, _) = LogFrames.readHeader(segment, bytes)
      if header.segment != segment || header.historyId != historyId then
        throw new IOException(s"Segment $segment of log $name holds the header of segment ${header.segment} of " +
          s"history ${header.historyId}, not $historyId")
      header.firstFrame match
        case None =>
          throw new IOException(s"Segment $segment of log $name has a version-1 header, which does not record its " +
            "first frame")
        case Some(0) => None
        case Some(offset) =>
          // In the start's segment, frames before the start are trimmed
          val first = Ordering[LogPosition].max(LogPosition(segment, offset), start)
          Option.when(Ordering[LogPosition].lt(first, end))(first)

  override def toString: String = s"AspenLogReader($name, $historyId, [$start, $end))"

object AspenLogReader:
  /** The log `name` of `directory`'s index as it stands now, `None` if the index has no log `name`. Needs no
    * `write.lock`; works on writer- and reader-mode directories. Blocks for up to the directory's `ioTimeout` × 4, and
    * fails `IOException`
    */
  def open(directory: AspenDirectory, name: String): Option[AspenLogReader] =
    Keys.requireLogName(name)
    given ExecutionContext = directory.executionContext
    val ioTimeout = directory.options.ioTimeout
    val store = new LogStore(directory.index, name, directory.options)
    val deadline = ioTimeout.fromNow

    // The state, then the end as the bind reads it, then the state again: a writer that trimmed or started a new
    // history meanwhile makes it start over, so start, end and history are of one moment
    def attempt(): Future[Option[(LogState, LogPosition)]] =
      store.readStateIfAny().flatMap:
        case None => Future.successful(None)
        case Some(state) =>
          store.lastSegment(state.start.segment).flatMap: last =>
            val end = last match
              case Some((segment, position)) => LogPosition(segment.number, position.length)
              case None => LogPosition(state.start.segment max 0, 0)
            store.readStateIfAny().flatMap:
              case Some(again) if again == state => Future.successful(Some((state, end)))
              case _ if deadline.isOverdue() =>
                Future.failed(new IOException(s"Log $name kept changing for $ioTimeout while being opened"))
              case _ => attempt()

    Blocking.await(attempt(), ioTimeout * 4, s"opening a reader of log $name").map: (state, end) =>
      new AspenLogReader(name, state.historyId, state.start, end, store, ioTimeout)
