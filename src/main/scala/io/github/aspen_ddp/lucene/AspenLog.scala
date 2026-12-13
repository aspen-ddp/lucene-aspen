package io.github.aspen_ddp.lucene

import io.github.aspen_ddp.aspen.client.AppendPosition
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectRevision}
import io.github.aspen_ddp.lucene.impl.{Blocking, FenceHolder, Keys, LogFrames, LogSegment, LogStore}
import scribe.Logging

import java.io.IOException
import scala.collection.mutable
import scala.concurrent.duration.{Duration, FiniteDuration}
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Success}

/** Batching and limits of a log's appends.
  *
  * @param maxBatchBytes  a batch closes once its frames reach this many bytes; a single call larger than that is a
  *                       batch of its own. At most `LogOptions.MaxBytesLimit`
  * @param linger         how long a batch stays open for more appends once the batch before it is done (default: none,
  *                       it is sent at once)
  * @param maxRecordBytes the largest record, and the largest total of the records of one call (which always go into
  *                       one batch, so one Aspen transaction), in payload bytes; a call above it fails
  *                       `IllegalArgumentException` and leaves the log usable. At most `LogOptions.MaxBytesLimit`
  */
final case class LogOptions(maxBatchBytes: Int = 4 * 1024 * 1024, linger: FiniteDuration = Duration.Zero,
                            maxRecordBytes: Int = 16 * 1024 * 1024):
  require(maxBatchBytes > 0, s"maxBatchBytes ($maxBatchBytes) must be positive")
  require(maxBatchBytes <= LogOptions.MaxBytesLimit,
    s"maxBatchBytes ($maxBatchBytes) must be at most ${LogOptions.MaxBytesLimit}")
  require(linger >= Duration.Zero, s"linger ($linger) must not be negative")
  require(maxRecordBytes > 0, s"maxRecordBytes ($maxRecordBytes) must be positive")
  require(maxRecordBytes <= LogOptions.MaxBytesLimit,
    s"maxRecordBytes ($maxRecordBytes) must be at most ${LogOptions.MaxBytesLimit}")

object LogOptions:
  /** The bound on `maxBatchBytes` and `maxRecordBytes`. A batch is one Aspen transaction, and an Aspen store silently
    * drops a prepare whose crash-recovery-log bytes exceed what one CRL stream admits per transaction (about 32 MiB at
    * the smallest stream), leaving the batch unknown until `ioTimeout`; this leaves room under that for segment headers
    * and the transaction's own overhead
    */
  val MaxBytesLimit: Int = 24 * 1024 * 1024

/** Records of a log in order, each with its position. Reading may block, and fails `IOException` */
trait LogCursor extends Iterator[(LogPosition, Array[Byte])] with java.io.Closeable

/** The log `name` of the directory's index: an append-only sequence of opaque records, appended only under the
  * directory's `write.lock`. Construction touches nothing in Aspen. The log binds at its first operation, which
  * requires the directory to hold `write.lock` then (else `IllegalStateException`): it creates the log on first use,
  * starts a new, empty history if the log holds another than `historyId` (freeing the old one's records), frees
  * segments a crash left below the start, reads its end, and keeps that lock's fence for its life. Every append is
  * guarded by the fence, so once another writer takes the lock over (or the lock is released) appends fail
  * `WriterFenced`.
  *
  * Appends are batched, one batch in flight; each batch is one Aspen transaction, so a log never holds part of one.
  * An attempt of unknown outcome is recognised by the state it leaves before it is retried. A batch that fails, or whose
  * outcome stays unknown past `ioTimeout`, fails every append in it and every queued one, and breaks the log: every
  * later call fails with the same cause, and the owner opens the log anew. Reads are settled, so a successor writer
  * sees every batch an earlier one committed. Blocking calls wait for the bind for up to `ioTimeout` × 4.
  *
  * One `AspenLog` per name per writer: a second instance of the same name under the same fence would lay batches out
  * over the first's. Open the name again only once the old instance is broken or dropped. The positions of durable
  * records, and segment numbers, are never reused; positions handed out for a batch that failed may be given again by
  * the log opened anew. A record, and the records of one call together, are at most `LogOptions.maxRecordBytes`. See
  * "Design: the core log" in docs/superpowers/specs/2026-12-12-durable-translog-design.md and "Durable operation log"
  * in docs/Design.md
  */
final class AspenLog(directory: AspenDirectory, val name: String, val historyId: String,
                     options: LogOptions = LogOptions()) extends Logging:
  Keys.requireLogName(name)

  private given ExecutionContext = directory.executionContext
  private val index = directory.index
  private val ioTimeout = directory.options.ioTimeout
  private val store = new LogStore(index, name, directory.options)
  private val segmentSize = index.config.chunkSize
  require(LogFrames.fitsSegment(historyId, segmentSize), s"History id of ${historyId.length} characters leaves no " +
    s"room for a record frame in a segment of the index's chunk size ($segmentSize bytes)")

  /** The records of one batch, the positions they were given and the promises of the appends that joined it */
  private final class Batch:
    val records = mutable.ArrayBuffer.empty[Array[Byte]]
    val positions = mutable.ArrayBuffer.empty[LogPosition]
    val joined = mutable.ArrayBuffer.empty[Promise[Unit]]
    var bytes = 0L
    var closed = false

  // Everything below is guarded by `lock`
  private val lock = new Object
  private var binding: Option[Future[Unit]] = None
  /** Numbers the binds started, so that a failed bind clears `binding` only while it is still the current one */
  private var bindsStarted = 0L
  private var bound = false
  private var broken: Option[Throwable] = None
  /** Appends made before the bind completed, joined in call order once it has */
  private val waiting = mutable.ArrayBuffer.empty[(Seq[Array[Byte]], Promise[Seq[LogPosition]])]

  private var fence: FenceHolder = null
  private var startPosition = LogPosition.Zero
  private var stateBytes: Array[Byte] = null
  private var stateRevision: Option[ObjectRevision] = None
  /** After the last durable record; `durableInSegment` when that segment exists */
  private var durableEnd = LogPosition.Zero
  private var durableInSegment = false
  private var lastSegment: Option[DataObjectPointer] = None
  /** The last segment's append position when known: `None` after a batch created it, read before the next append */
  private var appendAt: Option[AppendPosition] = None
  /** After the last record that joined a batch */
  private var laidEnd = LogPosition.Zero
  private var laidInSegment = false

  private val queue = mutable.Queue.empty[Batch]
  private var inFlight = false
  private var lingering = false
  private var committedCount = 0L

  /** Tests: runs once a failed bind has failed its waiting appends, before its own future fails */
  @volatile private[lucene] var afterBindFailed: () => Unit = () => ()

  /** Tests: the batches committed so far */
  private[lucene] def batchesCommitted: Long = lock.synchronized(committedCount)

  // --- binding

  /** The bind, started if it is not under way or done. `IllegalStateException` when it must start and the directory does
    * not hold `write.lock`. A failed bind is started again by the next call
    */
  private def bindFuture(): Future[Unit] = lock.synchronized:
    binding match
      case Some(f) if !f.value.exists(_.isFailure) => f
      case _ =>
        directory.heldWriterFence match
          case None =>
            Future.failed(new IllegalStateException(s"Log $name: ${AspenDirectory.WriteLock} is not held"))
          case Some(holder) =>
            bindsStarted += 1
            val f = bind(holder, bindsStarted)
            binding = Some(f)
            f

  private def bind(holder: FenceHolder, number: Long): Future[Unit] =
    val steps =
      for
        _ <- store.ensureTree(holder)
        (stored, storedRevision) <- store.ensureState(holder, historyId)
        // Another history: start a new, empty one after every segment of the old
        (state, revision) <-
          if stored.historyId == historyId then Future.successful((stored, storedRevision))
          else store.resetHistory(holder, historyId)
        // Segments below the start: the old history's, or left by a crash between a trim's two steps
        _ <- store.freeBelow(holder, state.start.segment)
        last <- store.lastSegment(state.start.segment)
      yield lock.synchronized:
        fence = holder
        startPosition = state.start
        stateBytes = state.toArray
        stateRevision = Some(revision)
        last match
          case Some((segment, position)) =>
            durableEnd = LogPosition(segment.number, position.length)
            durableInSegment = true
            lastSegment = Some(segment.pointer)
            appendAt = Some(position)
          case None =>
            durableEnd = LogPosition(state.start.segment max 0, 0)
            durableInSegment = false
        laidEnd = durableEnd
        laidInSegment = durableInSegment
        bound = true
        // In call order, before any append made from now on
        waiting.foreach: (records, promise) =>
          promise.completeWith(joinLocked(records).map((positions, done) => done.map(_ => positions)).fold(Future.failed, identity))
        waiting.clear()
    // This bind stops being the current one before the waiting appends are taken: a call made from then on, while the
    // bind's own future has not failed yet, starts a fresh bind rather than waiting on this one, which nothing drains
    steps.transform(identity, asReported).recoverWith:
      case e =>
        val failed = lock.synchronized:
          if bindsStarted == number then binding = None
          val w = waiting.toVector
          waiting.clear()
          w
        failed.foreach(_._2.tryFailure(e))
        afterBindFailed()
        Future.failed(e)

  /** Blocks until bound; throws the log's breaking cause once broken */
  private def ensureBound(): Unit =
    lock.synchronized(broken).foreach(e => throw e)
    if !lock.synchronized(bound) then
      try Blocking.await(bindFuture(), ioTimeout * 4, s"binding log $name")
      catch
        // Misuse is reported as itself, not as an IOException
        case e: IOException if e.getCause.isInstanceOf[IllegalStateException] ||
                               e.getCause.isInstanceOf[IllegalArgumentException] => throw e.getCause

  // --- appending

  /** Appends `record`; completes with its position once it is durable. Fails `IllegalArgumentException`, without
    * joining a batch, if `record` exceeds `maxRecordBytes`
    */
  def append(record: Array[Byte]): Future[LogPosition] = append(Seq(record)).map(_.head)

  /** Appends `records`, contiguous and in order, in one batch; completes with their positions once they are durable.
    * Fails `IllegalArgumentException`, without joining a batch, if they exceed `maxRecordBytes`
    */
  def append(records: Seq[Array[Byte]]): Future[Seq[LogPosition]] =
    tooLarge(records) match
      case Some(e) => Future.failed(e)
      case None => appendChecked(records)

  private def appendChecked(records: Seq[Array[Byte]]): Future[Seq[LogPosition]] =
    lock.synchronized:
      broken match
        case Some(e) => Future.failed(e)
        case None if bound =>
          joinLocked(records) match
            case Right((positions, done)) => done.map(_ => positions)
            case Left(e) => Future.failed(e)
        case None =>
          val started = bindFuture()
          started.value match
            case Some(Failure(e)) => Future.failed(e)
            case _ =>
              val promise = Promise[Seq[LogPosition]]()
              waiting += ((records, promise))
              promise.future

  /** Joins `records` to the open batch and returns their positions at once, with a future that completes once they are
    * durable. Blocks for the bind on first use. Throws `IllegalArgumentException`, without joining a batch, if they
    * exceed `maxRecordBytes`
    */
  def enqueue(records: Seq[Array[Byte]]): (Seq[LogPosition], Future[Unit]) =
    tooLarge(records).foreach(e => throw e)
    ensureBound()
    lock.synchronized(joinLocked(records)) match
      case Right(joined) => joined
      case Left(e) => throw e

  /** `IllegalArgumentException` if a record of `records`, or all of them together, exceed `maxRecordBytes`: one call's
    * records are one batch, so one Aspen transaction, which Aspen refuses past a bound (`LogOptions.MaxBytesLimit`)
    */
  private def tooLarge(records: Seq[Array[Byte]]): Option[IllegalArgumentException] =
    val total = records.iterator.map(_.length.toLong).sum
    Option.when(total > options.maxRecordBytes):
      val largest = records.iterator.map(_.length).max
      if largest > options.maxRecordBytes then
        new IllegalArgumentException(s"A record of $largest bytes exceeds log $name's maxRecordBytes " +
          s"(${options.maxRecordBytes})")
      else
        new IllegalArgumentException(s"${records.size} records of $total bytes in one call exceed log $name's " +
          s"maxRecordBytes (${options.maxRecordBytes})")

  /** Under `lock`, once bound: `records` join the open batch, or start one if they do not fit it */
  private def joinLocked(records: Seq[Array[Byte]]): Either[Throwable, (Seq[LogPosition], Future[Unit])] =
    broken match
      case Some(e) => Left(e)
      case None if records.isEmpty => Right((Seq.empty, Future.unit))
      case None =>
        val size = records.iterator.map(_.length.toLong + LogFrames.FrameHeaderBytes).sum
        val batch = queue.lastOption.filter(!_.closed) match
          case Some(open) if open.bytes + size <= options.maxBatchBytes => open
          case other =>
            other.foreach(_.closed = true)
            val fresh = new Batch
            queue.enqueue(fresh)
            fresh
        val placed = LogFrames.layout(records, laidEnd, laidInSegment, segmentSize, historyId)
        laidEnd = placed.end
        laidInSegment = true
        batch.records ++= records
        batch.positions ++= placed.positions
        batch.bytes += size
        if batch.bytes >= options.maxBatchBytes then batch.closed = true
        val done = Promise[Unit]()
        batch.joined += done
        pumpLocked()
        Right((placed.positions, done.future))

  /** Under `lock`: sends the next batch if none is in flight, at once if it is closed or there is no linger */
  private def pumpLocked(): Unit =
    if !inFlight && broken.isEmpty && queue.nonEmpty then
      if queue.head.closed || options.linger == Duration.Zero then
        send(queue.dequeue())
      else if !lingering then
        lingering = true
        index.client.after(options.linger).onComplete: _ =>
          lock.synchronized:
            lingering = false
            queue.headOption.foreach(_.closed = true)
            pumpLocked()

  /** Under `lock`: commits `batch` after the durable end */
  private def send(batch: Batch): Unit =
    inFlight = true
    batch.closed = true
    val base = durableEnd
    val inSegment = durableInSegment
    val held = appendAt
    val last = lastSegment
    val holder = fence
    val (state, revision) = (stateBytes, stateRevision.get)
    val records = batch.records.toVector
    val expected = batch.positions.toVector
    Future.unit.flatMap: _ =>
      val layout = LogFrames.layout(records, base, inSegment, segmentSize, historyId)
      if layout.positions != expected then
        Future.failed(new IllegalStateException(s"Log $name laid a batch out at ${layout.positions.headOption}, " +
          s"not at the positions given ${expected.headOption}"))
      else
        val position: Future[Option[AppendPosition]] =
          if layout.tail.isEmpty then Future.successful(None)
          else held match
            case Some(p) => Future.successful(Some(p))
            case None =>
              store.readAppendPosition(last.get).flatMap: p =>
                if p.length == base.offset then Future.successful(Some(p))
                else Future.failed(new IOException(
                  s"Segment ${base.segment} of log $name holds ${p.length} bytes, expected ${base.offset}"))
        position.flatMap(p => store.commitBatch(holder, layout, p, state, revision)).map(c => (layout, c))
    .onComplete:
      case Success((layout, committed)) =>
        lock.synchronized:
          durableEnd = layout.end
          durableInSegment = true
          if committed.segments.nonEmpty then
            lastSegment = Some(committed.segments.last.pointer)
            appendAt = None
          else
            appendAt = committed.tail
          committed.state.foreach(heldState)
          committedCount += 1
          inFlight = false
        batch.joined.foreach(_.trySuccess(()))
        lock.synchronized(pumpLocked())
      case Failure(e) =>
        breakWith(asReported(e), batch)

  /** Breaks the log with `cause`: fails `inFlight`'s appends and every queued one */
  private def breakWith(cause: Throwable, inFlightBatch: Batch): Unit =
    val failed = lock.synchronized:
      if broken.isEmpty then
        logger.warn(s"Log $name of ${index.name} is broken: $cause")
        broken = Some(cause)
      inFlight = false
      val all = inFlightBatch +: queue.toVector
      queue.clear()
      all
    val reason = lock.synchronized(broken.get)
    failed.foreach(_.joined.foreach(_.tryFailure(reason)))

  // --- reading

  /** The first live position */
  def start: LogPosition =
    ensureBound()
    lock.synchronized(startPosition)

  /** The position after the last durable record */
  def end: LogPosition =
    ensureBound()
    lock.synchronized(durableEnd)

  /** The records at or after `from` (from the start, if `from` is before it), in order, up to the end as of this call */
  def read(from: LogPosition): LogCursor =
    ensureBound()
    val (first, upTo) = lock.synchronized((Ordering[LogPosition].max(from, startPosition), durableEnd))
    new SegmentCursor(first, upTo)

  /** The record at `position`. `IllegalArgumentException` if it is outside the log's live records */
  def readAt(position: LogPosition): Array[Byte] =
    ensureBound()
    val (first, upTo) = lock.synchronized((startPosition, durableEnd))
    require(Ordering[LogPosition].gteq(position, first) && Ordering[LogPosition].lt(position, upTo),
      s"Position $position is outside log $name's records [$first, $upTo)")
    streamed(position, upTo).nextOption() match
      case Some((_, record)) => record
      case None => throw new IOException(s"Log $name has no complete record at $position")

  /** The records from `from` up to `upTo`, reading each segment only when decoding reaches it: at most the segments one
    * record spans are held at once
    */
  private def streamed(from: LogPosition, upTo: LogPosition): Iterator[(LogPosition, Array[Byte])] =
    if Ordering[LogPosition].gteq(from, upTo) then Iterator.empty
    else
      val listed = Blocking.await(store.segments(from.segment, upTo.segment, store.settled()), ioTimeout * 2,
        s"listing segments of log $name")
      LogFrames.decode(from, historyId, listed.iterator.map(s => load(s, upTo)))

  /** A segment's bytes, cut at `upTo` if it is the end's segment */
  private def load(segment: LogSegment, upTo: LogPosition): (Long, Array[Byte]) =
    val bytes = Blocking.await(store.readSegment(segment.pointer, store.settled()), ioTimeout * 2,
      s"reading segment ${segment.number} of log $name")
    val cut =
      if segment.number == upTo.segment && bytes.length > upTo.offset then java.util.Arrays.copyOf(bytes, upTo.offset)
      else bytes
    (segment.number, cut)

  /** Lists the segments on first use, then reads each one as decoding reaches it */
  private final class SegmentCursor(from: LogPosition, upTo: LogPosition) extends LogCursor:
    private lazy val records: Iterator[(LogPosition, Array[Byte])] = streamed(from, upTo)
    private var closed = false

    override def hasNext: Boolean = !closed && records.hasNext

    override def next(): (LogPosition, Array[Byte]) =
      if closed then throw new NoSuchElementException(s"Cursor over log $name is closed")
      records.next()

    override def close(): Unit = closed = true

  // --- trimming

  /** Frees the records before `position`, which should be a record's position or the end: one transaction moves the
    * start to it (a position not after the start does nothing), then the segments wholly before it are freed. A
    * partly trimmed segment stays until it is wholly behind the start. A position after the end fails
    * `IllegalArgumentException`. A cursor over the trimmed range fails `IOException` once it reaches a freed segment;
    * the owner does not trim what it is still reading. A failed trim does not break the log
    */
  def trimBefore(position: LogPosition): Future[Unit] =
    lock.synchronized(broken) match
      case Some(e) => Future.failed(e)
      case None =>
        bindFuture().flatMap: _ =>
          val (holder, upTo) = lock.synchronized((fence, durableEnd))
          if Ordering[LogPosition].gt(position, upTo) then
            Future.failed(new IllegalArgumentException(s"Position $position is after log $name's end $upTo"))
          else
            for
              (state, revision) <- store.moveStart(holder, position)
              _ = lock.synchronized:
                startPosition = Ordering[LogPosition].max(startPosition, state.start)
                heldState((state.toArray, revision))
              _ <- store.freeBelow(holder, state.start.segment)
            yield ()
        .transform(identity, asReported)

  /** Under `lock`: the state key's bytes and revision as a transaction of this log left them. Batches and trims may
    * report theirs out of order; a pair that is not the latest makes the next batch that pins on it read the state
    * again (`LogStore.commitBatch`)
    */
  private def heldState(state: (Array[Byte], ObjectRevision)): Unit =
    stateBytes = state._1
    stateRevision = Some(state._2)

  /** Failures as callers see them: `IOException`s, and `IllegalStateException` / `IllegalArgumentException` for misuse */
  private def asReported(e: Throwable): Throwable = e match
    case _: IOException | _: IllegalStateException | _: IllegalArgumentException => e
    case other => new IOException(s"Log $name of ${index.name} failed: $other", other)

  override def toString: String = s"AspenLog(${index.name}/$name)"

object AspenLog:
  private val CommitKeyPrefix = "aspen.log."

  /** The commit user data entry recording `position` of the log `name`, for an application that commits with Lucene
    * directly: key `aspen.log.<name>`, value `<segment>:<offset>`.
    *
    * The next writer replays the records from the recorded position on, so it must be one before which every operation
    * the log holds has been applied to the `IndexWriter`; `log.end` alone is not, when several threads index: an append
    * can complete before its operation is applied, and a commit recording `end` then would make replay skip it. Record
    * either `end` read while holding a lock that indexing threads hold across each append and its apply (a
    * `ReentrantReadWriteLock`: indexing threads take the read side, the committer the write side to read `end`, then
    * releases it and commits), or the lowest position whose operation is not yet applied, which the application tracks.
    * Operations applied after the position was read may reach the commit too, so replay must tolerate operations
    * already in the index (`updateDocument` by id, say)
    */
  def commitData(name: String, position: LogPosition): (String, String) =
    (CommitKeyPrefix + name, s"${position.segment}:${position.offset}")

  /** The position of the log `name` recorded by `commitData` in a commit's user data, `None` if it records none.
    * `IOException` if the value is malformed
    */
  def committedPosition(userData: java.util.Map[String, String], name: String): Option[LogPosition] =
    Option(userData.get(CommitKeyPrefix + name)).map: value =>
      def malformed = new IOException(s"Commit user data ${CommitKeyPrefix + name} holds a malformed position: $value")
      value.split(":", -1) match
        case Array(segment, offset) if segment.nonEmpty && offset.nonEmpty &&
                                       segment.forall(_.isDigit) && offset.forall(_.isDigit) =>
          (segment.toLongOption, offset.toIntOption) match
            case (Some(s), Some(o)) => LogPosition(s, o)
            case _ => throw malformed
        case _ => throw malformed
