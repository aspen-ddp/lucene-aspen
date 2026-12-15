package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.aspen.client.{InvalidObject, ObjectReader}
import io.github.aspen_ddp.aspen.common.objects.DataObjectPointer
import io.github.aspen_ddp.lucene.{AspenIndex, DirectoryOptions, MirrorOptions}
import org.apache.lucene.codecs.CodecUtil
import scribe.Logging

import java.io.IOException
import java.nio.ByteBuffer
import java.nio.file.NoSuchFileException
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.{AtomicLong}
import java.util.zip.CRC32
import scala.collection.mutable
import scala.concurrent.{ExecutionContext, Future, Promise, blocking}
import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}

/** A download that `DownloadCall.cancel` or `cancelPending` stopped before it began */
private[lucene] final class Cancelled extends IOException("the download was cancelled before it began")

/** One download call's cancellation: cancelling it stops the files of that call not yet begun */
final class DownloadCall private[impl] (private[impl] val number: Long):
  @volatile private var cancelledFlag = false
  def cancel(): Unit = cancelledFlag = true
  def isCancelled: Boolean = cancelledFlag

/** Makes Aspen-stored files local. A file is registered in its readers object while it downloads, so the reclaimer
  * cannot free it mid-download; the registration is released once the bytes are read, verified and committed to the
  * `LocalStore`, or the download failed. Chunks are read whole and not through the block cache, written in order to a
  * temp, checked against the Lucene footer when there is one, and then committed. A download starts only if the
  * local file system keeps `minFreeBytes()` usable after the file and the downloads in flight (`DiskReservations`);
  * otherwise it fails `FloorHeld`. `onLocal` is called with a file's id once its download has made it local: after
  * the commit's move, never for a download that failed or a commit the store abandoned (it had closed). It runs on the
  * download's thread and must not block; a failure of it is logged
  */
final class Downloader(index: AspenIndex, table: FileTable, leases: LeaseManager, store: LocalStore,
                       options: DirectoryOptions, parallelism: Int, minFreeBytes: () => Long = MirrorOptions.NoFloor,
                       onLocal: UUID => Unit = _ => ())
                      (using ExecutionContext) extends Logging:
  require(parallelism > 0, s"parallelism must be positive: $parallelism")

  private val reader: ObjectReader = index.client.withReadTimeout(options.ioTimeout)
  private val inFlight = new ConcurrentHashMap[UUID, Future[Unit]]
  private val calls = new AtomicLong
  /** Calls numbered up to this have been cancelled */
  private val cancelledUpTo = new AtomicLong
  private val started = new AtomicLong

  // The parallelism limit, across every caller. Guarded by `slots`
  private val slots = new Object
  private var running = 0
  private val waiting = mutable.Queue.empty[() => Unit]

  /** Tests: runs before a file's registration */
  @volatile private[lucene] var beforeFile: UUID => Unit = _ => ()

  /** Tests: files whose download began */
  private[lucene] def downloadsStarted: Long = started.get

  /** Completes once every file is local. Fails `NoSuchFileException(name)` for a file deleted (missing entry state,
    * freed readers object), `FloorHeld` for a file the free-space floor holds back, `IOException` for an entry not
    * Complete, a bad checksum or any other failure. Every file is settled before it completes or fails
    */
  def ensureLocal(files: Seq[(String, FileEntry)]): Future[Unit] = ensureLocal(files, newCall())

  /** A new call, to cancel on its own with `DownloadCall.cancel` */
  def newCall(): DownloadCall = new DownloadCall(calls.incrementAndGet())

  /** As `ensureLocal(files)`, under `call`, which may be shared by several `ensureLocal`s */
  def ensureLocal(files: Seq[(String, FileEntry)], call: DownloadCall): Future[Unit] =
    Future.traverse(files)((name, entry) => Try(ensureOne(name, entry, call)).fold(Future.failed, identity).transform(Success(_)))
      .flatMap: results =>
        results.collectFirst { case Failure(e) => e } match
          case Some(e) => Future.failed(e)
          case None => Future.unit

  /** Stops starting new files of the `ensureLocal` calls made so far; files in flight finish and those calls then fail
    * `Cancelled`. Later calls are unaffected
    */
  def cancelPending(): Unit =
    val upTo = calls.get
    cancelledUpTo.updateAndGet(c => math.max(c, upTo))

  private def cancelled(call: DownloadCall): Boolean = call.isCancelled || call.number <= cancelledUpTo.get

  private def ensureOne(name: String, entry: FileEntry, call: DownloadCall): Future[Unit] =
    if store.isLocal(entry.fileId) then Future.unit
    else
      val p = Promise[Unit]()
      val existing = inFlight.putIfAbsent(entry.fileId, p.future)
      if existing == null then
        p.completeWith(limited(download(name, entry, call)))
        p.future.onComplete(_ => inFlight.remove(entry.fileId, p.future))
        p.future
      else
        // A download shared with a call that was cancelled is not ours to fail
        existing.recoverWith:
          case _: Cancelled if !cancelled(call) => ensureOne(name, entry, call)

  /** Runs `task` once one of the `parallelism` slots is free */
  private def limited(task: => Future[Unit]): Future[Unit] =
    val p = Promise[Unit]()
    def start(): Unit =
      p.completeWith(Future.unit.flatMap(_ => task)) // off the caller's thread
      p.future.onComplete: _ =>
        val next = slots.synchronized:
          if waiting.nonEmpty then Some(waiting.dequeue())
          else
            running -= 1
            None
        next.foreach(_())
    val now = slots.synchronized:
      if running < parallelism then
        running += 1
        true
      else
        waiting.enqueue(() => start())
        false
    if now then start()
    p.future

  private def download(name: String, entry: FileEntry, call: DownloadCall): Future[Unit] =
    if cancelled(call) then Future.failed(new Cancelled)
    else if store.isLocal(entry.fileId) then Future.unit
    else if entry.state != FileState.Complete then
      Future.failed(new IOException(s"File $name is not complete: ${entry.state}"))
    else
      // Before the temp is opened. The remaining length is the whole file: a download always starts from scratch.
      // Without a floor nothing is checked or reserved, and the file system is not looked up
      Try:
        val floor = minFreeBytes()
        Option.when(floor > 0)(DiskReservations.reserveAbove(store.fileStore, entry.length, floor))
      match
        case Failure(e) => Future.failed(e)
        case Success(reservation) =>
          // Delegated: a synchronous throw still drops the reservation
          Future.delegate(registerAndRead(name, entry, reservation)).andThen(_ => reservation.foreach(_.close()))

  private def registerAndRead(name: String, entry: FileEntry,
                              reservation: Option[DiskReservations.Reservation]): Future[Unit] =
    started.incrementAndGet()
    beforeFile(entry.fileId)
    leases.register(entry).transform:
      case Failure(_: NoSuchFileException) =>
        Failure(new NoSuchFileException(name, null, "the file was deleted"))
      case other => other
    .flatMap: registration =>
      // Delegated: a synchronous throw still reaches the unregistration below
      val done = Future.delegate(readAll(name, entry, reservation))
      done.transformWith: result =>
        unregister(name, registration).transform(_ => result)

  private def unregister(name: String, registration: Registration): Future[Unit] =
    leases.unregister(registration).recover:
      case NonFatal(e) => logger.warn(s"Unregistration of $name after its download failed: $e")

  private def gone(name: String)(e: Throwable): Throwable = e match
    case i: InvalidObject if i.provesDeletion => new NoSuchFileException(name, null, "the file was deleted")
    case other => other

  private def readAll(name: String, entry: FileEntry, reservation: Option[DiskReservations.Reservation]): Future[Unit] =
    table.chunkPointers(entry, reader).transform(identity, gone(name)).flatMap: pointers =>
      val temp = blocking(store.openTemp(entry.fileId))
      val state = new DownloadState(entry.length)
      def next(c: Int): Future[Unit] =
        if c >= pointers.length then Future.unit
        else
          val len = math.min(entry.chunkSize.toLong, entry.length - c.toLong * entry.chunkSize).toInt
          reader.readRange(pointers(c), 0, Some(len)).transform(identity, gone(name)).flatMap: st =>
            val data = st.data.getByteArray
            if data.length != len then
              throw new IOException(s"Chunk $c of $name is shorter than its entry records: ${data.length} bytes, " +
                s"expected $len")
            blocking:
              temp.write(data, 0, data.length)
            reservation.foreach(_.release(data.length))
            state.add(c.toLong * entry.chunkSize, data)
            next(c + 1)
      next(0).transform:
        case Success(_) =>
          Try:
            state.verify(name)
            blocking(temp.commit())
          .recoverWith:
            case e =>
              temp.abandon()
              Failure(e)
          .map: moved =>
            if moved then
              try onLocal(entry.fileId)
              catch case NonFatal(e) => logger.warn(s"Reporting $name local after its download failed: $e")
        case Failure(e) =>
          temp.abandon()
          Failure(e)

/** The CRC of bytes `[0, length - 8)` and the last 16 bytes of a file being downloaded */
private final class DownloadState(length: Long):
  private val crc = new CRC32
  private val footer = new Array[Byte](16)
  private val hasFooter = length >= 16
  private val crcEnd = length - 8

  /** `data` is the file's bytes starting at `pos`, supplied in order */
  def add(pos: Long, data: Array[Byte]): Unit =
    val crcLen = math.min(data.length.toLong, crcEnd - pos).toInt
    if crcLen > 0 then crc.update(data, 0, crcLen)
    if hasFooter then
      val from = math.max(pos, length - 16)
      val to = pos + data.length
      if from < to then System.arraycopy(data, (from - pos).toInt, footer, (from - (length - 16)).toInt, (to - from).toInt)

  def verify(name: String): Unit =
    if hasFooter then
      val b = ByteBuffer.wrap(footer) // big-endian
      if b.getInt(0) == CodecUtil.FOOTER_MAGIC && b.getInt(4) == 0 && b.getLong(8) != crc.getValue then
        throw new IOException(s"Checksum mismatch in $name")
