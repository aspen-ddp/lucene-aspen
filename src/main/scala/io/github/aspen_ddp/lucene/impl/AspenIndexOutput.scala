package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.aspen.client.{AppendNotSupported, AppendPosition, StopRetrying, Transaction}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectRevision}
import io.github.aspen_ddp.lucene.{AspenIndex, DirectoryOptions, MirrorOptions, UnsupportedContentIda}
import org.apache.lucene.store.{BufferedChecksum, IndexOutput}

import java.io.IOException
import java.util.zip.CRC32
import java.util.concurrent.ConcurrentHashMap
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal
import scribe.Logging

/** Writes one file as a sequence of chunk objects. Bytes are buffered; a flush appends them to the current chunk and
  * starts a new chunk, as the allocation's initial content, in a transaction that also adds it to the file's entry.
  * No chunk ever exceeds the entry's chunk size, so every chunk but the last is full. `close` completes the entry,
  * and only the entry of the file this output created. `fence` is the writer lock held when the output was created,
  * if any: the output works under it to the end, so once that lock is released or taken over it fails `WriterFenced`.
  * Flushes are sequential, and block the calling thread (bounded by `ioTimeout`); once one fails the output is broken
  * and every further write, and `close`, throws `IOException`. A local copy is written through to `local` unless its
  * file system's usable space, less the downloads in flight's reservations, is below `minFreeBytes()` when the output
  * is created (checked, not reserved). See "Writing and committing" in docs/Design.md
  */
final class AspenIndexOutput(name: String, entry: FileEntry, table: FileTable, index: AspenIndex,
                             fence: Option[FenceHolder], options: DirectoryOptions,
                             local: Option[LocalStore] = None,
                             minFreeBytes: () => Long = MirrorOptions.NoFloor)
                            (using ExecutionContext)
  extends IndexOutput(s"AspenIndexOutput(${index.name}/$name)", name) with Logging:

  private val client = index.client
  private val chunkSize = entry.chunkSize
  private val buffer = new Array[Byte](options.writeBufferSize)
  private val crc = new BufferedChecksum(new CRC32())
  private var buffered = 0
  private var written = 0L

  // Touched by the flush in flight only, and by the caller once a flush has been awaited
  private var current = entry
  private var chunk: Option[DataObjectPointer] = None
  private var position: Option[AppendPosition] = None
  private var fill = 0
  private var stored = 0L

  private var closed = false
  private var broken = false

  // The local mirror's temp, written ahead of Aspen on the caller's thread. A local failure only ends write-through
  private var temp: Option[LocalTemp] =
    local.flatMap: store =>
      try
        val floor = minFreeBytes()
        // Without a floor the file system is not looked up
        if floor > 0 then DiskReservations.check(store.fileStore, 0L, floor)
        Some(store.openTemp(entry.fileId))
      catch
        case f: FloorHeld =>
          logger.debug(s"No local copy of $name: ${f.getMessage}")
          None
        case NonFatal(e) =>
          logger.warn(s"No local copy of $name: ${e.getMessage}")
          None

  override def getFilePointer: Long = written

  override def getChecksum: Long = crc.getValue

  override def writeByte(b: Byte): Unit =
    ensureOpen()
    if buffered == buffer.length then flush()
    buffer(buffered) = b
    buffered += 1
    written += 1
    crc.update(b)

  override def writeBytes(b: Array[Byte], offset: Int, length: Int): Unit =
    ensureOpen()
    var off = offset
    var left = length
    while left > 0 do
      if buffered == buffer.length then flush()
      val n = math.min(left, buffer.length - buffered)
      System.arraycopy(b, off, buffer, buffered, n)
      crc.update(b, off, n)
      buffered += n
      written += n
      off += n
      left -= n

  override def close(): Unit =
    if !closed then
      closed = true
      if broken then
        abandonTemp()
        throw new IOException(s"Output $name is broken by an earlier failure; the file was not completed")
      try
        flush()
        guard(table.complete(name, entry.fileId, written, fence), 1, s"completing $name")
      catch
        case NonFatal(e) =>
          abandonTemp()
          throw e
      commitTemp()

  private def ensureOpen(): Unit =
    if closed then throw new IOException(s"Output $name is closed")
    if broken then throw new IOException(s"Output $name is broken by an earlier failure")

  private def abandonTemp(): Unit =
    temp.foreach(_.abandon())
    temp = None

  private def commitTemp(): Unit =
    temp.foreach: t =>
      try t.commit()
      catch case NonFatal(e) => logger.warn(s"Local copy of $name not kept: ${e.getMessage}")
    temp = None

  private def flush(): Unit =
    if buffered > 0 then
      val data = java.util.Arrays.copyOf(buffer, buffered)
      buffered = 0
      temp.foreach: t =>
        try t.write(data, 0, data.length)
        catch
          case NonFatal(e) =>
            logger.warn(s"Local write of $name failed, no local copy: ${e.getMessage}")
            abandonTemp()
      guard(writeOut(data, 0), data.length / chunkSize + 2, s"writing $name")

  /** Waits for `f`, which is made of up to `ops` Aspen operations each bounded by `ioTimeout`. A failure breaks the
    * output. When the wait times out, `f` keeps running in the background and may still change the chunk state above;
    * that is harmless, since the output is broken and never reads that state again
    */
  private def guard[T](f: => Future[T], ops: Int, what: String): T =
    try Blocking.await(Future.unit.flatMap(_ => f), options.ioTimeout * (2 * ops), what)
    catch
      case NonFatal(e) =>
        broken = true
        abandonTemp()
        throw e

  /** Sends `data` from `off`, splitting at chunk boundaries, one operation after the other */
  private def writeOut(data: Array[Byte], off: Int): Future[Unit] =
    if off >= data.length then Future.unit
    else
      val room = if chunk.isEmpty then 0 else chunkSize - fill
      val n = math.min(data.length - off, if room == 0 then chunkSize else room)
      val step = if room == 0 then newChunk(data, off, n) else append(data, off, n)
      step.flatMap(_ => writeOut(data, off + n))

  /** Adds a chunk holding `data(off until off + n)` to the file: one transaction that allocates it and updates the entry */
  private def newChunk(data: Array[Byte], off: Int, n: Int): Future[Unit] =
    val idx = current.chunkCount
    val newLength = stored + n
    val settled = client.settledReaderBy(options.ioTimeout.fromNow)
    val content = java.util.Arrays.copyOfRange(data, off, off + n)
    LeaseManager.retrying(client, options.ioTimeout): attempt =>
      // An unknown outcome may have committed: the chunk key at this index says so. A failed attempt left nothing
      val committed = if attempt > 1 then table.chunkPointer(current.fileId, idx, settled) else Future.successful(None)
      committed.flatMap:
        case Some(ptr) => Future.successful(ptr)
        case None =>
          index.contentAllocator.flatMap: alloc =>
            table.guarded(fence)(client.transact: tx =>
              given Transaction = tx
              for
                ptr <- alloc.allocateDataObject(DataBuffer(content))
                _ <- table.prepareAddChunk(name, current.copy(length = newLength), ptr, fence)
              yield ptr)
    .map: ptr =>
      current = current.copy(chunkCount = idx + 1, length = newLength)
      chunk = Some(ptr)
      position = None
      fill = n
      stored = newLength

  /** Appends `data(off until off + n)` to the current chunk, which has room for it */
  private def append(data: Array[Byte], off: Int, n: Int): Future[Unit] =
    val ptr = chunk.get
    val content = DataBuffer(java.util.Arrays.copyOfRange(data, off, off + n))
    val settled = client.settledReaderBy(options.ioTimeout.fromNow)
    // The revisions the attempts sent so far leave the chunk at: a chunk at one of them holds this append
    val sent = ConcurrentHashMap.newKeySet[ObjectRevision]()
    val known = position
    LeaseManager.retrying(client, options.ioTimeout): attempt =>
      val current = if attempt == 1 && known.isDefined then Future.successful(known.get) else settled.readAppendPosition(ptr)
      current.flatMap: pos =>
        if sent.contains(pos.revision) then Future.successful(pos)
        else
          Future.unit.flatMap: _ =>
            client.transact: tx =>
              val next = tx.append(pos, content)
              sent.add(tx.revision)
              Future.successful(next)
          .recoverWith:
            case e: AppendNotSupported => Future.failed(StopRetrying(new UnsupportedContentIda(e.ida.toString)))
    .map: next =>
      position = Some(next)
      fill += n
      stored += n
