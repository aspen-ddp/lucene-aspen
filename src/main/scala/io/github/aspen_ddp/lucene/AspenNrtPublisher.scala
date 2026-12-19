package io.github.aspen_ddp.lucene

import io.github.aspen_ddp.lucene.impl.{CheckpointTooLarge, FileState, NrtCheckpoint}
import org.apache.lucene.index.{DirectoryReader, IndexWriter, SegmentInfos, StandardDirectoryReader}
import org.apache.lucene.search.ReferenceManager
import org.apache.lucene.store.{ByteBuffersDataOutput, ByteBuffersIndexOutput}
import org.apache.lucene.util.IOUtils
import scribe.Logging

import java.io.IOException
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/** The writer side of near-real-time visibility: at each refresh it publishes the `IndexWriter`'s point (its
  * `SegmentInfos` and the entry of every file) as the index's NRT checkpoint, which readers on other hosts open.
  *
  * The managed reference is the writer's NRT reader, opened with `writeAllDeletes`, so deletions are in `.liv` files
  * in Aspen. The writer's host can `acquire()` it to search the published point. A refresh publishes before the new
  * reader is shown, so the reader shown is always the last point published.
  *
  * The files of the last published point are held with `incRefDeleter` until a newer point's record has committed, so
  * the latest checkpoint's files outlive merges while the writer lives. A point whose publish failed may still have
  * been published (the outcome is unknown), so it stays held as well until a later record commits. Refreshes run one
  * at a time; one whose point is unchanged publishes nothing. A failure, `WriterFenced` included, is thrown to the
  * caller; any failure of a writer whose fence has moved on, or whose lease is lost, is thrown as `WriterFenced` (the
  * failure suppressed in it), a file of the point that the new writer deleted, say. `directory` is the one `writer` writes to, holding
  * `write.lock`. Nothing depends on close: if the writer crashes its holds vanish with it
  *
  * `userData`, if given, is called with each point's `SegmentInfos` as it is published, and its entries are added to
  * the user data the point carries (those of the writer's last commit; a key of the function wins). They are recorded
  * in the point's `SegmentInfos` bytes alone: readers get them from `AspenNrtReaderManager.segmentInfos`, the writer's
  * own reader and the commits are unchanged. An exception from the function fails that publish, as a failure before
  * the record is written: the previous checkpoint stays
  */
final class AspenNrtPublisher(writer: IndexWriter, directory: AspenDirectory,
                              userData: Option[SegmentInfos => java.util.Map[String, String]] = None)
  extends ReferenceManager[DirectoryReader] with Logging:

  /** The point of the last published record, held in the writer's deleter; `None` once closed */
  private var held: Option[SegmentInfos] = None
  /** The points whose publish failed since `held` was published: each may be the record readers see, so each is held
    * in the writer's deleter until a later record commits; empty once closed
    */
  private var possiblyPublished: List[SegmentInfos] = Nil
  private var closed = false

  locally:
    val reader = DirectoryReader.open(writer, true, true)
    try publishPoint(infosOf(reader))
    catch
      case e: Throwable =>
        IOUtils.closeWhileHandlingException(reader)
        throw e
    current = reader

  /** Publishes the writer's newest point, blocking until its record commits; `maybeRefreshBlocking` by its NRT name */
  def publish(): Unit = maybeRefreshBlocking()

  override protected def refreshIfNeeded(old: DirectoryReader): DirectoryReader =
    val next =
      try DirectoryReader.openIfChanged(old, writer, true)
      catch case e: Throwable => throw fencedOr(e)
    if next != null then
      try publishPoint(infosOf(next))
      catch
        case e: Throwable =>
          IOUtils.closeWhileHandlingException(next)
          throw e
    next

  override protected def decRef(reference: DirectoryReader): Unit = reference.decRef()

  override protected def tryIncRef(reference: DirectoryReader): Boolean = reference.tryIncRef()

  override protected def getRefCount(reference: DirectoryReader): Int = reference.getRefCount

  /** Releases the held points, best effort: a closed writer has released them already */
  override protected def afterClose(): Unit =
    val release = synchronized:
      closed = true
      val h = held.toList ++ possiblyPublished
      held = None
      possiblyPublished = Nil
      h
    release.foreach(releaseQuietly)

  private def infosOf(reader: DirectoryReader): SegmentInfos = reader match
    case r: StandardDirectoryReader => r.getSegmentInfos
    case other => throw new IllegalStateException(s"An NRT reader of the writer is a ${other.getClass.getName}")

  /** Holds `infos`, writes its record, then releases the previously held points. Callers run one at a time (the
    * constructor, then refreshes under the manager's refresh lock)
    */
  private def publishPoint(infos: SegmentInfos): Unit =
    writer.incRefDeleter(infos)
    val record =
      try recordOf(infos)
      catch
        case e: Throwable =>
          try writer.decRefDeleter(infos)
          catch case e2: Throwable => e.addSuppressed(e2)
          throw fencedOr(e)
    try directory.publishCheckpoint(record)
    catch
      case e: (WriterFenced | CheckpointTooLarge | IllegalStateException | IllegalArgumentException) =>
        // Nothing was written, or it was overwritten by the writer that took over: the point is not the live record.
        // (IllegalStateException includes AlreadyClosedException and a write.lock no longer held)
        releaseQuietly(infos)
        throw e
      case e: Throwable =>
        // The record may have committed: its point stays held until a later record commits, or the close
        val release = synchronized:
          if closed then Some(infos)
          else
            possiblyPublished = infos :: possiblyPublished
            None
        release.foreach(releaseQuietly)
        throw fencedOr(e)
    // A close while the record was being written has released the held points; this one is then released as well
    val release = synchronized:
      if closed then List(infos)
      else
        val previous = held.toList ++ possiblyPublished
        held = Some(infos)
        possiblyPublished = Nil
        previous
    release.foreach(releaseQuietly)

  /** `e`, unless the writer has been fenced: then that `WriterFenced`, with `e` suppressed in it. A writer taken over
    * fails for reasons of the takeover's making, such as a file of its point that the new writer deleted, which would
    * otherwise look like a transient failure worth retrying. The fence is read only on such a failure
    */
  private def fencedOr(e: Throwable): Throwable = e match
    case _: WriterFenced => e
    case NonFatal(_) =>
      directory.writerFenced() match
        case Some(fenced) =>
          fenced.addSuppressed(e)
          fenced
        case None => e
    case _ => e

  private def recordOf(infos: SegmentInfos): NrtCheckpoint =
    val buffer = new ByteBuffersDataOutput()
    val out = new ByteBuffersIndexOutput(buffer, "NRT checkpoint", "NRT checkpoint")
    // The generation the header carries, read with the write: readers pass it to SegmentInfos.readCommit
    val generation = infos.getGeneration
    // The reader's own infos are never changed: the user data goes on a clone, whose version stays the point's
    val written = userData match
      case None => infos
      case Some(f) =>
        val merged = new java.util.HashMap[String, String](infos.getUserData)
        merged.putAll(f(infos))
        val copy = infos.clone()
        copy.setUserData(merged, false)
        copy
    try written.write(out)
    finally out.close()
    val names = infos.files(false).asScala.toVector.sorted
    val entries = directory.lookupEntries(names)
    val files = names.map: name =>
      val entry = entries(name)
      if entry.state != FileState.Complete then
        throw new IOException(s"File $name of NRT point version ${infos.getVersion} is ${entry.state}, not Complete")
      name -> entry
    NrtCheckpoint(directory.writerEpoch, infos.getVersion, infos.getLastGeneration, generation, buffer.toArrayCopy,
      files)

  private def releaseQuietly(infos: SegmentInfos): Unit =
    try writer.decRefDeleter(infos)
    catch
      case e: Exception => logger.warn(s"Releasing NRT point version ${infos.getVersion} of $directory: $e")
