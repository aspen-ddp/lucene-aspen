package io.github.aspen_ddp.lucene

import io.github.aspen_ddp.lucene.impl.{CheckpointMeta, CheckpointView, NrtCheckpoint, NrtChoice, Shown}
import org.apache.lucene.index.{CorruptSegmentInfoException, DirectoryReader, IndexFileNames, IndexNotFoundException, LeafReader, SegmentInfos,
  SegmentReader, StandardDirectoryReader}
import org.apache.lucene.search.ReferenceManager
import org.apache.lucene.store.{BufferedChecksumIndexInput, ByteBuffersDataInput, ByteBuffersIndexInput}
import scribe.Logging

import java.io.{FileNotFoundException, IOException}
import java.nio.ByteBuffer
import java.nio.file.NoSuchFileException
import java.util.concurrent.{ConcurrentHashMap, ExecutorService}
import scala.collection.mutable
import scala.jdk.CollectionConverters.*

/** The reader side of near-real-time visibility: a `ReferenceManager` whose reader shows the newer of the index's
  * newest commit and its NRT checkpoint (published by an `AspenNrtPublisher`), so it sees uncommitted documents.
  *
  * A refresh reads the newest commit's generation and the checkpoint record, chooses with `NrtChoice`, and opens the
  * winner reusing the current reader's unchanged segment readers. A checkpoint is opened through a `CheckpointView`, so
  * its files are read by the entries the record names. A checkpoint one of whose files is gone is skipped for good
  * and the refresh starts again, which then shows a newer checkpoint or the newest commit; a second gone file in one
  * refresh keeps the current reader, and the next refresh retries. The constructor fails if nothing can be opened:
  * `IndexNotFoundException` with neither a commit nor a usable checkpoint. Other failures propagate.
  *
  * `executor`, if given, opens segment readers in parallel. Nothing depends on close: a reader's open files are
  * registered under `directory`'s lease, which expires on its own. See docs/Design.md
  */
final class AspenNrtReaderManager(directory: AspenDirectory, executor: Option[ExecutorService] = None)
  extends ReferenceManager[DirectoryReader] with Logging:

  /** What each reader this manager opened shows, until the reader is closed */
  private val sources = new ConcurrentHashMap[DirectoryReader, Shown]()

  /** Checkpoints found to have a gone file, by `(epoch, version)`, oldest first; the newest `MaxSkipped` are kept.
    * Guarded by `this`
    */
  private val skipped = mutable.LinkedHashSet.empty[(Long, Long)]
  private var skips = 0

  /** Tests: how many checkpoints were skipped */
  private[lucene] def skippedCount: Int = synchronized(skips)

  current = openNewest(None).getOrElse:
    throw new IndexNotFoundException(s"No commit or usable NRT checkpoint in $directory")

  override protected def refreshIfNeeded(old: DirectoryReader): DirectoryReader =
    openNewest(Some(old)).orNull

  override protected def decRef(reference: DirectoryReader): Unit = reference.decRef()

  override protected def tryIncRef(reference: DirectoryReader): Boolean = reference.tryIncRef()

  override protected def getRefCount(reference: DirectoryReader): Int = reference.getRefCount

  /** A reader on the newest commit or checkpoint if it is not what `old` shows, else `None`. With no `old` reader (the
    * constructor) a second gone file is thrown rather than giving `None`
    */
  private def openNewest(old: Option[DirectoryReader]): Option[DirectoryReader] =
    val shown = old.flatMap(r => Option(sources.get(r)))
    var attempts = 0
    var result: Option[DirectoryReader] = None
    var done = false
    while !done do
      val newestCommit = directory.newestCommitGeneration()
      val record = directory.readCheckpoint()
      val meta = record.map(r => CheckpointMeta(r.epoch, r.version, r.baseGeneration))
      NrtChoice.choose(shown, newestCommit, meta, skippedNow()) match
        case None => done = true
        case Some(target) =>
          try
            val reader = target match
              case Shown.Commit(generation) => openCommit(generation, old)
              case _: Shown.Checkpoint => openCheckpoint(record.get, old)
            track(reader, target)
            result = Some(reader)
            done = true
          catch
            case e: IOException if isGone(e) =>
              target match
                case Shown.Checkpoint(epoch, version, _) =>
                  logger.info(s"Skipping NRT checkpoint ($epoch, $version) of $directory: a file is gone ($e)")
                  skip(epoch, version)
                case Shown.Commit(generation) =>
                  logger.info(s"Commit $generation of $directory is gone ($e)")
              attempts += 1
              if attempts == 2 then
                if old.isEmpty then throw e
                logger.info(s"Keeping the current reader of $directory: two files were gone in one refresh")
                done = true
    result

  /** Opens commit `generation` in the directory itself */
  private def openCommit(generation: Long, old: Option[DirectoryReader]): DirectoryReader =
    val infos = SegmentInfos.readCommit(directory,
      IndexFileNames.fileNameFromGeneration(IndexFileNames.SEGMENTS, "", generation))
    StandardDirectoryReader.open(directory, infos, reusable(old, infos), null, executor.orNull)

  /** Opens `record`'s point through a view resolving its names to the entries it records */
  private def openCheckpoint(record: NrtCheckpoint, old: Option[DirectoryReader]): DirectoryReader =
    val view = new CheckpointView(directory, record.files.toMap)
    val bytes = new ByteBuffersDataInput(java.util.List.of(ByteBuffer.wrap(record.segmentInfos)))
    val input = new BufferedChecksumIndexInput(new ByteBuffersIndexInput(bytes, s"NRT checkpoint of $directory"))
    // The header's suffix is the point's own generation, not its base commit's
    val infos = SegmentInfos.readCommit(view, input, record.generation)
    StandardDirectoryReader.open(view, infos, reusable(old, infos), null, executor.orNull)

  /** The segment readers of `old` that `infos` may reuse: those of a segment of `infos` with the same name and id.
    * After a takeover a segment name may stand for another segment, which Lucene refuses to reopen
    */
  private def reusable(old: Option[DirectoryReader], infos: SegmentInfos): java.util.List[LeafReader] =
    old match
      case None => null
      case Some(reader) =>
        val ids = infos.asList().asScala.map(c => c.info.name -> c.info.getId).toMap
        reader.leaves().asScala.map(_.reader()).collect:
          case sr: SegmentReader if ids.get(sr.getSegmentName).exists(java.util.Arrays.equals(_, sr.getSegmentInfo.info.getId)) =>
            sr: LeafReader
        .asJava

  /** Whether `e` reports a file that is gone: as thrown, or as the cause of an unreadable `.si` */
  private def isGone(e: IOException): Boolean =
    def missing(t: Throwable): Boolean = t.isInstanceOf[NoSuchFileException] || t.isInstanceOf[FileNotFoundException]
    e match
      case c: CorruptSegmentInfoException => missing(c.getCause)
      case other => missing(other)

  private def track(reader: DirectoryReader, shown: Shown): Unit =
    sources.put(reader, shown)
    reader.getReaderCacheHelper.addClosedListener(_ => sources.remove(reader))

  private def skippedNow(): Set[(Long, Long)] = synchronized(skipped.toSet)

  private def skip(epoch: Long, version: Long): Unit = synchronized:
    if skipped.add((epoch, version)) then
      skips += 1
      while skipped.size > AspenNrtReaderManager.MaxSkipped do skipped -= skipped.head

object AspenNrtReaderManager:
  /** How many skipped checkpoints a manager remembers */
  val MaxSkipped = 64
