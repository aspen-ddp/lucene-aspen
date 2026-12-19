package io.github.aspen_ddp.lucene

import io.github.aspen_ddp.lucene.impl.{Cancelled, CheckpointMeta, CheckpointView, FileEntry, FloorHeld, LeaseManager,
  LocalMirror, NrtCheckpoint, NrtChoice, Shown}
import org.apache.lucene.index.{CorruptIndexException, DirectoryReader, FilterDirectoryReader, IndexFileNames, IndexNotFoundException, LeafReader, SegmentInfos,
  SegmentReader, StandardDirectoryReader}
import org.apache.lucene.search.ReferenceManager
import org.apache.lucene.store.{AlreadyClosedException, BufferedChecksumIndexInput, ByteBuffersDataInput,
  ByteBuffersIndexInput}
import org.apache.lucene.util.IOUtils
import scribe.Logging

import java.io.{FileNotFoundException, IOException}
import java.nio.ByteBuffer
import java.nio.file.NoSuchFileException
import java.util.UUID
import java.util.concurrent.{ConcurrentHashMap, ExecutorService, ScheduledFuture, TimeUnit}
import scala.collection.mutable
import scala.concurrent.duration.FiniteDuration
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal
import scala.util.{Failure, Success}

/** The reader side of near-real-time visibility: a `ReferenceManager` whose reader shows the newer of the index's
  * newest commit and its NRT checkpoint (published by an `AspenNrtPublisher`), so it sees uncommitted documents.
  *
  * A refresh reads the newest commit's generation and the checkpoint record, chooses with `NrtChoice`, and opens the
  * winner reusing the current reader's unchanged segment readers, then warms its new segments (`Prewarm`) before showing
  * it. A checkpoint is opened through its writer epoch's `CheckpointView`, so its files are read by the entries the
  * record names. A checkpoint one of whose files is gone is skipped for good and the refresh starts again, which then
  * shows a newer checkpoint or the newest commit; a second gone file in one refresh keeps the current reader, and the
  * next refresh retries. `lastRefreshKeptBehind` tells whether the last refresh kept its reader so, short of a newer
  * point (this, or the mirror-mode waits below), rather than because nothing newer exists. The constructor fails if
  * nothing can be opened: `IndexNotFoundException` with neither a commit nor a usable checkpoint. Other failures
  * propagate.
  *
  * Over a mirror-mode directory the newest commit is the file table's, and a refresh shows a winner only once it is
  * local: a commit once the mirror shows it (the refresh starts its download), a checkpoint once the refresh has
  * downloaded its files. Until then the current reader stays; a download that fails but for a gone file (cancelled,
  * say) is tried again at the next refresh. A winner is shown at once instead, reading remotely what is not local, with
  * its download started in the background: with `MirrorOptions.showBeforeLocal`; while the free-space floor holds the
  * download back (a commit once the mirror, held, shows it; a checkpoint whose download fails `FloorHeld`), as the
  * floor makes reads remote, never stale; and by the constructor, which never waits for a download. A background or
  * held checkpoint download that fails is restarted on its own after the mirror's back-off while the checkpoint is
  * shown and not local. A commit is shown once the refresh's `listAll` has made the mirror show it. A checkpoint's
  * local copies are held from the sweep while it downloads and while a reader on it is open. `waitUntilLocal` waits
  * until the point shown is local.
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

  /** The view of each writer epoch whose checkpoint files are held; dropped once it holds none. Guarded by `this` */
  private val views = mutable.HashMap.empty[Long, CheckpointView]

  /** Tests: how many writer epochs have a view holding files */
  private[lucene] def heldViews: Int = synchronized(views.size)

  /** Mirror mode: the release of each hold on local copies, of a checkpoint downloading or opening or shown by a reader
    * still open. Released by that reader's closed listener, at once if no reader opens, and all by `afterClose`
    */
  private val localHolds = ConcurrentHashMap.newKeySet[() => Unit]()

  /** Whether `directory` mirrors the index locally: a checkpoint is then shown only once its files are local */
  private val mirrored = directory.options.mirror.isDefined

  /** Whether the mirror shows points before they are local (`MirrorOptions.showBeforeLocal`): so does this manager */
  private val showFirst = directory.options.mirror.exists(_.showBeforeLocal)

  /** Mirror mode: the file ids of the point each reader shows, a checkpoint's from when it opened, a commit's from
    * when `waitUntilLocal` first asks; until the reader is closed
    */
  private val pointIds = new ConcurrentHashMap[DirectoryReader, Set[UUID]]()

  /** A checkpoint's download started in the background (with `showFirst`), or held by the floor; `failures`: how many
    * downloads of the same checkpoint failed in a row just before it
    */
  private final case class Download(key: (Long, Long), files: Seq[(String, FileEntry)], result: Future[Unit],
                                    failures: Int)

  /** The download of the newest checkpoint shown before it was local, which `waitUntilLocal` restarts if it failed, and
    * which is restarted on its own after the mirror's back-off
    */
  @volatile private var checkpointDownload: Option[Download] = None

  /** The restart scheduled for a failed `checkpointDownload`, at most one. Guarded by `restartLock` */
  private var pendingRestart: Option[ScheduledFuture[?]] = None
  private val restartLock = new Object

  @volatile private var managerClosed = false

  /** Whether a checkpoint download held back by the free-space floor has been logged at info since the last checkpoint
    * download that succeeded: later holds log at debug, so a hold is not logged at every refresh
    */
  @volatile private var floorHoldLogged = false

  /** Tests: how many holds on local copies are taken */
  private[lucene] def heldLocal: Int = localHolds.size

  /** Tests: how many checkpoints were skipped */
  private[lucene] def skippedCount: Int = synchronized(skips)

  /** Tests: runs before the warmer opens each file (tests delay opens there) */
  @volatile private[lucene] var beforeWarmOpen: String => Unit = _ => ()

  @volatile private var lastWarmReport: Option[WarmReport] = None

  @volatile private var keptBehind = false

  /** Whether the last refresh that returned kept the current reader although it found a newer point it could not show
    * yet: a second gone file in one refresh, or in mirror mode a point not yet local (a commit the mirror does not show
    * yet, a checkpoint whose download has not finished or failed). The next refresh tries again. False after a refresh
    * that showed the newest point or found nothing newer, and before the first refresh. A caller that must know its
    * refresh reached the newest point (to answer a waiter, say) reads it after the refresh, under the same refresh
    */
  def lastRefreshKeptBehind: Boolean = keptBehind

  /** Tests: what the newest warm did */
  private[lucene] def lastWarm: Option[WarmReport] = lastWarmReport

  // Declared last: the constructor's open uses the fields above
  current = openNewest(None).getOrElse:
    throw new IndexNotFoundException(s"No commit or usable NRT checkpoint in $directory")

  override protected def refreshIfNeeded(old: DirectoryReader): DirectoryReader =
    openNewest(Some(old)).orNull

  override protected def decRef(reference: DirectoryReader): Unit = reference.decRef()

  override protected def tryIncRef(reference: DirectoryReader): Boolean = reference.tryIncRef()

  override protected def getRefCount(reference: DirectoryReader): Int = reference.getRefCount

  /** Releases every hold on local copies: a reader still acquired reads its files on, remotely once they are gone */
  override protected def afterClose(): Unit =
    managerClosed = true
    restartLock.synchronized:
      pendingRestart.foreach(_.cancel(false))
      pendingRestart = None
    localHolds.asScala.toVector.foreach: release =>
      localHolds.remove(release)
      release()

  /** A reader on the newest commit or checkpoint if it is not what `old` shows, else `None`. With no `old` reader (the
    * constructor) a second gone file is thrown rather than giving `None`
    */
  private def openNewest(old: Option[DirectoryReader]): Option[DirectoryReader] =
    val shown = old.flatMap(r => Option(sources.get(r)))
    var attempts = 0
    var result: Option[DirectoryReader] = None
    var done = false
    // Whether a newer point was found but not shown
    var behind = false
    while !done do
      val newestCommit = directory.newestCommitGeneration()
      val record = directory.readCheckpoint()
      val meta = record.map(r => CheckpointMeta(r.epoch, r.version, r.baseGeneration))
      NrtChoice.choose(shown, newestCommit, meta, skippedNow()) match
        case None => done = true
        case Some(target) =>
          // What is being opened: the target, or the newest commit the constructor falls back to
          var opening = target
          def openCommitOf(generation: Long): Option[(DirectoryReader, Shown)] =
            commitToOpen(generation, old.isEmpty).map: g =>
              opening = Shown.Commit(g)
              openCommit(g, old) -> opening
          try
            val opened = target match
              case Shown.Commit(generation) => openCommitOf(generation)
              case checkpoint @ Shown.Checkpoint(epoch, version, _) =>
                openCheckpoint(record.get, old) match
                  case Right(reader) => Some(reader -> checkpoint)
                  case Left(failure) =>
                    // Only a refresh waits for a download: the constructor shows the checkpoint at once
                    logger.info(s"Keeping the current reader of $directory: NRT checkpoint ($epoch, $version) is " +
                      s"not local, the next refresh tries again ($failure)")
                    None
            opened.foreach((reader, _) => warm(reader, old))
            opened.foreach((reader, shown) =>
              val ids = shown match
                case Shown.Checkpoint(_, _, _) if mirrored => record.map(_.files.map(_._2.fileId).toSet)
                case _ => None
              track(reader, shown, ids))
            result = opened.map(_._1)
            behind = opened.isEmpty
            done = true
          catch
            case e: IOException if isGone(e) =>
              opening match
                case Shown.Checkpoint(epoch, version, _) =>
                  logger.info(s"Skipping NRT checkpoint ($epoch, $version) of $directory: a file is gone ($e)")
                  skip(epoch, version)
                case Shown.Commit(generation) =>
                  logger.info(s"Commit $generation of $directory is gone ($e)")
              attempts += 1
              if attempts == 2 then
                if old.isEmpty then throw e
                logger.info(s"Keeping the current reader of $directory: two files were gone in one refresh")
                behind = true
                done = true
    if old.isDefined then keptBehind = behind
    result

  /** Warms `reader`'s new segments before it is shown, within the directory's `prewarm` bounds. Warming swallows its
    * failures, gone files included, but for `AlreadyClosedException`: then `reader` is closed, which releases what it
    * holds (a checkpoint's names and local copies), and the exception propagates
    */
  private def warm(reader: DirectoryReader, old: Option[DirectoryReader]): Unit =
    try lastWarmReport = Some(Prewarm.run(reader, old, directory.options.prewarm, beforeWarmOpen))
    catch
      case e: Throwable =>
        IOUtils.closeWhileHandlingException(reader)
        throw e

  /** The commit to open when `generation` is the newest: itself, unless the mirror does not show it yet. Then the
    * mirror is told to download it (by `listAll`), which shows it at once with `showFirst` or while the floor holds the
    * mirror's downloads back, so it is opened; otherwise the current reader stays (`None`), and the constructor, which
    * has none to keep, opens it at once, reading remotely what is not yet local
    */
  private def commitToOpen(generation: Long, constructing: Boolean): Option[Long] =
    def shown = directory.shownCommitGeneration.exists(_ >= generation)
    if !mirrored || shown then Some(generation)
    else
      directory.listAll() // starts or advances the download of the newest commit
      Option.when(constructing || shown)(generation)

  /** Opens commit `generation` in the directory itself */
  private def openCommit(generation: Long, old: Option[DirectoryReader]): DirectoryReader =
    val infos = SegmentInfos.readCommit(directory,
      IndexFileNames.fileNameFromGeneration(IndexFileNames.SEGMENTS, "", generation))
    StandardDirectoryReader.open(directory, infos, reusable(old, infos), null, executor.orNull)

  /** Opens `record`'s point; in mirror mode only once its files are local, else the download's failure (`Left`). At
    * once with `showFirst` and in the constructor (no `old`), its download started in the background (which holds the
    * files until it ends), and at once too if the download fails `FloorHeld`. Its local copies are held from before the
    * download until the reader opened is closed, or at once if none is. A gone file is thrown
    */
  private def openCheckpoint(record: NrtCheckpoint, old: Option[DirectoryReader]): Either[Throwable, DirectoryReader] =
    if !mirrored then Right(openView(record, old))
    else
      val held = directory.holdLocal(record.files.map(_._2.fileId).toSet)
      localHolds.add(held)
      val release = () =>
        localHolds.remove(held)
        held()
      try
        val failure =
          if showFirst || old.isEmpty then
            startDownload(record)
            None
          else
            downloadFailure(record) match
              case Some(f: FloorHeld) =>
                // Shown at once, read remotely: the floor makes reads remote, never stale. The download is restarted
                // after a back-off, or by `waitUntilLocal`, as a background one that failed is
                val key = (record.epoch, record.version)
                val held = Download(key, record.files, Future.failed(f), failuresBefore(key))
                checkpointDownload = Some(held)
                logFloorHold(key, f)
                scheduleRestart(held)
                None
              case other => other
        failure match
          case None =>
            val reader = openView(record, old)
            reader.getReaderCacheHelper.addClosedListener(_ => release())
            Right(reader)
          case Some(failure) =>
            release()
            Left(failure)
      catch
        case e: Throwable =>
          release()
          throw e

  /** Starts the download of `record`'s files in the background; its failure is logged, and it is restarted after a
    * back-off (`scheduleRestart`) or by `waitUntilLocal`. `AlreadyClosedException` if the directory is closed
    */
  private def startDownload(record: NrtCheckpoint): Unit =
    startDownload((record.epoch, record.version), record.files)

  private def startDownload(key: (Long, Long), files: Seq[(String, FileEntry)]): Unit =
    val failures = failuresBefore(key)
    val result = directory.downloadLocal(files)
    val download = Download(key, files, result, failures)
    checkpointDownload = Some(download)
    result.onComplete {
      case Success(_) => floorHoldLogged = false
      case Failure(e: Cancelled) =>
        logger.info(s"The download of NRT checkpoint $key of $directory was cancelled; it is read remotely: $e")
      case Failure(f: FloorHeld) =>
        logFloorHold(key, f)
        scheduleRestart(download)
      case Failure(e) =>
        logger.info(s"The download of NRT checkpoint $key of $directory failed; it is read remotely: $e")
        scheduleRestart(download)
    }(using ExecutionContext.parasitic)

  /** How many downloads of checkpoint `key` failed in a row, as `checkpointDownload` says */
  private def failuresBefore(key: (Long, Long)): Int =
    checkpointDownload.filter(d => d.key == key && d.result.value.exists(_.isFailure)).fold(0)(_.failures + 1)

  /** Schedules a restart of the failed `download` after the mirror's back-off for its failures in a row, on the
    * process's shared timer, replacing any restart pending. Nothing if the manager closed or `download` is no longer
    * the newest
    */
  private def scheduleRestart(download: Download): Unit =
    val delay = LocalMirror.retryDelay(download.failures + 1)
    restartLock.synchronized:
      if !managerClosed && checkpointDownload.exists(_ eq download) then
        pendingRestart.foreach(_.cancel(false))
        // Off the timer's thread and the directory's context, as the mirror's retries run
        val restart: Runnable = () => LocalMirror.retryContext.execute(() => restartIfStillShown(download))
        pendingRestart = Some(LeaseManager.timer.schedule(restart, delay.toNanos, TimeUnit.NANOSECONDS))

  /** Restarts the failed `download`, unless the manager closed, another download replaced it, the checkpoint is no
    * longer shown, or its files are local
    */
  private def restartIfStillShown(download: Download): Unit =
    def shown: Boolean =
      try
        val reader = acquire()
        try Option(sources.get(reader)).exists:
          case Shown.Checkpoint(epoch, version, _) => (epoch, version) == download.key
          case _ => false
        finally release(reader)
      catch case _: AlreadyClosedException => false
    try
      if !managerClosed && checkpointDownload.exists(_ eq download) && shown &&
        !directory.isLocal(download.files.map(_._2.fileId).toSet)
      then startDownload(download.key, download.files)
    catch case NonFatal(e) => logger.debug(s"Could not restart the download of NRT checkpoint ${download.key}: $e")

  /** Logs a checkpoint download held back by the floor: at info once per hold, at debug until a download succeeds */
  private def logFloorHold(key: (Long, Long), f: FloorHeld): Unit =
    val message = s"The free-space floor of ${f.floor} bytes holds the download of NRT checkpoint $key of $directory " +
      s"back (${f.usable} bytes usable, ${f.reserved} reserved by downloads in flight); points are shown at once " +
      s"until downloads resume, their files read remotely"
    if floorHoldLogged then logger.debug(message)
    else
      floorHoldLogged = true
      logger.info(message)

  /** Waits, up to `timeout`, until the files of the point this manager shows (a commit or checkpoint) are all local;
    * whether they are. If a newer point is shown while it waits, it waits for that one. True at once over a directory
    * in remote mode. False when `timeout` passes, at once while the mirror's latest download (or the shown
    * checkpoint's) is held back by the free-space floor, and once the manager or its directory closes: it never throws
    * for these. A checkpoint download that failed is started again. Polls on the calling thread
    */
  def waitUntilLocal(timeout: FiniteDuration): Boolean =
    if !mirrored then true
    else
      // Read and written on the caller's thread only: the wait polls on it
      var shown: Option[Shown] = None
      def point(): Option[Set[UUID]] =
        val reader =
          try acquire()
          catch case _: AlreadyClosedException => return None
        try
          shown = Option(sources.get(reader))
          Option(pointIds.get(reader)).orElse:
            shown.flatMap:
              case Shown.Commit(generation) =>
                val ids = commitIds(reader, generation)
                ids.foreach(pointIds.put(reader, _))
                ids
              case _ => None
        finally release(reader)
      def shownDownload: Option[Download] =
        shown.flatMap:
          case Shown.Checkpoint(epoch, version, _) => checkpointDownload.filter(_.key == (epoch, version))
          case _ => None
      def heldBack(): Boolean =
        shownDownload.exists(_.result.value.exists(_.failed.toOption.exists(_.isInstanceOf[FloorHeld])))
      def restartFailed(): Unit =
        shownDownload.filter(_.result.value.exists(_.isFailure)).foreach(d => startDownload(d.key, d.files))
      // A checkpoint download that failed, the floor included, is tried again first
      try
        point()
        restartFailed()
      catch case NonFatal(e) => logger.debug(s"Could not restart a checkpoint download of $directory: $e")
      directory.waitUntilLocal(timeout, () => point(), () => heldBack(), () => restartFailed())

  /** The file ids of commit `generation`, which `reader` shows: the mirror's if it shows that commit, else looked up by
    * the reader's names; `None` if one is gone
    */
  private def commitIds(reader: DirectoryReader, generation: Long): Option[Set[UUID]] =
    directory.shownCommitFiles match
      case Some((g, ids)) if g == generation => Some(ids)
      case _ =>
        val names = AspenNrtReaderManager.segmentInfos(reader).files(true).asScala
        try Some(directory.lookupEntries(names).values.map(_.fileId).toSet)
        catch case _: NoSuchFileException => None

  /** Mirror mode: makes `record`'s files local; the failure if the download failed but for a gone file (`Cancelled`,
    * say), which the next refresh tries again. A gone file is thrown, so the checkpoint is skipped; so is
    * `AlreadyClosedException`, so a refresh racing the directory's close fails as Lucene expects
    */
  private def downloadFailure(record: NrtCheckpoint): Option[Throwable] =
    try
      directory.ensureLocal(record.files)
      floorHoldLogged = false
      None
    catch
      case e: IOException if isGone(e) => throw e
      case e: AlreadyClosedException => throw e
      case NonFatal(e) => Some(e)

  /** Opens `record`'s point through its epoch's view, which resolves its names to the entries it records. The record's
    * names are held while it opens; then each new segment reader holds its own files until it is closed
    */
  private def openView(record: NrtCheckpoint, old: Option[DirectoryReader]): DirectoryReader =
    val view = holdFiles(record.epoch, record.files)
    try
      val bytes = new ByteBuffersDataInput(java.util.List.of(ByteBuffer.wrap(record.segmentInfos)))
      val input = new BufferedChecksumIndexInput(new ByteBuffersIndexInput(bytes, s"NRT checkpoint of $directory"))
      // The header's suffix is the point's own generation, not its base commit's
      val infos = SegmentInfos.readCommit(view, input, record.generation)
      val reused = reusable(old, infos)
      val reader = StandardDirectoryReader.open(view, infos, reused, null, executor.orNull)
      val before = Option(reused).map(_.asScala.toVector).getOrElse(Vector.empty)
      val entries = record.files.toMap
      try
        reader.leaves().asScala.map(_.reader()).foreach:
          case sr: SegmentReader if sr.getSegmentInfo.info.dir.eq(view) && !before.exists(_.eq(sr)) =>
            val names = sr.getSegmentInfo.files().asScala.toVector
            holdFiles(record.epoch, names.map(n => n -> entries(n)))
            sr.getReaderCacheHelper.addClosedListener(_ => releaseFiles(view, names))
          case _ => ()
      catch
        case e: Throwable =>
          IOUtils.closeWhileHandlingException(reader)
          throw e
      reader
    finally releaseFiles(view, record.files.map(_._1))

  /** Holds `files` in the view of `epoch`, making the view if there is none */
  private def holdFiles(epoch: Long, files: Iterable[(String, FileEntry)]): CheckpointView = synchronized:
    val view = views.getOrElseUpdate(epoch, new CheckpointView(directory, epoch))
    view.hold(files)
    view

  /** Releases `names` in `view`; a view left holding nothing is dropped */
  private def releaseFiles(view: CheckpointView, names: Iterable[String]): Unit = synchronized:
    if view.release(names) && views.get(view.epoch).exists(_.eq(view)) then views.remove(view.epoch)

  /** The segment readers of `old` that `infos` may reuse: those of a segment of `infos` with the same name and id
    * (after a takeover a name may stand for another segment, which Lucene refuses to reopen), and either in the same
    * `Directory` or with the same deletes and field infos (Lucene reopens a reader with new ones only in its own
    * `Directory`). Any other segment is opened anew
    */
  private def reusable(old: Option[DirectoryReader], infos: SegmentInfos): java.util.List[LeafReader] =
    old match
      case None => null
      case Some(reader) =>
        val segments = infos.asList().asScala.map(c => c.info.name -> c).toMap
        def reuses(sr: SegmentReader): Boolean =
          val was = sr.getSegmentInfo
          segments.get(sr.getSegmentName).exists: now =>
            java.util.Arrays.equals(now.info.getId, was.info.getId) &&
              (was.info.dir.eq(now.info.dir) ||
                (was.getDelGen == now.getDelGen && was.getFieldInfosGen == now.getFieldInfosGen))
        reader.leaves().asScala.map(_.reader()).collect:
          case sr: SegmentReader if reuses(sr) => sr: LeafReader
        .asJava

  /** Whether `e` reports a file that is gone: as thrown, or as the cause of a `CorruptIndexException`. Lucene 10.6
   *  wraps a `.si` file it cannot open in `CorruptSegmentInfoException`, a `CorruptIndexException`; 10.5 throws the
   *  cause itself. Matching on the superclass, which both have, keeps the library running on both */
  private def isGone(e: IOException): Boolean =
    def missing(t: Throwable): Boolean = t.isInstanceOf[NoSuchFileException] || t.isInstanceOf[FileNotFoundException]
    e match
      case c: CorruptIndexException => missing(c.getCause)
      case other => missing(other)

  private def track(reader: DirectoryReader, shown: Shown, ids: Option[Set[UUID]]): Unit =
    sources.put(reader, shown)
    ids.foreach(pointIds.put(reader, _))
    reader.getReaderCacheHelper.addClosedListener: _ =>
      sources.remove(reader)
      pointIds.remove(reader)

  private def skippedNow(): Set[(Long, Long)] = synchronized(skipped.toSet)

  private def skip(epoch: Long, version: Long): Unit = synchronized:
    if skipped.add((epoch, version)) then
      skips += 1
      while skipped.size > AspenNrtReaderManager.MaxSkipped do skipped -= skipped.head

object AspenNrtReaderManager:
  /** The `SegmentInfos` that `reader` shows: of the `StandardDirectoryReader` under any `FilterDirectoryReader`s, so of
    * a reader this manager acquired, its user data (a checkpoint's include what the publisher's function added) among
    * them. `IllegalArgumentException` for any other reader. The infos belong to the reader: do not change them
    */
  def segmentInfos(reader: DirectoryReader): SegmentInfos =
    var r = reader
    while r.isInstanceOf[FilterDirectoryReader] do r = r.asInstanceOf[FilterDirectoryReader].getDelegate
    r match
      case s: StandardDirectoryReader => s.getSegmentInfos
      case other => throw new IllegalArgumentException(s"No SegmentInfos in a ${other.getClass.getName}")

  /** How many skipped checkpoints a manager remembers */
  val MaxSkipped = 64
