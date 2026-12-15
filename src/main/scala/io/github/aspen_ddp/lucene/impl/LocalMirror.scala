package io.github.aspen_ddp.lucene.impl

import com.github.blemale.scaffeine.{Cache, Scaffeine}
import io.github.aspen_ddp.lucene.{AspenIndex, DirectoryOptions, MirrorOptions}
import org.apache.lucene.index.{IndexFileNames, SegmentInfos}
import org.apache.lucene.store.{Directory, FilterIndexInput, IOContext, IndexInput, IndexOutput, Lock,
  MemorySegmentAccessInput, RandomAccessInput, ReadOnceHint}
import scribe.Logging

import java.io.IOException
import java.nio.file.NoSuchFileException
import java.util.concurrent.{ConcurrentHashMap, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean
import java.util.{Optional, UUID}
import scala.concurrent.duration.{Duration, FiniteDuration}
import scala.concurrent.{Await, ExecutionContext, Future, blocking}
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal
import scala.util.{Failure, Success}

/** The commit a mirror directory shows: its `segments_N`, generation, and the file id of every name it uses
  * (`segments_N` included); `entries` are those names' entries as listed when the commit was parsed, by which a name
  * that is not local is read remotely
  */
final case class ShownCommit(segmentsName: String, generation: Long, files: Map[String, UUID],
                             entries: Map[String, FileEntry] = Map.empty)

/** A file the parse view needs that is not local yet */
private[impl] final class NotLocal(val name: String, val entry: FileEntry) extends IOException(s"$name is not local")

/** The local mirror of an `AspenDirectory` in mirror mode: which commit the directory shows, the blocking sync at
  * open, background downloads of the newest commit (one target at a time), and local inputs. See "Local mirror mode"
  * in docs/Design.md
  */
final class LocalMirror(index: AspenIndex, table: FileTable, leases: LeaseManager, options: DirectoryOptions,
                        mirror: MirrorOptions)(using ExecutionContext) extends Logging:

  // Created by start(): the store takes the OS lock on the mirror directory
  @volatile private var storeRef: LocalStore = null
  @volatile private var downloaderRef: Downloader = null

  /** Tests: forwarded to the Downloader's `beforeFile`, read at every file */
  @volatile private[lucene] var beforeFile: UUID => Unit = _ => ()

  /** Tests: forwarded to the LocalStore's `beforeTempWrite`, read at every local write */
  @volatile private[lucene] var beforeTempWrite: () => Unit = () => ()

  /** Tests: runs in `listAll` right after the table listing (so before the sweep), given the file ids it lists */
  @volatile private[lucene] var afterListing: Set[UUID] => Unit = _ => ()

  /** Tests: the clock that times the back-off of a failed target */
  @volatile private[lucene] var nanoTime: () => Long = () => System.nanoTime()

  /** Tests: runs `retry` once `delay` has passed; the cancel of it. By default on the process's shared timer (a daemon
    * thread nothing needs to stop), whose thread `retry` never blocks
    */
  @volatile private[lucene] var scheduleRetry: (FiniteDuration, () => Unit) => (() => Unit) = (delay, retry) =>
    val f = LeaseManager.timer.schedule((() => retry()): Runnable, delay.toNanos, TimeUnit.NANOSECONDS)
    () => f.cancel(false)

  /** Tests: files whose download began; 0 before start */
  private[lucene] def downloadsStarted: Long =
    val d = downloaderRef
    if d == null then 0L else d.downloadsStarted

  /** Bytes of complete local files plus bytes written so far to downloads in flight; 0 before start */
  private[lucene] def localBytes: Long =
    val s = storeRef
    if s == null then 0L else s.localBytes

  def store: LocalStore =
    val s = storeRef
    if s == null then throw new IllegalStateException("The mirror is not started")
    s

  def downloader: Downloader =
    val d = downloaderRef
    if d == null then throw new IllegalStateException("The mirror is not started")
    d

  private val closed = new AtomicBoolean(false)

  /** Parsed commits: the names of a commit's files, by the file id of its `segments_N` */
  private val parsed: Cache[UUID, Vector[String]] = Scaffeine().maximumSize(64).build[UUID, Vector[String]]()

  /** Open local inputs, by file id */
  private val opens = new ConcurrentHashMap[UUID, Integer]()

  /** Switching inputs waiting for their file to become local, by file id: told, and dropped, when it does */
  private val waiting = new ConcurrentHashMap[UUID, Set[SwitchState]]()

  /** Holds by file id (see `hold`), counted. Changed under `removal` */
  private val holds = new ConcurrentHashMap[UUID, Integer]()

  // Which commit is shown and which is downloading. Guarded by `state`; no I/O and no waiting while it is held
  private val state = new Object
  /** Serializes removing a local file with protecting one (a target's download call, a commit becoming shown by
    * `listAll`), so a file is never removed between its protection being checked and its removal. Taken before
    * `state`, never inside it; held only for local file operations, never while waiting on Aspen
    */
  private val removal = new Object
  @volatile private var shownCommit: Option[ShownCommit] = None
  /** The generation of the newest commit made fully local (-1: none). Without the serve-first options it is the shown
    * commit's; with them the shown commit may be newer, and is the download target until it is local
    */
  private var localGeneration = -1L
  /** The target being downloaded */
  private var running: Option[Target] = None
  /** The newest commit wanted while an older target runs: started when that one ends */
  private var wanted: Option[(String, Long, Map[String, FileEntry])] = None
  /** The last target that failed, while its generation is the newest wanted: it is not started again before
    * `retryAt` (by `nanoTime`)
    */
  private var failedTarget: Option[LocalMirror.Failed] = None
  /** The retry scheduled for `failedTarget`, with its cancel: at most one per mirror */
  private var pendingRetry: Option[(LocalMirror.Failed, () => Unit)] = None

  def shown: Option[ShownCommit] = shownCommit

  @volatile private var held = false
  /** Whether a hold has been logged at info since the last target that succeeded: later holds log at debug */
  @volatile private var holdLogged = false

  /** The newest generation whose show-before-local parse failure was logged at warn: later failures of it log at debug
    */
  @volatile private var parseWarned = -1L

  /** Whether the latest target's download was held back by the free-space floor (`MirrorOptions.minFreeBytes`). The
    * mirror retries it itself after the failure back-off, and it clears once a target ends otherwise. While it holds, a
    * refresh shows a newer commit at once, reading remotely, whatever `showBeforeLocal` says: the floor makes reads
    * remote, never stale
    */
  def heldByFloor: Boolean = held

  /** Tests: whether a target is downloading */
  private[lucene] def downloading: Boolean = state.synchronized(running.isDefined)

  private def list(): Vector[(String, FileEntry)] =
    Blocking.await(table.list(), options.ioTimeout * 2, s"listing files of ${index.name}")

  /** Waits for a download. Not bounded as a whole: every Aspen step of a download is bounded by `ioTimeout` */
  private def waitFor[T](f: Future[T], what: String): T =
    try Await.result(f, Duration.Inf)
    catch
      case e: InterruptedException =>
        Thread.currentThread().interrupt()
        throw new IOException(s"Interrupted: $what", e)

  /** The generation of a `segments_N` name; None for any other name */
  private def segmentsGeneration(name: String): Option[Long] = LocalMirror.segmentsGeneration(name)

  private def isSegments(name: String): Boolean = segmentsGeneration(name).isDefined

  /** The newest `segments_N` of a listing and its generation */
  private def newest(listing: Iterable[String]): Option[(String, Long)] =
    listing.flatMap(n => segmentsGeneration(n).map(n -> _)).maxByOption(_._2)

  private def generationOf(c: Option[ShownCommit]): Long = c.fold(-1L)(_.generation)

  /** Parses commit `name` through a view of `listing` that reads local files, and either fails `NotLocal` for the first
    * file it needs that is not local or, with `remote`, reads that file from Aspen. A name of the commit missing from
    * the listing is `NoSuchFileException`
    */
  private def parse(name: String, generation: Long, listing: Map[String, FileEntry],
                    remote: Boolean = false): ShownCommit =
    val segments = listing.getOrElse(name, throw new NoSuchFileException(name))
    val names = parsed.getIfPresent(segments.fileId).getOrElse:
      val files = SegmentInfos.readCommit(new ParseView(listing, remote), name).files(true).asScala.toVector
      parsed.put(segments.fileId, files)
      files
    val entries = names.map(n => n -> listing.getOrElse(n, throw new NoSuchFileException(n))).toMap
    ShownCommit(name, generation, entries.view.mapValues(_.fileId).toMap, entries)

  private def isComplete(c: ShownCommit): Boolean = c.files.values.forall(store.isLocal)

  /** Makes commit `name` local through `download`, asynchronously: parses it from local files, downloads each file the
    * parse lacks (`segments_N`, then its `.si` files one by one) and parses again, then downloads all its files. No
    * thread waits on a future, so it cannot starve a bounded pool. A file still not local after its download fails it
    */
  private def sync(name: String, generation: Long, listing: Map[String, FileEntry],
                   download: Seq[(String, FileEntry)] => Future[Unit],
                   lastMissing: Option[String] = None): Future[ShownCommit] =
    Future(blocking(parse(name, generation, listing))).transformWith:
      case Success(c) => download(entries(c, listing)).map(_ => c)
      case Failure(n: NotLocal) if lastMissing.contains(n.name) =>
        Future.failed(new IOException(s"${n.name} of ${index.name} is still not local after its download"))
      case Failure(n: NotLocal) =>
        download(Seq(n.name -> n.entry)).flatMap(_ => sync(name, generation, listing, download, Some(n.name)))
      case Failure(e) => Future.failed(e)

  private def entries(c: ShownCommit, listing: Map[String, FileEntry]): Seq[(String, FileEntry)] =
    c.files.keys.toSeq.map(n => n -> listing.getOrElse(n, throw new NoSuchFileException(n)))

  /** Shows the newest commit: with `waitOnOpen`, once it is local, blocking until then; without, at once, parsed from
    * the local copies of the files parsing needs and Aspen for the rest, and the commit made the download target if it
    * is not local. Drops local files whose length differs from their entry first
    */
  def start(): Unit =
    val s = LocalStore.open(mirror.path, index.id)
    s.beforeTempWrite = () => beforeTempWrite()
    storeRef = s
    val d = new Downloader(index, table, leases, s, options, mirror.downloadParallelism, mirror.minFreeBytes,
      onLocal = fileLocal)
    d.beforeFile = id =>
      LocalMirror.beforeAnyFile(id)
      beforeFile(id)
    downloaderRef = d
    val seenBefore = s.localIds()
    var listing = list()
    val dropped = s.dropMismatched(listing.collect {
      case (_, e) if e.state == FileState.Complete => e.fileId -> e.length
    }.toMap)
    if dropped.nonEmpty then
      logger.info(s"Mirror of ${index.name}: ${dropped.size} local files had the wrong length and were dropped")
    var failedBefore: Option[String] = None
    var done = false
    while !done do
      newest(listing.map(_._1)) match
        case None => done = true
        case Some((name, generation)) =>
          val map = listing.toMap
          try
            if mirror.waitOnOpen then
              // On the caller's thread: the downloads run on the pool, and no pool thread waits on them
              val c = waitFor(sync(name, generation, map, d.ensureLocal), s"downloading $name of ${index.name}")
              state.synchronized:
                shownCommit = Some(c)
                localGeneration = c.generation
            else
              // No download is waited for: the files parsing needs that are not local are read remotely (they are
              // small, and the floor may hold their download back), and the commit downloads in the background
              val c = parse(name, generation, map, remote = true)
              val local = isComplete(c)
              state.synchronized:
                shownCommit = Some(c)
                if local then localGeneration = c.generation
              if !local then want(name, generation, map)
            done = true
          catch
            case e: NoSuchFileException if !failedBefore.contains(name) =>
              // The writer moved on: start again with the then-newest commit. The same commit failing twice is real
              logger.info(s"Mirror of ${index.name}: $name lost a file while it downloaded (${e.getMessage}), retrying")
              failedBefore = Some(name)
              listing = list()
    // seenBefore was taken before the first listing, so before the last one too
    sweepQuietly(seenBefore, listing.map(_._2.fileId).toSet)

  /** The table's names, sorted. Not `locked`: every `segments_N` but the shown one is hidden, and the shown commit's
    * names are listed even if they are gone from the table. Either way, the newest commit is made shown if it is
    * complete locally, or else downloaded in the background
    */
  def listAll(locked: Boolean): Array[String] =
    // Taken before the listing: a file completed after the listing began is never swept by this call
    val seenBefore =
      try Some(store.localIds())
      catch
        case NonFatal(e) =>
          logger.warn(s"Mirror of ${index.name}: could not list the local files, skipping the sweep: $e")
          None
    val listing = list()
    val listed = listing.map(_._2.fileId).toSet
    afterListing(listed)
    advance(listing.toMap)
    val names = listing.map(_._1)
    val result =
      if locked then names.sorted.toArray
      else
        val c = shownCommit
        val visible = names.filter(n => !isSegments(n) || c.exists(_.segmentsName == n))
        (visible ++ c.toSeq.flatMap(_.files.keys)).distinct.sorted.toArray
    seenBefore.foreach(seen => sweepQuietly(seen, listed))
    result

  /** The sweep, its failures logged and never thrown */
  private def sweepQuietly(seenBefore: Set[UUID], listed: Set[UUID]): Unit =
    try
      val removed = sweep(seenBefore, listed)
      if removed.nonEmpty then logger.debug(s"Mirror of ${index.name}: swept ${removed.size} local files")
    catch case NonFatal(e) => logger.warn(s"Mirror of ${index.name}: the sweep failed: $e")

  /** Removes the local files the index no longer needs; returns their ids. An id is removed only if it was seen locally
    * before the listing `listed` began (`seenBefore`), is not in that listing, is not used by the shown commit or the
    * running target, and no input of this directory has it open. Checked per id at removal time, under `removal`
    */
  private[lucene] def sweep(seenBefore: Set[UUID], listed: Set[UUID]): Set[UUID] =
    if closed.get() then Set.empty
    else
      val candidates = seenBefore -- listed
      candidates.filter: id =>
        try removeIfUnused(id)
        catch
          case NonFatal(e) =>
            logger.warn(s"Mirror of ${index.name}: could not remove the local copy of $id: $e")
            false

  /** Whether the shown commit or the running target uses `id`, or it is held. Under `state` */
  private def inUse(id: UUID): Boolean = state.synchronized:
    shownCommit.exists(_.files.values.exists(_ == id)) || running.exists(_.uses(id)) || holds.containsKey(id)

  /** Keeps the local copies of `ids` from the sweep and `deleteFile` until the returned function is called (once; later
    * calls do nothing). Holds are counted per id, and work with or without `write.lock`. Nothing frees them but their
    * release: a holder that crashes takes the process, and the holds, with it
    */
  def hold(ids: Set[UUID]): () => Unit =
    removal.synchronized:
      ids.foreach(id => holds.merge(id, 1, (a, b) => a + b))
    val released = new AtomicBoolean(false)
    () =>
      if released.compareAndSet(false, true) then
        removal.synchronized:
          ids.foreach(id => holds.computeIfPresent(id, (_, n) => if n <= 1 then null else n - 1))

  /** Blocks until every file of `files` is local, holding them against the sweep while it downloads. `Cancelled` and
    * other failures propagate as thrown. Not bounded as a whole: every Aspen step of a download is bounded by
    * `ioTimeout`
    */
  def ensureLocal(files: Seq[(String, FileEntry)]): Unit =
    val release = hold(files.map(_._2.fileId).toSet)
    try waitFor(downloader.ensureLocal(files), s"downloading files of ${index.name}")
    finally release()

  /** Starts making `files` local in the background, holding their local copies from removal until the download ends
    * (the caller holds them on for as long as it reads them); the download's outcome
    */
  def download(files: Seq[(String, FileEntry)]): Future[Unit] =
    val release = hold(files.map(_._2.fileId).toSet)
    val f =
      try downloader.ensureLocal(files)
      catch case NonFatal(e) => Future.failed(e)
    f.onComplete(_ => release())
    f

  /** Looks at the newest commit as `listAll` does (showing it, or making it the target, or retrying a failed target
    * after its back-off), without listing names or sweeping
    */
  def refresh(): Unit =
    if !closed.get() then advance(list().toMap)

  /** Shows the newest commit of the table at once, local or not, if it is newer than the shown one: parsed as `start`
    * parses without `waitOnOpen` (local copies of the files parsing needs, Aspen for the rest) and made the download
    * target if it is not local, whatever `showBeforeLocal` is. For a directory that has just taken `write.lock`: no
    * other writer can commit while it holds the lock, so the newest commit is the one a writer here appends to, and
    * every reader of "the latest commit" through this directory sees it. Readers already open keep their commit. Throws
    * if the newest commit cannot be parsed, so that the caller never proceeds with an older commit shown
    */
  def showNewest(): Unit =
    if !closed.get() then
      val listing = list().toMap
      newest(listing.keys).foreach: (name, generation) =>
        if generation > state.synchronized(generationOf(shownCommit)) then
          val c = parse(name, generation, listing, remote = true)
          if !(isComplete(c) && showIfLocal(c)) then
            showBeforeLocal(c)
            want(name, generation, listing)

  /** Waits until every file id of `point()` is local, polling every `PollInterval` and calling `nudge` every
    * `NudgeInterval` while it waits; whether they are. `point` is asked at each poll, so the wait follows a point shown
    * meanwhile; `None` from it ends the wait with false. False once `timeout` has passed, at once while the latest
    * target is held back by the free-space floor or `heldBack()` holds, and once the mirror closes. Never throws: a
    * failure of `point` or `nudge` is logged, a failed `point` ends the wait with false
    */
  def waitUntilLocal(timeout: FiniteDuration, point: () => Option[Set[UUID]], heldBack: () => Boolean = () => false,
                     nudge: () => Unit = () => refresh()): Boolean =
    val deadline = timeout.fromNow
    var nextNudge = LocalMirror.NudgeInterval.fromNow
    var result: Option[Boolean] = None
    def ids(): Option[Set[UUID]] =
      try point()
      catch
        case NonFatal(e) =>
          logger.debug(s"Mirror of ${index.name}: the wait until local could not tell what is shown: $e")
          None
    while result.isEmpty do
      result =
        if closed.get() then Some(false)
        else ids() match
          case None => Some(false)
          case Some(wanted) if wanted.forall(store.isLocal) => Some(true)
          case _ if held || heldBack() || deadline.isOverdue() => Some(false)
          case _ =>
            if nextNudge.isOverdue() then
              try nudge()
              catch case NonFatal(e) => logger.debug(s"Mirror of ${index.name}: a refresh while waiting failed: $e")
              nextNudge = LocalMirror.NudgeInterval.fromNow
            try
              Thread.sleep(LocalMirror.PollInterval.min(deadline.timeLeft).toMillis.max(1))
              None
            catch
              case _: InterruptedException =>
                Thread.currentThread().interrupt()
                Some(false)
    result.get

  /** A local input for the file `entry` names if it is local, else `None`: the caller reads it remotely */
  def openLocalEntry(name: String, entry: FileEntry, context: IOContext): Option[IndexInput] =
    if store.isLocal(entry.fileId) then openLocal(name, entry.fileId, context) else None

  /** Removes the local copy of `id` unless it is in use or open; whether it was removed */
  private def removeIfUnused(id: UUID): Boolean = removal.synchronized:
    if inUse(id) || opens.containsKey(id) || !store.isLocal(id) then false
    else
      store.remove(id)
      true

  /** Looks at the newest commit of `listing`. A newer one than the shown commit is shown at once if it is complete
    * locally; else, with `showBeforeLocal`, while the shown commit is itself not local, or while the free-space floor
    * holds the latest target back (`heldByFloor`), shown at once anyway, parsed as `start` parses without
    * `waitOnOpen`, and made the download target; else made the target, shown once it is local. A shown commit that is
    * not local yet (its target failed, say) is made the target again, after the failure back-off
    */
  private def advance(listing: Map[String, FileEntry]): Unit =
    if !closed.get() then
      newest(listing.keys).foreach: (name, generation) =>
        val (shownGeneration, local) = state.synchronized((generationOf(shownCommit), localGeneration))
        if generation > shownGeneration then
          // A shown commit that is not local is no more local than a newer one, whose files are live: it moves on at
          // once, so it never stays shown after its files are deleted and reclaimed. Under the floor a newer commit
          // would never become local, so it is shown at once too: disk pressure overrides the preference
          if mirror.showBeforeLocal || shownGeneration > local || held then
            parsedForShowing(name, generation, listing) match
              case Some(c) if isComplete(c) && showIfLocal(c) => ()
              case Some(c) =>
                showBeforeLocal(c)
                want(name, generation, listing)
              case None => want(name, generation, listing)
          else
            completeLocally(name, generation, listing) match
              case Some(c) if showIfLocal(c) => ()
              case _ => want(name, generation, listing)
        else if generation == shownGeneration && generation > local then
          want(name, generation, listing)

  /** Commit `name` parsed with remote reads of what is not local; `None` if that fails (unless the writer moved on,
    * logged at warn once per generation, at debug after, as every `listAll` tries again): the target parses it again
    */
  private def parsedForShowing(name: String, generation: Long, listing: Map[String, FileEntry]): Option[ShownCommit] =
    try Some(parse(name, generation, listing, remote = true))
    catch
      case _: NoSuchFileException => None
      case NonFatal(e) =>
        val message = s"Mirror of ${index.name}: could not parse $name to show it before it is local: $e"
        if parseWarned == generation then logger.debug(message)
        else
          parseWarned = generation
          logger.warn(message)
        None

  /** Makes `c` shown if it is newer, whether or not its files are local; a running target older than it is cancelled
    * (the caller makes `c` the target)
    */
  private def showBeforeLocal(c: ShownCommit): Unit =
    val cancel = removal.synchronized:
      state.synchronized:
        if c.generation > generationOf(shownCommit) then shownCommit = Some(c)
        if wanted.exists(_._2 < c.generation) then wanted = None
        running.filter(_.generation < c.generation)
    cancel.foreach(_.cancel())

  private def completeLocally(name: String, generation: Long, listing: Map[String, FileEntry]): Option[ShownCommit] =
    try
      val c = parse(name, generation, listing)
      if c.files.values.forall(store.isLocal) then Some(c) else None
    catch
      case _: NotLocal | _: NoSuchFileException => None
      case NonFatal(e) =>
        logger.warn(s"Mirror of ${index.name}: could not check whether $name is local: $e")
        None

  /** Makes `c` shown if it is newer, provided all its files are still local: checked under `removal`, so a sweep cannot
    * remove one in between. A running target older than it is cancelled. False if a file is no longer local
    */
  private def showIfLocal(c: ShownCommit): Boolean =
    val cancel = removal.synchronized:
      if !c.files.values.forall(store.isLocal) then None
      else Some(state.synchronized:
        if c.generation > generationOf(shownCommit) then shownCommit = Some(c)
        if c.generation > localGeneration then localGeneration = c.generation
        if wanted.exists(_._2 <= c.generation) then wanted = None
        running.filter(_.generation < c.generation))
    cancel.foreach(_.foreach(_.cancel()))
    cancel.isDefined

  private def want(name: String, generation: Long, listing: Map[String, FileEntry]): Unit =
    val (start, cancel) = state.synchronized:
      running match
        case Some(t) if t.generation >= generation => (None, None)
        case None if failedTarget.exists(f => f.generation == generation && nanoTime() - f.retryAt < 0) =>
          (None, None)
        case Some(t) =>
          val changed = !wanted.exists(_._2 >= generation)
          if changed then wanted = Some((name, generation, listing))
          (None, Option.when(changed)(t))
        case None =>
          val t = new Target(generation)
          running = Some(t)
          (Some(t), None)
    cancel.foreach(_.cancel())
    start.foreach(runTarget(name, _, listing))

  /** A target download. Cancelling it stops the files not yet begun of its own download calls only, and fails a call
    * it makes afterwards; other downloads are unaffected
    */
  private final class Target(val generation: Long):
    @volatile private var cancelled = false
    private val downloadCall = downloader.newCall()
    /** Every file id this target has asked for, during its parse and after: the sweep keeps them */
    private val files = ConcurrentHashMap.newKeySet[UUID]()
    def uses(id: UUID): Boolean = files.contains(id)
    def cancel(): Unit =
      cancelled = true
      downloadCall.cancel()
    /** Makes a download call; if the target was cancelled or the mirror closed meanwhile, that call is cancelled too.
      * The files are protected from the sweep before the downloader checks which are local, so none is removed after
      * that check
      */
    def call(requested: Seq[(String, FileEntry)]): Future[Unit] =
      removal.synchronized:
        requested.foreach((_, e) => files.add(e.fileId))
      val f = downloader.ensureLocal(requested, downloadCall)
      if cancelled || closed.get() then downloadCall.cancel()
      f

  /** Downloads target commit `name`; `running` is set to it already */
  private def runTarget(name: String, target: Target, listing: Map[String, FileEntry]): Unit =
    val generation = target.generation
    val done =
      sync(name, generation, listing, target.call)
    done.onComplete: result =>
      val (next, retryIn) = state.synchronized:
        running = None
        val retryIn = result match
          case Failure(_: Cancelled) => None
          case Failure(_) =>
            // Backed off, so a target that keeps failing (a full disk, say) is not retried at every listAll
            val failures = failedTarget.filter(_.generation == generation).fold(1)(_.failures + 1)
            val delay = LocalMirror.retryDelay(failures)
            val failed = LocalMirror.Failed(generation, failures, nanoTime() + delay.toNanos)
            failedTarget = Some(failed)
            // Retried by the mirror itself, so a target that failed is not left until something lists the directory
            if !closed.get() then scheduleRetryLocked(failed, delay)
            Some(delay)
          case Success(c) =>
            if c.generation > generationOf(shownCommit) then shownCommit = Some(c)
            if c.generation > localGeneration then localGeneration = c.generation
            None
        // Before the next target starts. A cancelled target says nothing of the floor
        result match
          case Failure(_: Cancelled) => ()
          case Failure(_: FloorHeld) => held = true
          case _ => held = false
        if failedTarget.exists(_.generation <= localGeneration) then failedTarget = None
        // A commit shown before it is local is still wanted until it is
        val n = wanted.filter(w => !closed.get() && w._2 > localGeneration && w._2 >= generationOf(shownCommit))
        wanted = None
        (n.map((name, g, l) =>
          val t = new Target(g)
          running = Some(t)
          (name, t, l)), retryIn)
      result match
        case Failure(_: Cancelled) =>
          logger.debug(s"Mirror of ${index.name}: the download of $name was cancelled for a newer commit")
        case Failure(f: FloorHeld) =>
          // Once per hold, not at every retry
          val message = s"Mirror of ${index.name}: the free-space floor of ${f.floor} bytes holds the download of " +
            s"$name back (${f.usable} bytes usable, ${f.reserved} reserved by downloads in flight); until it is " +
            s"local, a refresh shows it and newer commits at once, reading remotely" +
            retryIn.fold("")(d => s", retried in $d")
          if holdLogged then logger.debug(message)
          else
            holdLogged = true
            logger.info(message)
        case Failure(e) =>
          retryIn.foreach: delay =>
            logger.warn(s"Mirror of ${index.name}: the download of $name failed, it stays hidden and is retried in " +
              s"$delay: $e")
        case Success(_) =>
          holdLogged = false
      next.foreach((n, t, l) => runTarget(n, t, l))

  /** Schedules the retry of `failed` in `delay`, replacing any retry pending. Under `state`: it only enqueues */
  private def scheduleRetryLocked(failed: LocalMirror.Failed, delay: FiniteDuration): Unit =
    pendingRetry.foreach(_._2())
    pendingRetry = Some(failed -> scheduleRetry(delay, () => retryDue(failed)))

  /** The retry of `failed` is due (on the timer's thread): a refresh, as `listAll` would retry it, on the retry pool
    * (`LocalMirror.retryContext`): it blocks on Aspen, so it runs on neither the timer nor the mirror's execution
    * context, which may be the one Aspen itself runs on. Nothing if the mirror closed, a target runs, or `failed` is no
    * longer the last failure (a target of its generation or a newer one succeeded, or failed since and scheduled its
    * own retry). A refresh that fails (the listing, say) is tried again after the same delay
    */
  private def retryDue(failed: LocalMirror.Failed): Unit =
    def due = state.synchronized:
      if pendingRetry.exists(_._1 eq failed) then pendingRetry = None
      !closed.get() && running.isEmpty && failedTarget.exists(_ eq failed)
    if due then
      given ExecutionContext = LocalMirror.retryContext
      Future(refresh()).failed.foreach: e =>
        logger.debug(s"Mirror of ${index.name}: the refresh retrying a failed download failed: $e")
        state.synchronized:
          if !closed.get() && running.isEmpty && failedTarget.exists(_ eq failed) && pendingRetry.isEmpty then
            scheduleRetryLocked(failed, LocalMirror.retryDelay(failed.failures))

  /** A local input for `name` (`Right`), or the entry to read it remotely by (`Left`). Not `locked`: a name of the
    * shown commit opens its local file with no Aspen access, or, if it is not local (a commit shown before it is),
    * is read remotely by the entry it was shown with. Otherwise the name is looked up; it opens locally if its file id
    * is local. A name with no entry is `NoSuchFileException`
    */
  def openInput(name: String, context: IOContext, locked: Boolean): Either[FileEntry, IndexInput] =
    val fromShown =
      if locked then None
      else shownCommit.flatMap: c =>
        c.files.get(name).flatMap: id =>
          openLocal(name, id, context).map(Right(_)).orElse(c.entries.get(name).map(Left(_)))
    fromShown.getOrElse:
      val entry = Blocking.await(table.lookup(name, index.client.withReadTimeout(options.ioTimeout)),
        options.ioTimeout, s"looking up ${index.name}/$name").getOrElse(throw new NoSuchFileException(name))
      val local = if store.isLocal(entry.fileId) then openLocal(name, entry.fileId, context) else None
      local.toRight(entry)

  /** The input for a file read remotely through `remote` (opened from `entry`), which switches to the local copy once
    * a download makes it local; `remote` itself for a file that is not `Complete` (its bytes may still grow) or a
    * `READONCE` context (MMap confines such an input to the thread that opens it, and the switch opens it on whichever
    * thread reads first)
    */
  def remoteInput(name: String, entry: FileEntry, context: IOContext, remote: IndexInput): IndexInput =
    if entry.state != FileState.Complete || context.hints().contains(ReadOnceHint.INSTANCE) then remote
    else
      val id = entry.fileId
      val state = new SwitchState(name, entry.length, remote, context, c => openSwitched(name, id, c),
        s => await(id, s), s => stopWaiting(id, s))
      await(id, state)
      // Checked after the input waits: a download that completed before is seen here, one after tells it
      if store.isLocal(id) then state.fileLocal()
      SwitchingIndexInput.master(state)

  private def await(id: UUID, state: SwitchState): Unit =
    waiting.merge(id, Set(state), _ ++ _)

  private def stopWaiting(id: UUID, state: SwitchState): Unit =
    waiting.computeIfPresent(id, (_, states) =>
      val rest = states - state
      if rest.isEmpty then null else rest)

  /** A download made `id` local: its waiting inputs switch at their next read */
  private def fileLocal(id: UUID): Unit =
    val states = waiting.remove(id)
    if states != null then states.foreach(_.fileLocal())

  /** The local copy a switching input switches to; quietly `None` once the mirror has closed */
  private def openSwitched(name: String, id: UUID, context: IOContext): Option[IndexInput] =
    if closed.get() then None
    else openLocal(name, id, context)

  /** None if the local file is gone (removed meanwhile) or cannot be opened: the caller falls back, in the end to a
    * remote read. A local failure is logged, never thrown
    */
  private def openLocal(name: String, id: UUID, context: IOContext): Option[IndexInput] =
    // Under `removal`: a sweep either sees this count or has removed the file already, and the open below falls back
    removal.synchronized { opens.merge(id, 1, (a, b) => a + b) }
    try Some(LocalIndexInput(s"LocalIndexInput(${index.name}/$name)", store.openInput(id, name, context), () => release(id)))
    catch
      case e @ (_: NoSuchFileException | _: java.io.FileNotFoundException) =>
        release(id)
        logger.debug(s"Mirror of ${index.name}: the local copy of $name is gone, reading it remotely: $e")
        None
      case NonFatal(e) =>
        release(id)
        logger.warn(s"Mirror of ${index.name}: could not open the local copy of $name, reading it remotely: $e")
        None

  private def release(id: UUID): Unit =
    opens.computeIfPresent(id, (_, n) => if n <= 1 then null else n - 1)

  /** The length of `name` if, not `locked`, it is a name of the shown commit: the local file's, or the entry's it was
    * shown with if it is not local; `None` to look it up as usual
    */
  def fileLength(name: String, locked: Boolean): Option[Long] =
    if locked then None
    else shownCommit.flatMap: c =>
      c.files.get(name).flatMap(id => store.length(id).orElse(c.entries.get(name).map(_.length)))

  /** After `deleteFile`: removes the local copy unless an input has it open or the shown commit or running target uses
    * it (the sweep removes those later)
    */
  def fileDeleted(id: UUID): Unit =
    try removeIfUnused(id)
    catch case NonFatal(e) => logger.warn(s"Mirror of ${index.name}: could not remove the local copy of $id: $e")

  /** Idempotent. Stops starting downloads, the running target's later calls and a pending retry included; files in
    * flight stop at their next chunk and are deleted: nothing is written to the mirror folder once this has begun
    */
  def close(): Unit =
    if closed.compareAndSet(false, true) then
      val target = state.synchronized:
        pendingRetry.foreach(_._2())
        pendingRetry = None
        running
      target.foreach(_.cancel())
      val d = downloaderRef
      if d != null then d.cancelPending()
      val s = storeRef
      if s != null then s.close()

  /** The directory `SegmentInfos.readCommit` parses a commit through: `openInput` opens the local copy of a file of
    * `listing`; if there is none, it fails `NotLocal`, or with `remote` reads the file from Aspen. Nothing else is
    * supported
    */
  private final class ParseView(listing: Map[String, FileEntry], remote: Boolean) extends Directory:
    override def openInput(name: String, context: IOContext): IndexInput =
      val entry = listing.getOrElse(name, throw new NoSuchFileException(name))
      def fromAspen = AspenIndexInput.openEntry(name, entry, index, table, leases, options, context)
      if store.isLocal(entry.fileId) then
        try store.openInput(entry.fileId, name, context)
        catch
          // Removed since the check
          case _: NoSuchFileException | _: java.io.FileNotFoundException if remote => fromAspen
      else if remote then fromAspen
      else throw new NotLocal(name, entry)

    private def unsupported = new UnsupportedOperationException("the mirror's parse view only opens inputs")
    override def listAll(): Array[String] = throw unsupported
    override def deleteFile(name: String): Unit = throw unsupported
    override def fileLength(name: String): Long = throw unsupported
    override def createOutput(name: String, context: IOContext): IndexOutput = throw unsupported
    override def createTempOutput(prefix: String, suffix: String, context: IOContext): IndexOutput = throw unsupported
    override def sync(names: java.util.Collection[String]): Unit = throw unsupported
    override def syncMetaData(): Unit = throw unsupported
    override def rename(source: String, dest: String): Unit = throw unsupported
    override def obtainLock(name: String): Lock = throw unsupported
    override def close(): Unit = ()
    override def getPendingDeletions(): java.util.Set[String] = throw unsupported

object LocalMirror:
  /** Tests: runs before every download of every mirror in the JVM, as each mirror's own `beforeFile` does */
  @volatile private[lucene] var beforeAnyFile: UUID => Unit = _ => ()

  /** The generation of a `segments_N` name; None for any other name */
  private[lucene] def segmentsGeneration(name: String): Option[Long] =
    if name.startsWith(IndexFileNames.SEGMENTS + "_") then
      scala.util.Try(SegmentInfos.generationFromSegmentsFileName(name)).toOption
    else None

  /** The name of the retry pool's threads */
  val RetryThreadName = "lucene-aspen-mirror-retry"

  /** Runs the blocking work of the retries the shared timer fires (a mirror's refresh, an NRT reader manager's restart
    * of a checkpoint download): never on the timer's thread, nor on a directory's execution context, which may be the
    * one Aspen runs on and must not block. Process-wide, four daemon threads at most, which end when idle (crash-only:
    * nothing stops it). At most one retry is pending per mirror or manager, so its queue stays bounded
    */
  private[lucene] lazy val retryContext: ExecutionContext =
    val pool = new java.util.concurrent.ThreadPoolExecutor(4, 4, 10L, TimeUnit.SECONDS,
      new java.util.concurrent.LinkedBlockingQueue[Runnable](), r =>
        val t = new Thread(r, RetryThreadName)
        t.setDaemon(true)
        t)
    pool.allowCoreThreadTimeOut(true)
    ExecutionContext.fromExecutor(pool)

  /** How often `waitUntilLocal` checks whether the point it waits for is local */
  private val PollInterval = FiniteDuration(50, java.util.concurrent.TimeUnit.MILLISECONDS)

  /** How often `waitUntilLocal` refreshes the mirror while it waits, so a failed target is retried after its back-off */
  private val NudgeInterval = FiniteDuration(1, java.util.concurrent.TimeUnit.SECONDS)

  /** A target of `generation` that failed `failures` times in a row; not started again before `retryAt` */
  private final case class Failed(generation: Long, failures: Int, retryAt: Long)

  private val FirstRetryDelay = scala.concurrent.duration.FiniteDuration(1, java.util.concurrent.TimeUnit.SECONDS)
  private val MaxRetryDelay = scala.concurrent.duration.FiniteDuration(60, java.util.concurrent.TimeUnit.SECONDS)

  /** The wait before retrying a target that failed `failures` times in a row: 1 s, doubling, at most 60 s */
  private[lucene] def retryDelay(failures: Int): scala.concurrent.duration.FiniteDuration =
    if failures >= 7 then MaxRetryDelay
    else (FirstRetryDelay * (1L << (failures - 1))).min(MaxRetryDelay)

/** A local input of the mirror: it forwards to an `MMapDirectory` input, but reports `isLoaded` as unknown, as
  * `BaseDirectoryTestCase` requires of a directory that is not an `MMapDirectory`. Clones and slices are views. Over a
  * `MemorySegmentAccessInput` (as MMap inputs are) the input and its views are `MemorySegmentAccessInput`s too, so
  * Lucene's vectorized postings decoding and off-heap vector scorers still apply
  */
sealed abstract class LocalInput(desc: String, delegate: IndexInput) extends FilterIndexInput(desc, delegate):
  private[impl] def underlying: IndexInput = delegate
  override def isLoaded(): Optional[java.lang.Boolean] = Optional.empty()
  override def isEfficientFor(context: IOContext): Boolean = delegate.isEfficientFor(context)
  override def clone(): IndexInput = LocalInputView(toString, delegate.clone())
  override def slice(sliceDescription: String, offset: Long, length: Long): IndexInput =
    LocalInputView(sliceDescription, delegate.slice(sliceDescription, offset, length))
  override def slice(sliceDescription: String, offset: Long, length: Long, context: IOContext): IndexInput =
    LocalInputView(sliceDescription, delegate.slice(sliceDescription, offset, length, context))
  override def randomAccessSlice(offset: Long, length: Long): RandomAccessInput = delegate.randomAccessSlice(offset, length)
  override def prefetch(offset: Long, length: Long): Unit = delegate.prefetch(offset, length)
  override def updateIOContext(context: IOContext): Unit = delegate.updateIOContext(context)
  override def skipBytes(numBytes: Long): Unit = delegate.skipBytes(numBytes)
  override def readBytes(b: Array[Byte], offset: Int, len: Int, useBuffer: Boolean): Unit =
    delegate.readBytes(b, offset, len, useBuffer)
  override def readShort(): Short = delegate.readShort()
  override def readInt(): Int = delegate.readInt()
  override def readLong(): Long = delegate.readLong()
  override def readVInt(): Int = delegate.readVInt()
  override def readVLong(): Long = delegate.readVLong()
  override def readZInt(): Int = delegate.readZInt()
  override def readZLong(): Long = delegate.readZLong()
  override def readGroupVInt(dst: Array[Int], offset: Int): Unit = delegate.readGroupVInt(dst, offset)
  override def readInts(dst: Array[Int], offset: Int, length: Int): Unit = delegate.readInts(dst, offset, length)
  override def readLongs(dst: Array[Long], offset: Int, length: Int): Unit = delegate.readLongs(dst, offset, length)
  override def readFloats(dst: Array[Float], offset: Int, length: Int): Unit = delegate.readFloats(dst, offset, length)

/** The `MemorySegmentAccessInput` side of a local input whose delegate is one: forwards the memory segment and the
  * positional reads
  */
sealed trait LocalSegmentAccess extends MemorySegmentAccessInput:
  self: LocalInput =>
  private def segments: MemorySegmentAccessInput = underlying.asInstanceOf[MemorySegmentAccessInput]
  override def segmentSliceOrNull(pos: Long, len: Long): java.lang.foreign.MemorySegment =
    segments.segmentSliceOrNull(pos, len)
  override def readByte(pos: Long): Byte = segments.readByte(pos)
  override def readBytes(pos: Long, bytes: Array[Byte], offset: Int, length: Int): Unit =
    segments.readBytes(pos, bytes, offset, length)
  override def readShort(pos: Long): Short = segments.readShort(pos)
  override def readInt(pos: Long): Int = segments.readInt(pos)
  override def readLong(pos: Long): Long = segments.readLong(pos)
  override def clone(): LocalSegmentView = new LocalSegmentView(toString, underlying.clone())
  // Inherited from both IndexInput and RandomAccessInput: restated as LocalInput's
  override def prefetch(offset: Long, length: Long): Unit = underlying.prefetch(offset, length)
  override def isLoaded(): Optional[java.lang.Boolean] = Optional.empty()

/** A master input over a local file. Its `close` releases the directory's count of open inputs for the file once.
  * Clones and slices share the delegate's lifetime and never touch the count
  */
class LocalIndexInput private[impl] (desc: String, delegate: IndexInput, onClose: () => Unit)
  extends LocalInput(desc, delegate):
  private val released = new AtomicBoolean(false)

  override def close(): Unit =
    try delegate.close()
    finally if released.compareAndSet(false, true) then onClose()

object LocalIndexInput:
  private[impl] def apply(desc: String, delegate: IndexInput, onClose: () => Unit): LocalIndexInput = delegate match
    case _: MemorySegmentAccessInput => new LocalSegmentIndexInput(desc, delegate, onClose)
    case _ => new LocalIndexInput(desc, delegate, onClose)

/** A master input over a local file whose delegate is a `MemorySegmentAccessInput` */
final class LocalSegmentIndexInput private[impl] (desc: String, delegate: IndexInput, onClose: () => Unit)
  extends LocalIndexInput(desc, delegate, onClose) with LocalSegmentAccess

/** A clone or slice of a local input */
class LocalInputView private[impl] (desc: String, delegate: IndexInput) extends LocalInput(desc, delegate)

object LocalInputView:
  private[impl] def apply(desc: String, delegate: IndexInput): IndexInput = delegate match
    case _: MemorySegmentAccessInput => new LocalSegmentView(desc, delegate)
    case _ => new LocalInputView(desc, delegate)

/** A clone or slice of a local input whose delegate is a `MemorySegmentAccessInput` */
final class LocalSegmentView private[impl] (desc: String, delegate: IndexInput)
  extends LocalInputView(desc, delegate) with LocalSegmentAccess
