package io.github.aspen_ddp.lucene

import io.github.aspen_ddp.lucene.impl.{AspenIndexInput, AspenIndexOutput, AspenLock, Blocking, Checkpoints, Fence,
  FenceHolder, FileEntry, FileTable, NrtCheckpoint, LeaseManager, LocalMirror, ReclaimReport, Reclaimer}
import org.apache.lucene.index.IndexFileNames
import org.apache.lucene.store.{AlreadyClosedException, Directory, IOContext, IndexInput, IndexOutput, Lock, LockObtainFailedException}
import scribe.Logging

import java.nio.file.{FileAlreadyExistsException, NoSuchFileException}
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong, AtomicReference}
import java.util.{Collections, Set as JSet, UUID}
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal

/** A Lucene `Directory` over an `AspenIndex`. Every call blocks the calling thread, each bounded by
  * `options.ioTimeout` (scaled for operations of several steps). While this instance holds the `write.lock`, its
  * metadata transactions are guarded by the lock's fence, so a writer that was taken over fails `WriterFenced`.
  * See docs/Design.md
  */
final class AspenDirectory private (val index: AspenIndex, val options: DirectoryOptions)
                                   (using ec: ExecutionContext) extends Directory with Logging:

  private val leases = new LeaseManager(index, options)
  private val table = new FileTable(index, options)
  /** Tests: name lookups this directory has made */
  private[lucene] def lookups: Long = table.lookups
  /** The local mirror in mirror mode; `None` in remote mode */
  private val mirror = options.mirror.map(m => new LocalMirror(index, table, leases, options, m))
  private val closed = new AtomicBoolean(false)
  /** The fence of the `write.lock` while this instance holds it: set on obtain, cleared when that lock is closed */
  private val writerFence = new AtomicReference[Option[FenceHolder]](None)
  private val heldLock = new AtomicReference[Option[Lock]](None)
  /** Names of the locks this instance holds and has not closed. A name absent here is not held by any live lock of
    * this directory, so a fence this instance owns under it was left unreleased (a failed release) and may be taken
    * again
    */
  private val heldNames = ConcurrentHashMap.newKeySet[String]()
  /** Numbers temporary outputs; tests set it to make a name collide */
  private[lucene] val tempCounter = new AtomicLong(java.util.concurrent.ThreadLocalRandom.current().nextLong())

  private def fence: Option[FenceHolder] = writerFence.get()

  /** The fence of the `write.lock` while this instance holds it */
  private[lucene] def heldWriterFence: Option[FenceHolder] = fence

  /** The context this directory runs its Aspen work on */
  private[lucene] def executionContext: ExecutionContext = ec

  private def await[T](f: scala.concurrent.Future[T], what: String, scale: Int = 1): T =
    Blocking.await(f, options.ioTimeout * scale, s"$what in ${index.name}")

  /** Starts the lease, then in mirror mode shows the newest commit: with `MirrorOptions.waitOnOpen` (the default) it
    * blocks until that commit is local, without it it returns once the commit is parsed and downloads it in the
    * background. If the mirror fails to start, the mirror is closed and the lease stopped before the failure is thrown
    */
  private[lucene] def start(): Unit =
    await(leases.start(), "starting the lease", 2)
    mirror.foreach: m =>
      try m.start()
      catch
        case e: Throwable =>
          m.close()
          try Blocking.await(leases.stop(), options.ioTimeout * 2, "stopping the lease")
          catch case NonFatal(s) => logger.warn(s"Could not stop the lease of ${index.name} after a failed open: $s")
          e match
            case io: java.io.IOException => throw io
            case NonFatal(other) => throw new java.io.IOException(s"Opening the mirror of ${index.name} failed: $other", other)
            case fatal => throw fatal

  /** Whether this instance holds `write.lock`: the mirror hides nothing then */
  private def locked: Boolean = heldLock.get().isDefined

  override protected def ensureOpen(): Unit =
    if closed.get() then throw new AlreadyClosedException(s"AspenDirectory(${index.name}) is closed")

  override def listAll(): Array[String] =
    ensureOpen()
    mirror match
      case Some(m) => m.listAll(locked)
      case None => await(table.list(), "listing files", 2).map(_._1).sorted.toArray

  override def deleteFile(name: String): Unit =
    ensureOpen()
    val id = await(table.delete(name, fence), s"deleting $name", 2)
    mirror.foreach(_.fileDeleted(id))

  override def fileLength(name: String): Long =
    ensureOpen()
    mirror.flatMap(_.fileLength(name, locked)).getOrElse:
      await(table.lookup(name, index.client.withReadTimeout(options.ioTimeout)), s"looking up $name")
        .getOrElse(throw new NoSuchFileException(name)).length

  override def createOutput(name: String, context: IOContext): IndexOutput =
    ensureOpen()
    val held = fence
    val entry = await(table.create(name, held), s"creating $name", 2)
    // The output keeps the fence held now: after this lock is released or taken over it fails WriterFenced, and it
    // never completes unfenced
    new AspenIndexOutput(name, entry, table, index, held, options, mirror.map(_.store),
      options.mirror.fold(MirrorOptions.NoFloor)(_.minFreeBytes))

  override def createTempOutput(prefix: String, suffix: String, context: IOContext): IndexOutput =
    ensureOpen()
    var result: IndexOutput = null
    while result == null do
      val name = IndexFileNames.segmentFileName(prefix, suffix + "_" + java.lang.Long.toString(tempCounter.getAndIncrement(), Character.MAX_RADIX), "tmp")
      try result = createOutput(name, context)
      catch case _: FileAlreadyExistsException => ()
    result

  override def sync(names: java.util.Collection[String]): Unit = ensureOpen()

  override def syncMetaData(): Unit = ensureOpen()

  override def rename(source: String, dest: String): Unit =
    ensureOpen()
    await(table.rename(source, dest, fence), s"renaming $source to $dest", 2)

  override def openInput(name: String, context: IOContext): IndexInput =
    ensureOpen()
    mirror match
      case None => AspenIndexInput.open(name, index, table, leases, options, context)
      case Some(m) => m.openInput(name, context, locked) match
        case Right(local) => local
        case Left(entry) =>
          m.remoteInput(name, entry, context, AspenIndexInput.openEntry(name, entry, index, table, leases, options,
            context))

  @volatile private var token = 0L

  /** The token this directory's locks are taken with, 0 until `setLockToken` */
  def lockToken: Long = token

  /** Sets the token the next `obtainLock` takes its lock with (a lock already held keeps the one it was taken with).
    * A lock's token orders takeovers of it: a lock whose stored token is above the caller's is never taken (it fails
    * `LockSuperseded` at once, whatever the lock's state and `lockWait`), one below it is taken at once even from a
    * live holder, whose writes then fail `WriterFenced`, and one at the same token follows the lease rules. A
    * directory that never sets a token takes every lock at token 0, which orders nothing. The token only rises:
    * `IllegalArgumentException` for a negative one or one below the directory's current token
    */
  def setLockToken(token: Long): Unit =
    this.synchronized:
      if token < 0 || token < this.token then
        throw new IllegalArgumentException(s"Lock token $token of ${index.name} is below the current ${this.token}")
      this.token = token

  /** Takes the fence of `name` with `token`. A lock held by another instance under a live lease at the same token is
    * retried with a backoff (100 ms, doubling, up to 1 s) until `options.lockWait` has passed since the call began,
    * then the last failure is thrown. `LockSuperseded` is not retried. Sleeps on the calling thread: `obtainLock` is
    * a blocking call
    */
  private def obtainFence(name: String, token: Long): FenceHolder =
    val deadline = options.lockWait.fromNow
    var backoff = 100.millis
    var result: FenceHolder = null
    while result == null do
      try
        result = await(Fence.obtain(index, name, leases, options, reclaimOwn = true, token = token),
          s"obtaining lock $name", 3)
      catch
        case e: LockHeldElsewhere if deadline.timeLeft > Duration.Zero =>
          Thread.sleep(backoff.min(deadline.timeLeft).toMillis.max(1))
          backoff = (backoff * 2).min(1.second)
    result

  /** Fails `LockObtainFailedException` at once if this directory holds the lock already. Otherwise it may take over a
    * fence this instance left unreleased, since no live lock of this directory holds it (see `Fence.obtain`). The
    * lock is taken with the directory's `lockToken`, read once per call: a lock stored at a higher token fails
    * `LockSuperseded` at once, never waiting `lockWait`; one at a lower token is taken at once from its holder.
    * Taking `write.lock` on a mirror directory makes the mirror show the newest commit, local or not
    * (`LocalMirror.showNewest`); if that commit cannot be parsed the lock is released and this fails
    * `LockObtainFailedException`
    */
  override def obtainLock(name: String): Lock =
    ensureOpen()
    if !heldNames.add(name) then
      throw new LockObtainFailedException(s"Lock $name of ${index.name} is already held by this directory")
    val holder =
      try obtainFence(name, token)
      catch
        case e: Throwable =>
          heldNames.remove(name)
          throw e
    afterLockObtained()
    val lock = new AspenLock(holder, index, leases, options, () => beforeLockRelease())
    // The first close frees the name; a later close of this lock must not free it from a newer lock of the name
    val forgotten = new AtomicBoolean(false)
    def forget(): Unit = if forgotten.compareAndSet(false, true) then heldNames.remove(name)
    if name == AspenDirectory.WriteLock then
      val mine = Some(holder)
      writerFence.set(mine)
      // Frees deleted files while this lock is held: a pass now, then every reclaimInterval
      val reclaimer = new Reclaimer(index, holder, options)
      lazy val self: Option[Lock] = Some(wrapped)
      lazy val wrapped: Lock = new Lock:
        override def ensureValid(): Unit = lock.ensureValid()
        override def close(): Unit =
          try
            reclaimer.stop()
            writerFence.compareAndSet(mine, None)
            heldLock.compareAndSet(self, None)
            lock.close()
          finally forget()
      heldLock.set(self)
      if closed.get() then
        // The directory closed while the lock was being obtained: close() may have missed it
        try wrapped.close() catch case NonFatal(e) => logger.warn(s"Could not release the writer lock of ${index.name}: $e")
        throw new AlreadyClosedException(s"AspenDirectory(${index.name}) is closed")
      reclaimer.start()
      // A writer appends to the newest commit: a mirror shows it now, local or not, so that every reader of the latest
      // commit through this directory agrees with the writer, during the lock and after it
      mirror.foreach: m =>
        try m.showNewest()
        catch
          case e: Throwable =>
            try wrapped.close()
            catch case NonFatal(c) => logger.warn(s"Could not release the writer lock of ${index.name}: $c")
            e match
              case NonFatal(other) =>
                throw new LockObtainFailedException(
                  s"Lock $name of ${index.name} was released: the newest commit could not be shown: $other", other)
              case fatal => throw fatal
      wrapped
    else
      new Lock:
        override def ensureValid(): Unit = lock.ensureValid()
        override def close(): Unit =
          try lock.close()
          finally forget()

  override def getPendingDeletions(): JSet[String] =
    ensureOpen()
    Collections.emptySet()

  /** Idempotent. Releasing the writer lock and the lease is best effort: failures are logged, not thrown */
  override def close(): Unit =
    if closed.compareAndSet(false, true) then
      heldLock.get().foreach: lock =>
        try lock.close()
        catch case NonFatal(e) => logger.warn(s"Could not release the writer lock of ${index.name} on close: $e")
      mirror.foreach(_.close())
      try Blocking.await(leases.stop(), options.ioTimeout * 2, "stopping the lease")
      catch case NonFatal(e) => logger.warn(s"Could not stop the lease of ${index.name} on close: $e")

  /** Tests: runs once a lock's fence is taken, before the directory records the lock (a test closes it there) */
  @volatile private[lucene] var afterLockObtained: () => Unit = () => ()

  /** Tests: runs before each lock's release, so a test can make the release fail */
  @volatile private[lucene] var beforeLockRelease: () => Unit = () => ()

  /** Tests: runs once a checkpoint record has committed, so a test can make a publish of unknown outcome */
  @volatile private[lucene] var afterCheckpointPublished: () => Unit = () => ()

  private lazy val checkpoints = new Checkpoints(index, table, options)

  /** Publishes `record` as the index's NRT checkpoint, under the held `write.lock`. `IllegalStateException` if it is
    * not held; `IllegalArgumentException` if the record's epoch is not the held fence's
    */
  private[lucene] def publishCheckpoint(record: NrtCheckpoint): Unit =
    ensureOpen()
    val holder = heldFence()
    if record.epoch != holder.epoch then
      throw new IllegalArgumentException(
        s"The checkpoint's epoch ${record.epoch} is not the held fence's ${holder.epoch} in ${index.name}")
    await(checkpoints.publish(record, holder), "publishing the NRT checkpoint", 3)
    afterCheckpointPublished()

  /** Tests: overrides the size limit of checkpoint records (`None`: the metadata allocator's) */
  private[lucene] def checkpointMaxBytes_=(limit: Option[Int]): Unit = checkpoints.maxBytes = limit
  private[lucene] def checkpointMaxBytes: Option[Int] = checkpoints.maxBytes

  /** `WriterFenced` if this instance holds `write.lock` and its fence has moved on (or its lease may have been
    * reclaimed), as the lock's `ensureValid` tells by reading the fence; `None` if it is still the holder's, if the
    * lock is not held, or if that cannot be told
    */
  private[lucene] def writerFenced(): Option[WriterFenced] =
    heldLock.get().flatMap: lock =>
      try
        lock.ensureValid()
        None
      catch
        case f: WriterFenced => Some(f)
        case NonFatal(_) => None

  /** The epoch of the held `write.lock`'s fence; `IllegalStateException` if it is not held */
  private[lucene] def writerEpoch: Long = heldFence().epoch

  private def heldFence(): FenceHolder =
    fence.getOrElse(throw new IllegalStateException(s"${AspenDirectory.WriteLock} is not held"))

  /** The index's NRT checkpoint, `None` if none was published */
  private[lucene] def readCheckpoint(): Option[NrtCheckpoint] =
    ensureOpen()
    await(checkpoints.read(), "reading the NRT checkpoint", 2)

  /** The entries of `names`; `NoSuchFileException` for the first missing one */
  private[lucene] def lookupEntries(names: Iterable[String]): Map[String, FileEntry] =
    ensureOpen()
    val reader = index.client.withReadTimeout(options.ioTimeout)
    val found = await(Future.traverse(names.toVector.distinct)(n => table.lookup(n, reader).map(n -> _)),
      "looking up files", 2)
    found.map((n, e) => n -> e.getOrElse(throw new NoSuchFileException(n))).toMap

  /** The generation of the newest `segments_N` in the file table, -1 if there is none. Both modes */
  private[lucene] def newestCommitGeneration(): Long =
    ensureOpen()
    await(table.list(), "listing files", 2).flatMap((n, _) => LocalMirror.segmentsGeneration(n)).maxOption.getOrElse(-1L)

  /** An input for the file `entry` names, by the entry rather than the name: it reads a file deleted since the entry
    * was read, until it is reclaimed. Local if the mirror has the file, else remote, switching to the local copy once
    * the mirror downloads it
    */
  private[lucene] def openEntry(name: String, entry: FileEntry, context: IOContext): IndexInput =
    ensureOpen()
    def remote = AspenIndexInput.openEntry(name, entry, index, table, leases, options, context)
    mirror match
      case None => remote
      case Some(m) => m.openLocalEntry(name, entry, context).getOrElse(m.remoteInput(name, entry, context, remote))

  /** The generation of the commit the mirror shows; `None` before any, and in remote mode */
  private[lucene] def shownCommitGeneration: Option[Long] = mirror.flatMap(_.shown).map(_.generation)

  /** Mirror mode: blocks until the files are local. `Cancelled` and other failures propagate as thrown */
  private[lucene] def ensureLocal(files: Seq[(String, FileEntry)]): Unit =
    ensureOpen()
    mirror.getOrElse(throw new IllegalStateException(s"${index.name} is not in mirror mode")).ensureLocal(files)

  /** Mirror mode: keeps the local copies of `ids` from removal until the returned function is called; remote mode: a
    * no-op
    */
  private[lucene] def holdLocal(ids: Set[UUID]): () => Unit =
    mirror.fold(() => ())(_.hold(ids))

  /** Whether every file of `ids` is local: in mirror mode, has a complete local copy; in remote mode, true */
  private[lucene] def isLocal(ids: Set[UUID]): Boolean =
    mirror.forall(m => ids.forall(m.store.isLocal))

  /** Mirror mode: bytes of complete local files plus bytes written so far to downloads in flight; 0 in remote mode.
    * A running total, cheap to read on every call
    */
  def localBytes: Long = mirror.fold(0L)(_.localBytes)

  /** Waits, up to `timeout`, until the files of the commit the mirror shows are all local; whether they are. If a
    * newer commit is shown while it waits, it waits for that one. True at once in remote mode and when no commit is
    * shown. False when `timeout` passes, at once while the mirror's latest download is held back by the free-space
    * floor (`MirrorOptions.minFreeBytes`), and once the directory closes: it never throws for these. Polls on the
    * calling thread, and refreshes the mirror while it waits, so a failed download is retried after its back-off
    */
  def waitUntilLocal(timeout: FiniteDuration): Boolean =
    mirror match
      case None => true
      case Some(m) =>
        !closed.get() && m.waitUntilLocal(timeout, () => Some(m.shown.fold(Set.empty[UUID])(_.files.values.toSet)))

  /** Mirror mode: as `waitUntilLocal(timeout)`, for the file ids `point` gives at each poll, false also while
    * `heldBack()`; `nudge` runs every second while it waits. True at once in remote mode
    */
  private[lucene] def waitUntilLocal(timeout: FiniteDuration, point: () => Option[Set[UUID]], heldBack: () => Boolean,
                                     nudge: () => Unit): Boolean =
    mirror match
      case None => true
      case Some(m) =>
        !closed.get() && m.waitUntilLocal(timeout, point, heldBack, () =>
          m.refresh()
          nudge())

  /** Mirror mode: starts making `files` local in the background, holding their local copies from removal until the
    * download ends; its outcome
    */
  private[lucene] def downloadLocal(files: Seq[(String, FileEntry)]): Future[Unit] =
    ensureOpen()
    mirror.getOrElse(throw new IllegalStateException(s"${index.name} is not in mirror mode")).download(files)

  /** The generation and file ids of the commit the mirror shows; `None` before any, and in remote mode */
  private[lucene] def shownCommitFiles: Option[(Long, Set[UUID])] =
    mirror.flatMap(_.shown).map(c => c.generation -> c.files.values.toSet)

  /** Tests: the local mirror, in mirror mode */
  private[lucene] def localMirror: Option[LocalMirror] = mirror

  /** Tests: the id of this instance's lease */
  private[lucene] def leaseInstanceId: java.util.UUID = leases.instanceId

  /** For tests and fault injection: this instance stops renewing its leases, so it behaves as a crashed process's would
    * once they expire. Nothing is removed or released; other instances take over its write locks and reclaim its files
    * only after the lease expiry.
    */
  def stopLeaseRenewal(): Unit = leases.stopRenewing()

  /** Tests: runs one reclaim pass now, under the held `write.lock` */
  private[lucene] def reclaimNow(): ReclaimReport =
    val holder = fence.getOrElse(throw new IllegalStateException(s"${AspenDirectory.WriteLock} is not held"))
    await(new Reclaimer(index, holder, options).runOnce(), "reclaiming", 4)

  override def toString: String = s"AspenDirectory(${index.name})"

object AspenDirectory:
  val WriteLock = "write.lock"

  /** Opens a directory on `index` and starts its lease; blocks until the lease is in place. In mirror mode it also
    * blocks until the index's newest commit is local (with `MirrorOptions.waitOnOpen = false` only until it is parsed,
    * reading what is not local from Aspen), and fails `MirrorInUse` if another directory holds the mirror
    */
  def open(index: AspenIndex, options: DirectoryOptions = DirectoryOptions())(using ExecutionContext): AspenDirectory =
    open(index, options, _ => ())

  /** Tests: `prepare` runs on the new directory before its lease and mirror start */
  private[lucene] def open(index: AspenIndex, options: DirectoryOptions, prepare: AspenDirectory => Unit)
                          (using ExecutionContext): AspenDirectory =
    val d = new AspenDirectory(index, options)
    prepare(d)
    d.start()
    d
