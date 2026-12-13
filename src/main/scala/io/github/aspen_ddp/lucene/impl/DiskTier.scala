package io.github.aspen_ddp.lucene.impl

import com.github.benmanes.caffeine.cache.RemovalCause
import com.github.blemale.scaffeine.{Cache, Scaffeine}
import io.github.aspen_ddp.lucene.{BlockKey, DiskCacheInUse, DiskCacheOptions, codec}
import scribe.Logging

import java.io.IOException
import java.nio.channels.{FileChannel, FileLock, OverlappingFileLockException}
import java.nio.file.{NoSuchFileException, StandardOpenOption}
import java.util.UUID
import java.util.concurrent.{ArrayBlockingQueue, ConcurrentHashMap, Executor, LinkedBlockingQueue,
  RejectedExecutionException, ThreadFactory, ThreadPoolExecutor, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import java.util.concurrent.locks.ReentrantLock
import scala.concurrent.{Future, Promise}
import scala.util.Try
import scala.util.control.NonFatal

/** Blocks kept in files under a local directory, bounded by the bytes of those files: the disk tier of a `BlockCache`.
  *
  * The directory holds an OS lock (`cache.lock`), a `manifest`, and one file per block under `blocks/` (see
  * `DiskBlockFiles`). An index maps each block on disk to its file's size; a block is indexed only once its file is in
  * place, and a block evicted by size has its file deleted. Reads, deletes and the index's maintenance run on the *io*
  * pool, writes on the *write* pool, whose bounded queue drops writes when full: the tier is best effort. A key's
  * write, eviction delete and discard of a bad file are serialised by a striped lock, so an eviction never deletes a
  * newer file of the same key. Open starts a scan that indexes the block files already on disk; until it finishes, a
  * lookup of a key not yet indexed checks for its file. See "Layout on disk" to "Threads" in the disk block cache
  * design.
  *
  * Thread-safe. Crash-only: `close` stops new work and releases the lock, but nothing depends on it.
  */
final class DiskTier private (
    val path: os.Path,
    maxBytes: Long,
    private val key: os.Path,
    private val channel: FileChannel,
    private val lock: FileLock
) extends Logging:
  import DiskTier.*

  /** Tests inject local failures here; called before each temp write */
  @volatile private[lucene] var beforeWrite: () => Unit = () => ()

  /** Tests inject failures here; called on the io pool before each disk read, outside its guarded body */
  @volatile private[lucene] var beforeRead: () => Unit = () => ()

  private val blocksDir = path / BlocksName
  private val closed = new AtomicBoolean(false)
  private val hits = new AtomicLong
  private val misses = new AtomicLong

  private val io = new ThreadPoolExecutor(IoThreads, IoThreads, 0L, TimeUnit.MILLISECONDS,
    new LinkedBlockingQueue[Runnable](), threads)
  private val writes = new ThreadPoolExecutor(WriteThreads, WriteThreads, 0L, TimeUnit.MILLISECONDS,
    new ArrayBlockingQueue[Runnable](WriteQueue), threads, new ThreadPoolExecutor.DiscardPolicy)

  /** The index's maintenance and removal notifications; after close they run on the calling thread */
  private val maintenance: Executor = r =>
    try io.execute(r)
    catch case _: RejectedExecutionException => r.run()

  private val stripes = Array.fill(Stripes)(new ReentrantLock)

  private def withStripe[A](k: BlockKey)(f: => A): A =
    val l = stripes(Math.floorMod(k.hashCode, Stripes))
    l.lock()
    try f
    finally l.unlock()

  private val index: Cache[BlockKey, Int] =
    Scaffeine()
      .executor(maintenance)
      .maximumWeight(maxBytes)
      .weigher[BlockKey, Int]((_, w) => w)
      .removalListener[BlockKey, Int]((k, _, cause) => if cause == RemovalCause.SIZE then evicted(k))
      .build[BlockKey, Int]()

  private def fileOf(k: BlockKey): os.Path = blocksDir / DiskBlockFiles.relativePath(k)

  /** Deletes an evicted block's file, unless the key was indexed again (a newer file) since. Nothing once closed: then
    * notifications run on the calling thread, which may hold another stripe, and a file left unindexed is harmless
    * (the next open's scan indexes it). Before close they always run on io, never under a caller's stripe
    */
  private def evicted(k: BlockKey): Unit =
    if !closed.get then
      withStripe(k):
        if !index.underlying.asMap().containsKey(k) then
          try os.remove(fileOf(k), checkExists = false)
          catch case NonFatal(e) => logger.warn(s"Disk cache $path: deleting evicted block ${fileOf(k)} failed: $e")

  /** True when the block is indexed on disk; false once closed, since a closed tier serves nothing */
  def contains(k: BlockKey): Boolean = !closed.get && index.underlying.asMap().containsKey(k)

  def touch(k: BlockKey): Unit = index.getIfPresent(k): Unit

  private val scan = Promise[Unit]()

  /** Completes when the scan started by open has finished, successfully or not */
  private[lucene] def scanned: Future[Unit] = scan.future

  private def startScan(): Unit =
    try io.execute(() => runScan())
    catch case _: RejectedExecutionException => scan.trySuccess(()): Unit

  /** Indexes the block files on disk, deleting temps, block files too large to be valid, and anything else not named as
    * a block file. A file is indexed under its key's stripe and only while it exists, so the scan never resurrects a
    * file deleted meanwhile; a key already indexed is replaced with the same weight, so nothing is counted twice. A
    * subdirectory that fails is logged and skipped, so it does not end the scan
    */
  private def runScan(): Unit =
    try
      if os.isDir(blocksDir) then
        val dirs = os.list(blocksDir).iterator
        while !closed.get && dirs.hasNext do
          val entry = dirs.next()
          try
            if os.isDir(entry, followLinks = false) then
              val files = os.list(entry).iterator
              while !closed.get && files.hasNext do
                scanFile(entry.last, files.next())
            else
              removeForeign(entry)
          catch
            case NonFatal(e) =>
              logger.warn(s"Disk cache $path: scanning $entry failed: $e; its blocks may be unindexed")
    catch
      case NonFatal(e) => logger.warn(s"Disk cache $path: scanning $blocksDir failed: $e; its index may be incomplete")
    finally scan.trySuccess(()): Unit

  private def scanFile(dirName: String, file: os.Path): Unit =
    val name = file.last
    def blockKey(n: String) = DiskBlockFiles.parse(n).filter(k => DiskBlockFiles.relativePath(k) == os.sub / dirName / n)
    if name.endsWith(".tmp") then
      // `<block file>.<uuid>.tmp`. A write holds its key's stripe while its temp exists: deleting under it never
      // removes the temp of a write in progress, only those left by a crash
      blockKey(name.split('.').dropRight(2).mkString(".")) match
        case Some(k) => withStripe(k)(removeForeign(file))
        case None => removeForeign(file)
    else
      blockKey(name) match
        case Some(k) =>
          // Decided under the stripe: a write may have put a newer file here since the listing
          withStripe(k):
            if os.isFile(file, followLinks = false) then
              val size = os.size(file)
              if size > DiskBlockFiles.maxEncodedLength(k) || size > Int.MaxValue then
                removeForeign(file)
              else if !closed.get then
                index.put(k, size.toInt)
            else if os.exists(file, followLinks = false) then
              removeForeign(file)
        case None => removeForeign(file)

  private def removeForeign(p: os.Path): Unit =
    try os.remove.all(p)
    catch case NonFatal(e) => logger.warn(s"Disk cache $path: deleting $p failed: $e")

  /** The block's bytes; `None` on a miss, an unreadable, invalid or oversized file (deleted and unindexed), or once
    * closed. Never fails
    */
  def read(k: BlockKey): Future[Option[Array[Byte]]] =
    if closed.get then
      Future.successful(None)
    else if !contains(k) && scan.isCompleted then
      misses.incrementAndGet()
      Future.successful(None)
    else
      // An unindexed key during the scan: its file may be there, not yet reached
      val p = Promise[Option[Array[Byte]]]()
      // Always completes the promise: a read that throws is a miss, and a fatal error is rethrown only after
      def task(): Unit =
        try p.success(readNow(k))
        catch
          case e: Throwable =>
            p.trySuccess(None)
            if !NonFatal(e) then throw e
      try io.execute(() => task())
      catch case _: RejectedExecutionException => p.trySuccess(None)
      p.future

  private def readNow(k: BlockKey): Option[Array[Byte]] =
    if closed.get then
      None
    else
      beforeRead()
      val file = fileOf(k)
      val found =
        try
          // A file larger than any valid one for the key (a stray, say) is never read into memory: it is invalid
          val encoded =
            if os.size(file) > DiskBlockFiles.maxEncodedLength(k) then
              Array.emptyByteArray
            else
              os.read.bytes(file)
          val data = DiskBlockFiles.decode(k, encoded)
          if data.isEmpty then
            logger.debug(s"Disk cache $path: block file $file is invalid; deleting it")
            discard(k, file)
          else if index.getIfPresent(k).isEmpty then
            // Found during the scan, before it reached the file; indexed only while the file is still there
            withStripe(k):
              if !closed.get && os.exists(file) then index.put(k, encoded.length)
          data
        catch
          case _: NoSuchFileException =>
            // Evicted meanwhile, or (during the scan) never there. A newer file may have been written since: unindex
            // only if there is still none
            withStripe(k):
              if !os.exists(file) then index.invalidate(k)
            None
          case NonFatal(e) =>
            readWarnings.warn(s"Disk cache $path: reading block file $file failed: $e; deleting it")
            discard(k, file)
            None
      if found.isDefined then hits.incrementAndGet() else misses.incrementAndGet()
      found

  private def discard(k: BlockKey, file: os.Path): Unit =
    withStripe(k):
      index.invalidate(k)
      try os.remove(file, checkExists = false)
      catch case NonFatal(e) => logger.warn(s"Disk cache $path: deleting block file $file failed: $e")

  /** Stores the block on disk in the background, unless it is there already. Best effort: a write may be dropped */
  def offer(k: BlockKey, data: Array[Byte]): Unit =
    if !closed.get && !contains(k) then
      writes.execute(() => write(k, data))

  private def write(k: BlockKey, data: Array[Byte]): Unit =
    withStripe(k):
      if !closed.get && !contains(k) then
        val target = fileOf(k)
        val tmp = target / os.up / s"${target.last}.${UUID.randomUUID()}.tmp"
        try
          beforeWrite()
          val encoded = DiskBlockFiles.encode(k, data)
          os.write(tmp, encoded, createFolders = true)
          os.move(tmp, target, atomicMove = true, replaceExisting = true)
          index.put(k, encoded.length)
        catch
          case NonFatal(e) =>
            try os.remove(tmp, checkExists = false)
            catch case NonFatal(_) => ()
            writeWarnings.warn(s"Disk cache $path: writing block file $target failed: $e")

  /** Warns at most once per `WarnInterval`, with the number of failures not warned of since the last warn */
  private final class RateLimitedWarn:
    private val lastWarn = new AtomicLong(NoWarn)
    private val suppressed = new AtomicLong
    private val warnings = new AtomicLong

    def warn(message: => String): Unit =
      val now = System.nanoTime()
      val last = lastWarn.get
      if (last == NoWarn || now - last >= WarnInterval) && lastWarn.compareAndSet(last, now) then
        val more = suppressed.getAndSet(0)
        warnings.incrementAndGet()
        val since = if more > 0 then s" ($more more since the last warning)" else ""
        logger.warn(s"$message$since")
      else
        suppressed.incrementAndGet()

    def logged: Long = warnings.get

  private val writeWarnings = new RateLimitedWarn
  private val readWarnings = new RateLimitedWarn

  private[lucene] def writeFailuresLogged: Long = writeWarnings.logged
  private[lucene] def readFailuresLogged: Long = readWarnings.logged

  private[lucene] def cleanUp(): Unit = index.cleanUp()

  /** Lookups that found a valid block on disk, those that did not, and the bytes of the indexed block files */
  def stats: (hits: Long, misses: Long, bytes: Long) =
    val bytes = index.underlying.policy().eviction().map(_.weightedSize().orElse(0L)).orElse(0L)
    (hits = hits.get, misses = misses.get, bytes = bytes)

  def close(): Unit =
    if closed.compareAndSet(false, true) then
      io.shutdown()
      writes.shutdown()
      try lock.release()
      catch case NonFatal(_) => ()
      try channel.close()
      catch case NonFatal(_) => ()
      held.remove(key)

object DiskTier:
  private val LockName = "cache.lock"
  private val ManifestName = "manifest"
  private val BlocksName = "blocks"
  private val FormatVersion = 1

  private val IoThreads = 4
  private val WriteThreads = 2
  private val WriteQueue = 1024
  private val Stripes = 64
  private val WarnInterval = TimeUnit.SECONDS.toNanos(60)
  private val NoWarn = Long.MinValue

  /** Disk cache directories held by this JVM. Closing any channel on a lock file drops the process's OS locks on it
    * (fcntl), so a duplicate open must be rejected here, before a second channel on cache.lock is ever opened.
    */
  private val held = ConcurrentHashMap.newKeySet[os.Path]()

  private val threadNumber = new AtomicLong
  private val threads: ThreadFactory = r =>
    val t = new Thread(r, s"lucene-aspen-disk-cache-${threadNumber.incrementAndGet()}")
    t.setDaemon(true)
    t

  def open(options: DiskCacheOptions): DiskTier =
    val dir = options.path
    // Keyed on the real path, so aliases (symlinks) of one directory collide here
    val key =
      try
        os.makeDir.all(dir)
        os.Path(dir.toNIO.toRealPath())
      catch
        case NonFatal(e) => throw new IOException(s"Disk cache directory $dir: create failed: $e", e)
    if !held.add(key) then
      throw new DiskCacheInUse(dir.toString)
    try openHeld(dir, key, options.maxBytes)
    catch
      case e: Throwable =>
        held.remove(key)
        throw e

  private def isManifestTemp(name: String): Boolean =
    name.startsWith(s"$ManifestName.") && name.endsWith(".tmp")

  private def syncDir(dir: os.Path): Unit =
    val ch = FileChannel.open(dir.toNIO, StandardOpenOption.READ)
    try ch.force(true)
    finally ch.close()

  private def openHeld(dir: os.Path, key: os.Path, maxBytes: Long): DiskTier =
    def wrap[A](what: String)(f: => A): A =
      try f
      catch
        case NonFatal(e) => throw new IOException(s"Disk cache directory $dir: $what failed: $e", e)

    val channel = wrap("open lock") {
      FileChannel.open((dir / LockName).toNIO, StandardOpenOption.CREATE, StandardOpenOption.WRITE)
    }
    var lock: FileLock = null
    try
      lock =
        try channel.tryLock()
        catch case _: OverlappingFileLockException => null
      if lock == null then
        throw new DiskCacheInUse(dir.toString)

      val manifest = dir / ManifestName
      if !wrap("check manifest") { os.exists(manifest) } then
        // A crash during a first open may leave a manifest temp; anything else is not ours
        val (temps, strangers) = wrap("list") {
          os.list(dir).filter(_.last != LockName).partition(p => isManifestTemp(p.last))
        }
        if strangers.nonEmpty then
          throw new IOException(
            s"Disk cache directory $dir is not a disk cache directory: it has no manifest and is not empty")
        wrap("delete manifest temps") { temps.foreach(os.remove(_)) }
        wrap("write manifest") {
          val tmp = dir / s"$ManifestName.${UUID.randomUUID()}.tmp"
          val mc = FileChannel.open(tmp.toNIO, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)
          try
            mc.write(java.nio.ByteBuffer.wrap(codec.DiskCacheManifest(FormatVersion).toByteArray))
            mc.force(true)
          finally mc.close()
          os.move(tmp, manifest, atomicMove = true)
          syncDir(dir)
        }
      val found = wrap("read manifest") { codec.DiskCacheManifest.parseFrom(os.read.bytes(manifest)) }
      if found.formatVersion != FormatVersion then
        throw new IOException(
          s"Disk cache directory $dir has manifest format version ${found.formatVersion}; this library knows only " +
            s"version $FormatVersion")

      wrap("create blocks") { os.makeDir.all(dir / BlocksName) }
      val tier = new DiskTier(dir, maxBytes, key, channel, lock)
      tier.startScan()
      tier
    catch
      case e: Throwable =>
        if lock != null then Try(lock.release())
        Try(channel.close())
        throw e
