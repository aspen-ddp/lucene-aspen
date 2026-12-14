package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.lucene.MirrorInUse
import org.apache.lucene.store.{IOContext, IndexInput, MMapDirectory}

import java.io.IOException
import java.nio.channels.{FileChannel, FileLock, OverlappingFileLockException}
import java.nio.file.{Files, NoSuchFileException, StandardCopyOption, StandardOpenOption}
import java.util.{Optional, UUID}
import java.util.concurrent.ConcurrentHashMap
import scala.jdk.CollectionConverters.*
import scala.util.Try
import scala.util.control.NonFatal

/** The mirror's on-disk subdirectory for one index: `<root>/<indexId>/`.
  *
  * Holds an OS lock (`mirror.lock`), a `manifest`, one complete file per file id (named by the id) and in-flight
  * downloads (`<id>.<random>.tmp`). A file under its id name is always complete: it appears only by an atomic move of a
  * fsynced temp. Reads go through an internal MMapDirectory, which groups files into shared arenas by the segment of
  * the name each was opened under (`openInput`), as it groups the files of a plain index by their own names.
  *
  * Thread-safe for isLocal, localIds, length, remove, openTemp, dropMismatched and openInput. A LocalTemp has a single
  * writer.
  */
final class LocalStore private (
    val dir: os.Path,
    private val key: os.Path,
    private val channel: FileChannel,
    private val lock: FileLock,
    private val mmap: MMapDirectory,
    private val names: ConcurrentHashMap[String, String],
    initialBytes: Long
):
  /** Bytes of complete files plus bytes written so far to temps in flight. A running total, never a listing */
  private val bytes = new java.util.concurrent.atomic.AtomicLong(initialBytes)

  /** The local size: complete files plus in-flight temps' bytes written so far. Cheap: no listing */
  def localBytes: Long = bytes.get

  private[impl] def addBytes(n: Long): Unit = bytes.addAndGet(n)

  /** Tests inject local failures here; read at every LocalTemp.write */
  @volatile private[lucene] var beforeTempWrite: () => Unit = () => ()

  private lazy val realFileStore: java.nio.file.FileStore = Files.getFileStore(dir.toNIO)

  /** Tests: looks up the file system free-space checks and reservations use, in place of the real one */
  @volatile private[lucene] var fileStoreForTests: Option[() => java.nio.file.FileStore] = None

  /** The file system the mirror directory is on: free-space checks and reservations are per file system. Looked up
    * on first use only
    */
  def fileStore: java.nio.file.FileStore = fileStoreForTests.fold(realFileStore)(_())

  private def file(id: UUID): os.Path = dir / id.toString

  private def io[A](what: String)(f: => A): A =
    try f
    catch
      case e: IOException => throw e
      case NonFatal(e) => throw new IOException(s"Mirror directory $dir: $what failed: $e", e)

  def isLocal(id: UUID): Boolean = Files.isRegularFile(file(id).toNIO)

  def localIds(): Set[UUID] =
    io("list") {
      os.list(dir).flatMap(p => LocalStore.parseId(p.last)).toSet
    }

  def length(id: UUID): Option[Long] =
    try Some(Files.size(file(id).toNIO))
    catch case _: NoSuchFileException => None

  def openTemp(id: UUID): LocalTemp =
    val path = dir / s"$id.${UUID.randomUUID()}.tmp"
    // Under the commit lock, so a close cannot begin between the check and the temp's creation
    commitLock.synchronized:
      if closed.get then
        throw new IOException("closed")
      io("create temp") {
        new LocalTemp(this, id, path, FileChannel.open(path.toNIO, StandardOpenOption.CREATE_NEW,
          StandardOpenOption.WRITE))
      }

  def remove(id: UUID): Unit =
    io("remove") {
      val size = length(id)
      // Only the call that deletes the file subtracts it, so concurrent removes count once
      if Files.deleteIfExists(file(id).toNIO) then
        size.foreach(n => bytes.addAndGet(-n))
    }
    names.remove(id.toString)

  /** Deletes ids present in `lengths` whose local size differs; returns them */
  def dropMismatched(lengths: Map[UUID, Long]): Set[UUID] =
    lengths.collect {
      case (id, len) if length(id).exists(_ != len) =>
        remove(id)
        id
    }.toSet

  /** Opens the local copy of `id`, the file named `name` in the index. The name sets the file's arena group */
  def openInput(id: UUID, name: String, context: IOContext): IndexInput =
    names.put(id.toString, name)
    mmap.openInput(id.toString, context)

  /** The arena group of a local file name: that of the index name it was last opened under */
  private[impl] def groupOf(fileName: String): Optional[String] = LocalStore.groupOf(names, fileName)

  private val closed = new java.util.concurrent.atomic.AtomicBoolean(false)

  /** Whether `close` has begun: no temp writes or commits succeed after it */
  private[impl] def isClosed: Boolean = closed.get

  private[impl] val commitLock = new Object

  def close(): Unit =
    commitLock.synchronized:
      if closed.compareAndSet(false, true) then
        doClose()

  private def doClose(): Unit =
    try mmap.close()
    catch case NonFatal(_) => ()
    try lock.release()
    catch case NonFatal(_) => ()
    try channel.close()
    catch case NonFatal(_) => ()
    LocalStore.held.remove(key)

  private[impl] def syncDir(): Unit = LocalStore.syncDir(dir)

final class LocalTemp private[impl] (store: LocalStore, id: UUID, path: os.Path, ch: FileChannel):
  /** Bytes this temp has added to the store's total, until they are settled (the temp becomes a complete file, which
    * keeps them, or is deleted, which gives them back). Single writer, but abandon may come from another thread
    */
  private val written = new java.util.concurrent.atomic.AtomicLong(0)
  private val settled = new java.util.concurrent.atomic.AtomicBoolean(false)

  /** Takes this temp's bytes back out of the store's total, once */
  private def release(): Unit =
    if settled.compareAndSet(false, true) then
      store.addBytes(-written.get)

  def write(b: Array[Byte], off: Int, len: Int): Unit =
    store.beforeTempWrite()
    if store.isClosed then
      throw new IOException("closed")
    try
      val buf = java.nio.ByteBuffer.wrap(b, off, len)
      while buf.hasRemaining do
        val n = ch.write(buf)
        written.addAndGet(n)
        store.addBytes(n)
    catch
      case e: IOException => throw e
      case NonFatal(e) => throw new IOException(s"Writing $path failed: $e", e)

  /** Makes the file visible under its id, durably; true if it did. If the id already exists, or the store has closed,
    * the temp is deleted instead and it returns false
    */
  def commit(): Boolean =
    try
      if store.isClosed then
        abandon()
        false
      else
        commitOpen()
    catch
      case e: IOException =>
        abandon()
        throw e
      case NonFatal(e) =>
        abandon()
        throw new IOException(s"Committing $path failed: $e", e)

  private def commitOpen(): Boolean =
    ch.force(true)
    ch.close()
    val target = store.dir / id.toString
    // Under the store's commit lock, so a close cannot slip in between the check and the move
    store.commitLock.synchronized:
      if store.isClosed || Files.exists(target.toNIO) then
        Files.deleteIfExists(path.toNIO)
        release()
        false
      else
        Files.move(path.toNIO, target.toNIO, StandardCopyOption.ATOMIC_MOVE)
        // The bytes are now a complete file's, which the total keeps
        settled.set(true)
        store.syncDir()
        true

  def abandon(): Unit =
    try ch.close()
    catch case NonFatal(_) => ()
    try Files.deleteIfExists(path.toNIO)
    catch case NonFatal(_) => ()
    release()

object LocalStore:
  private val LockName = "mirror.lock"
  private val ManifestName = "manifest"

  /** Mirror dirs held by this JVM. Closing any channel on a lock file drops the process's OS locks on it (fcntl), so a
    * duplicate open must be rejected here, before a second channel on mirror.lock is ever opened.
    */
  private val held = java.util.concurrent.ConcurrentHashMap.newKeySet[os.Path]()

  /** A file id from a complete-file name; anything else (temps, lock, manifest, strangers) is None */
  private def parseId(name: String): Option[UUID] =
    Try(UUID.fromString(name)).toOption.filter(_.toString == name)

  /** Local files are named by file id, so `GROUP_BY_SEGMENT` is applied to the index name the file was opened under */
  private def groupOf(names: ConcurrentHashMap[String, String], fileName: String): Optional[String] =
    val name = names.get(fileName)
    if name == null then Optional.empty() else MMapDirectory.GROUP_BY_SEGMENT.apply(name)

  private def syncDir(dir: os.Path): Unit =
    val ch = FileChannel.open(dir.toNIO, StandardOpenOption.READ)
    try ch.force(true)
    finally ch.close()

  def open(root: os.Path, indexId: UUID): LocalStore =
    val dir = root / indexId.toString
    // Keyed on the real path, so aliases (symlinked roots) of one directory collide here
    val key =
      try
        os.makeDir.all(dir)
        os.Path(dir.toNIO.toRealPath())
      catch
        case NonFatal(e) => throw new IOException(s"Mirror directory $dir: create failed: $e", e)
    if !held.add(key) then
      throw new MirrorInUse(dir.toString)
    try openHeld(dir, key, indexId)
    catch
      case e: Throwable =>
        held.remove(key)
        throw e

  private def openHeld(dir: os.Path, key: os.Path, indexId: UUID): LocalStore =
    def wrap[A](what: String)(f: => A): A =
      try f
      catch
        case e: MirrorInUse => throw e
        case NonFatal(e) => throw new IOException(s"Mirror directory $dir: $what failed: $e", e)

    val channel = wrap("open lock") {
      FileChannel.open((dir / LockName).toNIO, StandardOpenOption.CREATE, StandardOpenOption.WRITE)
    }
    var lock: FileLock = null
    var mmap: MMapDirectory = null
    try
      lock =
        try channel.tryLock()
        catch case _: OverlappingFileLockException => null
      if lock == null then
        throw new MirrorInUse(dir.toString)

      val manifest = dir / ManifestName
      wrap("manifest") {
        if os.exists(manifest) then
          None
        else
          val tmp = dir / s"$ManifestName.${UUID.randomUUID()}.tmp"
          val mc = FileChannel.open(tmp.toNIO, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)
          try
            mc.write(java.nio.ByteBuffer.wrap(MirrorManifest(indexId).toArray))
            mc.force(true)
          finally mc.close()
          Files.move(tmp.toNIO, manifest.toNIO, StandardCopyOption.ATOMIC_MOVE)
          syncDir(dir)
      }
      val found = MirrorManifest.fromArray(wrap("read manifest") { os.read.bytes(manifest) })
      if found.indexId != indexId then
        throw new IOException(
          s"Mirror directory $dir belongs to index ${found.indexId}, not index $indexId")

      wrap("clean temps") {
        os.list(dir).filter(_.last.endsWith(".tmp")).foreach(p => os.remove(p))
      }
      val names = new ConcurrentHashMap[String, String]()
      mmap = wrap("mmap") { new MMapDirectory(dir.toNIO) }
      mmap.setGroupingFunction(fileName => groupOf(names, fileName))
      val initial = wrap("size") {
        os.list(dir).filter(p => parseId(p.last).isDefined).map(p => Files.size(p.toNIO)).sum
      }
      new LocalStore(dir, key, channel, lock, mmap, names, initial)
    catch
      case e: Throwable =>
        if mmap != null then Try(mmap.close())
        if lock != null then Try(lock.release())
        Try(channel.close())
        throw e
