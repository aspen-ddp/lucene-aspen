package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.aspen.client.InvalidObject
import io.github.aspen_ddp.lucene.{AspenIndex, CachedBlock, DirectoryOptions, LeaseLost}
import org.apache.lucene.store.{AlreadyClosedException, DataAccessHint, IOContext, IndexInput, RandomAccessInput}
import scribe.Logging

import java.io.{EOFException, IOException}
import java.nio.{ByteBuffer, ByteOrder}
import java.nio.file.NoSuchFileException
import java.util.{Objects, Optional}
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal

/** What a master input shares with its clones and slices: the file's chunks and the master's registration */
private[impl] final class OpenFile(val name: String, val chunks: ChunkReader, val leases: LeaseManager,
                                   val registration: Registration, val options: DirectoryOptions):
  @volatile var closed = false

  /** Waits for a read, bounded by `ioTimeout` (each Aspen read is itself bounded by it). A chunk that is gone is
    * `LeaseLost` when this instance's lease may have been reclaimed, else an `IOException` naming it
    */
  def await[T](f: Future[T])(using ExecutionContext): T =
    Blocking.await(f.transform(identity, gone), options.ioTimeout * 2, s"reading $name")

  private def gone(e: Throwable): Throwable = e match
    case i: InvalidObject if i.provesDeletion =>
      val chunk = chunks.chunkOf(i.pointer).fold("?")(_.toString)
      if leases.isLost || registration.generation != leases.generation then
        new LeaseLost(s"File $name: chunk $chunk was reclaimed after this instance's reader lease was lost; " +
          "reopen the reader")
      else new IOException(s"File $name: chunk $chunk no longer exists")
    case other => other

/** Reads a file of an index from Aspen through the block cache (remote mode). The bytes of the current block are held,
  * so most reads copy from it. `pos` is relative to this input's `[base, base + len)` in the file. Only the master
  * (the input `open` returns) unregisters, on `close`; clones and slices share its registration, and a read of theirs
  * that needs a block after the master closed throws `AlreadyClosedException`. See "Reading" in docs/Design.md
  */
final class AspenIndexInput private (desc: String, file: OpenFile, base: Long, len: Long, isMaster: Boolean,
                                     private var readAhead: Boolean)(using ExecutionContext)
  extends IndexInput(desc) with RandomAccessInput with Logging:

  private val chunks = file.chunks
  private var pos = 0L
  /** The block held, at file positions `[blockStart, blockEnd)`; null (and the range empty) before the first read */
  private var block: CachedBlock = null
  private var blockStart = 0L
  private var blockEnd = 0L
  private val scratch = new Array[Byte](8)
  /** For bulk decodes (`readLongs`, `readInts`, `readFloats`): allocated on the first, little-endian */
  private var bulk: ByteBuffer = null

  private[impl] def registration: Registration = file.registration

  override def length(): Long = len

  override def getFilePointer: Long = pos

  override def seek(p: Long): Unit =
    if p < 0 then throw new IllegalArgumentException(s"Negative seek position $p: $this")
    if p > len then throw new EOFException(s"Seek to $p past the end ($len): $this")
    pos = p

  override def readByte(): Byte =
    if pos >= len then throw new EOFException(s"Read past the end ($len): $this")
    val b = byteAt(base + pos)
    pos += 1
    b

  override def readBytes(dst: Array[Byte], off: Int, n: Int): Unit =
    if n > len - pos then throw new EOFException(s"Read of $n bytes at $pos past the end ($len): $this")
    copyAt(base + pos, dst, off, n)
    pos += n

  // ---- Decoding at the file pointer: one check of the held block per value, or per block for bulk reads ----

  override def readShort(): Short =
    val v = littleEndian(pos, 2).toShort
    pos += 2
    v

  override def readInt(): Int =
    val v = littleEndian(pos, 4).toInt
    pos += 4
    v

  override def readLong(): Long =
    val v = littleEndian(pos, 8)
    pos += 8
    v

  /** Decoded from 8 bytes read at once from the held block when it and this input hold them (a VInt is at most 5),
    * checking only the bytes used; else, or when malformed or stale, a byte at a time as `DataInput` does
    */
  override def readVInt(): Int =
    val abs = base + pos
    if len - pos >= 8 && holds(abs) && abs + 8 <= blockEnd then
      val i = (abs - blockStart).toInt
      val w = block.longAt(i)
      var b = w.toByte
      var v = b & 0x7f
      var k = 1
      while b < 0 && k < 5 do
        b = (w >>> (8 * k)).toByte
        v |= (b & 0x7f) << (7 * k)
        k += 1
      if b >= 0 && block.valid(i, k) then
        pos += k
        v
      else super.readVInt()
    else super.readVInt()

  /** As `readVInt`, for the longest VLong (9 bytes): its first 8 bytes at once, then the 9th */
  override def readVLong(): Long =
    val abs = base + pos
    if len - pos >= 9 && holds(abs) && abs + 9 <= blockEnd then
      val i = (abs - blockStart).toInt
      val w = block.longAt(i)
      var b = w.toByte
      var v = b & 0x7fL
      var k = 1
      while b < 0 && k < 9 do
        b = if k < 8 then (w >>> (8 * k)).toByte else block.byteAt(i + 8)
        v |= (b & 0x7fL) << (7 * k)
        k += 1
      if b >= 0 && block.valid(i, k) then
        pos += k
        v
      else super.readVLong()
    else super.readVLong()

  override def readLongs(dst: Array[Long], off: Int, n: Int): Unit =
    Objects.checkFromIndexSize(off, n, dst.length)
    decodeBulk(n, 3)((b, at, k) => b.asLongBuffer().get(dst, off + at, k))

  override def readInts(dst: Array[Int], off: Int, n: Int): Unit =
    Objects.checkFromIndexSize(off, n, dst.length)
    decodeBulk(n, 2)((b, at, k) => b.asIntBuffer().get(dst, off + at, k))

  override def readFloats(dst: Array[Float], off: Int, n: Int): Unit =
    Objects.checkFromIndexSize(off, n, dst.length)
    decodeBulk(n, 2)((b, at, k) => b.asFloatBuffer().get(dst, off + at, k))

  /** Reads `n` values of `1 << shift` bytes at the file pointer: copies up to `BulkBytes` at a time (`copyAt`, one
    * check per block) into `bulk`, then `decode(bulk, valuesBefore, values)` decodes them
    */
  private inline def decodeBulk(n: Int, inline shift: Int)(inline decode: (ByteBuffer, Int, Int) => Unit): Unit =
    if (n.toLong << shift) > len - pos then
      throw new EOFException(s"Read of ${n.toLong << shift} bytes at $pos past the end ($len): $this")
    if bulk == null then bulk = ByteBuffer.allocate(AspenIndexInput.BulkBytes).order(ByteOrder.LITTLE_ENDIAN)
    var done = 0
    while done < n do
      val k = math.min(n - done, AspenIndexInput.BulkBytes >> shift)
      val bytes = k << shift
      copyAt(base + pos, bulk.array, 0, bytes)
      pos += bytes
      bulk.clear().limit(bytes)
      decode(bulk, done, k)
      done += k

  // ---- RandomAccessInput: positions relative to this input, the file pointer unchanged ----

  override def readByte(p: Long): Byte =
    checkRange(p, 1)
    byteAt(base + p)

  override def readBytes(p: Long, dst: Array[Byte], off: Int, n: Int): Unit =
    checkRange(p, n)
    copyAt(base + p, dst, off, n)

  override def readShort(p: Long): Short = littleEndian(p, 2).toShort

  override def readInt(p: Long): Int = littleEndian(p, 4).toInt

  override def readLong(p: Long): Long = littleEndian(p, 8)

  /** The little-endian value of the `n` (2, 4 or 8) bytes at `p`: read from the held block and checked once when it
    * holds them all, else copied
    */
  private inline def littleEndian(p: Long, inline n: Int): Long =
    checkRange(p, n)
    val abs = base + p
    if holds(abs) && abs + n <= blockEnd then
      val i = (abs - blockStart).toInt
      val v = inline n match
        case 2 => block.shortAt(i).toLong
        case 4 => block.intAt(i).toLong
        case 8 => block.longAt(i)
      if block.valid(i, n) then v else littleEndianCopied(abs, n)
    else littleEndianCopied(abs, n)

  private def littleEndianCopied(abs: Long, n: Int): Long =
    copyAt(abs, scratch, 0, n)
    var v = 0L
    var i = n - 1
    while i >= 0 do
      v = (v << 8) | (scratch(i) & 0xffL)
      i -= 1
    v

  private def checkRange(p: Long, n: Int): Unit =
    if p < 0 || n < 0 || p > len - n then throw new EOFException(s"Read of $n bytes at $p outside [0, $len): $this")

  // ---- Blocks ----

  private def holds(abs: Long): Boolean = abs >= blockStart && abs < blockEnd

  /** The byte read from the held block, then checked; reloaded when not held or stale */
  private def byteAt(abs: Long): Byte =
    if holds(abs) then
      val i = (abs - blockStart).toInt
      val b = block.byteAt(i)
      if block.valid(i, 1) then b else byteAtLoading(abs)
    else
      byteAtLoading(abs)

  private def byteAtLoading(abs: Long): Byte =
    var b: Byte = 0
    loadUntil(abs): i =>
      b = block.byteAt(i)
      block.valid(i, 1)
    b

  /** Runs `read` (given the offset of `abs` in the block) on the held block if it holds `abs`, then on the block
    * loaded again, until `read` reports that what it read was valid: the block's slots were not reused meanwhile.
    * Attempts 1-3 load through the cache; after that the load bypasses it (a `HeapBlock`, never stale), so a read
    * completes however busy the cache
    */
  private inline def loadUntil(abs: Long)(inline read: Int => Boolean): Unit =
    var done = holds(abs) && read((abs - blockStart).toInt)
    var attempt = 0
    while !done do
      attempt += 1
      load(abs, attempt)
      done = read((abs - blockStart).toInt)

  /** Makes the block holding file position `abs` the current one, through the cache for the first
    * `AspenIndexInput.CachedAttempts` attempts and uncached after, then, on a read's first attempt, starts the
    * read-ahead if enabled
    */
  private def load(abs: Long, attempt: Int): Unit =
    ensureOpen()
    val (c, b) = chunks.locate(abs)
    block = file.await(
      if attempt <= AspenIndexInput.CachedAttempts then chunks.block(c, b) else chunks.blockUncached(c, b))
    blockStart = chunks.blockStart(c, b)
    blockEnd = blockStart + block.length
    if readAhead && attempt == 1 then chunks.prefetchAfter(abs, file.options.readAheadBlocks)

  /** Copies the bytes from `abs` to the end of its block, at most `max`, into `dst` at `off`; returns how many */
  private def copyFromBlock(abs: Long, dst: Array[Byte], off: Int, max: Int): Int =
    var k = 0
    loadUntil(abs): i =>
      k = math.min(max, block.length - i)
      block.copyTo(i, dst, off, k)
      block.valid(i, k)
    k

  /** Copies the file's bytes `[abs, abs + n)`: from the current block, then a block at a time, or in one read of the
    * rest when that is more than a block. A block found stale after its bytes were copied is copied again from a
    * fresh one, so `dst` may be written twice. A read that fails or times out never writes `dst` after it fails, but
    * what was copied before is left there: a redo of a stale block that fails may leave that block's stale bytes
    */
  private def copyAt(abs0: Long, dst: Array[Byte], off0: Int, n: Int): Unit =
    var abs = abs0
    var off = off0
    var left = n
    while left > 0 do
      if !holds(abs) && left > file.options.blockSize then
        ensureOpen()
        val end = abs + left
        // Copied here, after the wait: a read that failed or timed out leaves `dst` alone
        val stale = chunks.copy(file.await(chunks.blocks(abs, left)), abs, dst, off, left)
        if readAhead then chunks.prefetchAfter(end - 1, file.options.readAheadBlocks)
        stale.foreach: start =>
          val from = math.max(abs, start)
          copyFromBlock(from, dst, off + (from - abs).toInt, (end - from).toInt)
        left = 0
      else
        val k = copyFromBlock(abs, dst, off, left)
        abs += k
        off += k
        left -= k

  private def ensureOpen(): Unit =
    if file.closed then throw new AlreadyClosedException(s"Input is closed: $this")

  // ---- Lifecycle ----

  override def clone(): AspenIndexInput =
    ensureOpen()
    val c = new AspenIndexInput(desc, file, base, len, isMaster = false, readAhead)
    c.pos = pos
    c.block = block
    c.blockStart = blockStart
    c.blockEnd = blockEnd
    c

  override def slice(sliceDescription: String, offset: Long, length: Long): IndexInput =
    if offset < 0 || length < 0 || offset > len - length then
      throw new IllegalArgumentException(s"slice() $sliceDescription out of bounds: offset=$offset, length=$length, " +
        s"fileLength=$len: $this")
    ensureOpen()
    new AspenIndexInput(getFullSliceDescription(sliceDescription), file, base + offset, length, isMaster = false, readAhead)

  override def prefetch(offset: Long, length: Long): Unit =
    ensureOpen()
    if offset >= 0 && length > 0 && offset < len then
      chunks.prefetch(base + offset, math.min(length, len - offset))

  /** As `prefetch`, completing once the blocks of the range are loaded (kept in the cache unless served as a
    * `HeapBlock`); fails if a load fails
    */
  private[lucene] def prefetchLoaded(offset: Long, length: Long): Future[Unit] =
    ensureOpen()
    if offset >= 0 && length > 0 && offset < len then
      chunks.prefetchLoaded(base + offset, math.min(length, len - offset))
    else Future.unit

  override def updateIOContext(context: IOContext): Unit = readAhead = AspenIndexInput.readsAhead(context)

  override def isLoaded(): Optional[java.lang.Boolean] = Optional.empty()

  /** The master unregisters, best effort: a registration left behind is removed once it is below the open floor */
  override def close(): Unit =
    if isMaster && !file.closed then
      file.closed = true
      try Blocking.await(file.leases.unregister(file.registration), file.options.ioTimeout * 2, s"closing ${file.name}")
      catch case NonFatal(e) => logger.warn(s"Unregistration of ${file.name} on close failed: $e")

object AspenIndexInput extends Logging:
  /** Loads of a block through the cache one read makes, each found stale, before it loads the block uncached */
  private val CachedAttempts = 3

  /** The most bytes a bulk decode copies at once */
  private val BulkBytes = 4096

  /** Sequential reads (merges, checksums) read ahead; random ones do not */
  private def readsAhead(context: IOContext): Boolean =
    context.context() == IOContext.Context.MERGE || context.hints().contains(DataAccessHint.SEQUENTIAL)

  /** Opens `name`: looks up its entry, registers in its readers object, then reads its chunk pointers. A missing entry,
    * or a readers object that has been freed (the file was deleted and reclaimed), is `NoSuchFileException`; any other
    * failure, a timeout included, is an `IOException`. The input reads `[0, entry.length)` as looked up, so a file
    * still being written is readable up to the length committed then. `afterLookup` runs between the lookup and the
    * registration (tests race a reclaim there)
    */
  def open(name: String, index: AspenIndex, table: FileTable, leases: LeaseManager, options: DirectoryOptions,
           context: IOContext, afterLookup: () => Unit = () => ())(using ExecutionContext): AspenIndexInput =
    val reader = index.client.withReadTimeout(options.ioTimeout)
    val entry = Blocking.await(table.lookup(name, reader), options.ioTimeout * 2, s"opening ${index.name}/$name")
      .getOrElse(throw new NoSuchFileException(name))
    afterLookup()
    openEntry(name, entry, index, table, leases, options, context)

  /** `open` of `name` given its `entry`, as just looked up */
  def openEntry(name: String, entry: FileEntry, index: AspenIndex, table: FileTable, leases: LeaseManager,
                options: DirectoryOptions, context: IOContext)(using ExecutionContext): AspenIndexInput =
    val reader = index.client.withReadTimeout(options.ioTimeout)
    val timeout = options.ioTimeout * 2
    val what = s"opening ${index.name}/$name"
    val registering = leases.register(entry)
    val registration =
      try Blocking.await(registering, timeout, what)
      catch
        case e: NoSuchFileException => // only a freed readers object: LeaseManager reports nothing else this way
          val n = new NoSuchFileException(name, null, "the file was deleted")
          n.initCause(e)
          throw n
        case NonFatal(e) =>
          // A wait that timed out leaves the registration running (its last commit may outlast the wait): if it
          // succeeds after all, nothing would ever release it
          registering.foreach: r =>
            leases.unregister(r).failed.foreach: u =>
              logger.warn(s"Unregistration of $name after a failed open failed: $u")
          throw e
    // Anything that fails after the registration releases it before the failure is thrown
    val chunks =
      try
        val pointers = Blocking.await(table.chunkPointers(entry, reader), timeout, what)
        new ChunkReader(entry, pointers, reader, options.blockCache, options.blockSize)
      catch
        case NonFatal(e) =>
          try Blocking.await(leases.unregister(registration), timeout, s"unregistering ${index.name}/$name")
          catch case NonFatal(u) => logger.warn(s"Unregistration of $name after a failed open failed: $u")
          throw e
    val file = new OpenFile(name, chunks, leases, registration, options)
    new AspenIndexInput(s"AspenIndexInput(${index.name}/$name)", file, 0L, entry.length, isMaster = true,
      readsAhead(context))
