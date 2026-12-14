package io.github.aspen_ddp.lucene

import io.github.aspen_ddp.lucene.impl.{FileEntry, SwitchingIndexInput}
import org.apache.lucene.store.{IOContext, IndexInput, MemorySegmentAccessInput, RandomAccessInput}

import java.io.IOException
import java.nio.{ByteBuffer, ByteOrder}
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}

/** Inputs a mirror directory opens remotely, for a file not local yet, that switch to the local copy once it is
  * downloaded. Directories run on the global context, because tests block in the mirror's download hooks
  */
class SwitchingInputSuite extends LuceneAspenSuite:
  private val opts = DirectoryOptions(leaseRenewInterval = 200.millis, leaseExpiry = 30.seconds,
    reclaimInterval = 1.hour, reclaimGrace = Duration.Zero, ioTimeout = 20.seconds, writeBufferSize = 1024,
    blockSize = 512, holder = "switching")

  private val global = ExecutionContext.global

  private val FileLength = 20000

  private def remote(index: AspenIndex): AspenDirectory = AspenDirectory.open(index, opts)(using global)

  /** A mirror directory with a block cache of its own, so its remote loads can be counted */
  private def mirrored(index: AspenIndex, cache: BlockCache): AspenDirectory =
    AspenDirectory.open(index, opts.copy(blockCache = cache, mirror = Some(MirrorOptions(os.temp.dir()))))(
      using global)

  private def mirrorOf(d: AspenDirectory) = d.localMirror.get

  /** Every block the cache was asked for: a remote input's reads ask, a local input's never do */
  private def loads(cache: BlockCache): Long =
    val s = cache.stats
    s.hits + s.misses

  /** Writes `n` random bytes as `name` through `r`; returns them */
  private def write(r: AspenDirectory, name: String, n: Int = FileLength): Array[Byte] =
    val bytes = new Array[Byte](n)
    new java.util.Random(n.toLong * 31 + name.hashCode).nextBytes(bytes)
    val out = r.createOutput(name, IOContext.DEFAULT)
    out.writeBytes(bytes, 0, bytes.length)
    out.close()
    bytes

  private def entry(d: AspenDirectory, name: String): FileEntry = d.lookupEntries(Seq(name))(name)

  /** Downloads `name` into `d`'s mirror, in the background */
  private def download(d: AspenDirectory, name: String): Future[Unit] =
    val e = entry(d, name)
    Future(scala.concurrent.blocking(d.ensureLocal(Seq(name -> e))))(using global)

  private def read(in: IndexInput, n: Int): Array[Byte] =
    val b = new Array[Byte](n)
    in.readBytes(b, 0, n)
    b

  private def slice(bytes: Array[Byte], from: Long, n: Int): Array[Byte] =
    java.util.Arrays.copyOfRange(bytes, from.toInt, from.toInt + n)

  private def intAt(bytes: Array[Byte], at: Int): Int = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).getInt(at)

  private def longAt(bytes: Array[Byte], at: Int): Long =
    ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).getLong(at)

  private def local(in: IndexInput): Boolean = in.asInstanceOf[SwitchingIndexInput].readsLocally

  /** A gate for the mirror's downloads: every file waits in `beforeFile` until `open` */
  private class Gate:
    private val latch = new CountDownLatch(1)
    def hook: UUID => Unit = _ =>
      if !latch.await(30, TimeUnit.SECONDS) then throw new IOException("gate never opened")
    def open(): Unit = latch.countDown()

  private def withDirs[T](dirs: AspenDirectory*)(body: => T): T =
    try body
    finally dirs.foreach(d => try d.close() catch case _: Throwable => ())

  atest("an input opened before its file is local reads the same bytes after it switches"):
    newIndex().flatMap: index =>
      blockingly:
        val cache = new BlockCache(1L << 22)
        val r = remote(index)
        val d = mirrored(index, cache)
        withDirs(r, d):
          val bytes = write(r, "x.bin")
          val gate = new Gate
          mirrorOf(d).beforeFile = gate.hook
          val done = download(d, "x.bin")
          val in = d.openInput("x.bin", IOContext.DEFAULT)
          try
            in shouldBe a [SwitchingIndexInput]
            in should not be a [MemorySegmentAccessInput]
            val head = read(in, 5000)
            local(in) should be (false)
            loads(cache) should be > 0L
            gate.open()
            Await.result(done, 30.seconds)
            mirrorOf(d).store.isLocal(entry(d, "x.bin").fileId) should be (true)
            val before = loads(cache)
            val rest = read(in, FileLength - 5000)
            (head ++ rest) should be (bytes)
            local(in) should be (true)
            in should not be a [MemorySegmentAccessInput]
            in.seek(17)
            in.readByte() should be (bytes(17))
            loads(cache) should be (before)
          finally
            gate.open()
            in.close()

  atest("clones and slices switch at their own positions"):
    newIndex().flatMap: index =>
      blockingly:
        val cache = new BlockCache(1L << 22)
        val r = remote(index)
        val d = mirrored(index, cache)
        withDirs(r, d):
          val bytes = write(r, "x.bin")
          val in = d.openInput("x.bin", IOContext.DEFAULT)
          try
            read(in, 100) should be (slice(bytes, 0, 100))
            val clone = in.clone()
            clone.seek(3000)
            read(clone, 10) should be (slice(bytes, 3000, 10))
            val s = in.slice("s", 1000, 8000)
            s.seek(500)
            s.readByte() should be (bytes(1500))
            val ss = s.slice("ss", 100, 2000)
            ss.seek(50)
            ss.readByte() should be (bytes(1150))
            val random = in.randomAccessSlice(200, 400)
            random.readLong(8) should be (longAt(bytes, 208))
            Seq(in, clone, s, ss).foreach(i => local(i) should be (false))
            Await.result(download(d, "x.bin"), 30.seconds)
            val before = loads(cache)
            // Each at its own position, unmoved by the switch
            in.getFilePointer should be (100L)
            clone.getFilePointer should be (3010L)
            s.getFilePointer should be (501L)
            ss.getFilePointer should be (51L)
            read(in, 1000) should be (slice(bytes, 100, 1000))
            read(clone, 1000) should be (slice(bytes, 3010, 1000))
            read(s, 100) should be (slice(bytes, 1501, 100))
            read(ss, 100) should be (slice(bytes, 1151, 100))
            s.asInstanceOf[RandomAccessInput].readInt(4) should be (intAt(bytes, 1004))
            ss.asInstanceOf[RandomAccessInput].readLong(16) should be (longAt(bytes, 1116))
            random.readLong(16) should be (longAt(bytes, 216))
            Seq(in, clone, s, ss).foreach(i => local(i) should be (true))
            // Views made after the switch read locally from the start
            val later = in.clone()
            later.getFilePointer should be (1100L)
            read(later, 50) should be (slice(bytes, 1100, 50))
            local(later) should be (true)
            Seq(in, clone, s, ss, later).foreach(_ should not be a [MemorySegmentAccessInput])
            loads(cache) should be (before)
            // Past the end still fails, locally
            an [java.io.EOFException] should be thrownBy ss.seek(2001)
          finally in.close()

  atest("reads from several threads across the switch return the file's bytes"):
    newIndex().flatMap: index =>
      blockingly:
        val cache = new BlockCache(1L << 22)
        val r = remote(index)
        val d = mirrored(index, cache)
        withDirs(r, d):
          val bytes = write(r, "x.bin", 64 * 1024)
          val gate = new Gate
          mirrorOf(d).beforeFile = gate.hook
          val done = download(d, "x.bin")
          val in = d.openInput("x.bin", IOContext.DEFAULT)
          val shared = in.slice("shared", 4096, 32 * 1024)
          val switched = new AtomicBoolean(false)
          val pool = Executors.newFixedThreadPool(8)
          try
            val workers = (0 until 8).map: t =>
              pool.submit: () =>
                val rnd = new java.util.Random(t)
                var after = 0
                var reads = 0
                // Until 200 rounds after the switch
                while after < 200 do
                  if switched.get then after += 1
                  val fromSlice = rnd.nextBoolean()
                  val view = if fromSlice then shared.clone() else in.clone()
                  val base = if fromSlice then 4096 else 0
                  val pos = rnd.nextInt(view.length.toInt - 1)
                  val n = 1 + rnd.nextInt(math.min(3000, view.length.toInt - pos))
                  view.seek(pos)
                  val got = read(view, n)
                  if !java.util.Arrays.equals(got, slice(bytes, base + pos, n)) then
                    throw new AssertionError(s"thread $t read wrong bytes at ${base + pos}, length $n")
                  if n >= 8 then
                    val p = rnd.nextInt(n - 7)
                    val v = view.asInstanceOf[RandomAccessInput].readLong(pos + p)
                    if v != longAt(bytes, base + pos + p) then
                      throw new AssertionError(s"thread $t read a wrong long at ${base + pos + p}")
                  reads += 1
                reads
            Thread.sleep(200)
            gate.open()
            Await.result(done, 30.seconds)
            switched.set(true)
            workers.map(_.get(60, TimeUnit.SECONDS)).sum should be > 1600
            val before = loads(cache)
            val c = in.clone()
            read(c, 100) should be (slice(bytes, 0, 100))
            local(c) should be (true)
            loads(cache) should be (before)
          finally
            gate.open()
            pool.shutdownNow()
            in.close()

  atest("a failed local open leaves the input reading remotely"):
    newIndex().flatMap: index =>
      blockingly:
        val cache = new BlockCache(1L << 22)
        val r = remote(index)
        val d = mirrored(index, cache)
        withDirs(r, d):
          val bytes = write(r, "x.bin")
          val id = entry(d, "x.bin").fileId
          val in = d.openInput("x.bin", IOContext.DEFAULT)
          try
            read(in, 100) should be (slice(bytes, 0, 100))
            Await.result(download(d, "x.bin"), 30.seconds)
            // The local copy goes between the download's completion and the input's next read: its local open fails
            mirrorOf(d).store.remove(id)
            val before = loads(cache)
            read(in, 5000) should be (slice(bytes, 100, 5000))
            local(in) should be (false)
            loads(cache) should be > before
            // A later download switches it after all
            Await.result(download(d, "x.bin"), 30.seconds)
            val after = loads(cache)
            read(in, 5000) should be (slice(bytes, 5100, 5000))
            local(in) should be (true)
            loads(cache) should be (after)
          finally in.close()

  atest("the sweep does not remove a file a switched input has open"):
    newIndex().flatMap: index =>
      blockingly:
        val cache = new BlockCache(1L << 22)
        val r = remote(index)
        val d = mirrored(index, cache)
        withDirs(r, d):
          val bytes = write(r, "x.bin")
          val id = entry(d, "x.bin").fileId
          val in = d.openInput("x.bin", IOContext.DEFAULT)
          try
            read(in, 100)
            Await.result(download(d, "x.bin"), 30.seconds)
            read(in, 100) should be (slice(bytes, 100, 100))
            local(in) should be (true)
            // Gone from the table: the sweep would remove the local copy but for the open input
            r.deleteFile("x.bin")
            d.listAll() should not contain ("x.bin")
            mirrorOf(d).store.isLocal(id) should be (true)
            read(in, 1000) should be (slice(bytes, 200, 1000))
          finally in.close()
          d.listAll()
          mirrorOf(d).store.isLocal(id) should be (false)
