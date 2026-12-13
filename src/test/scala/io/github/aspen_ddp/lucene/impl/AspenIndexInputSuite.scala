package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.aspen.client.{AppendPosition, AspenClient, DataObjectRangeState, DataObjectState, KeyValueObjectState,
  MetadataObjectState, ObjectReader, RangedWrite, RangedWriteState}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyOrdering, KeyValueObjectPointer, ObjectPointer}
import io.github.aspen_ddp.lucene.{AspenIndex, BlockCache, BlockKey, DirectoryOptions, DiskCacheOptions, LeaseLost,
  LuceneAspenSuite}
import org.scalatest.concurrent.Eventually
import org.scalatest.time.{Millis, Seconds, Span}
import org.apache.lucene.store.{AlreadyClosedException, DataAccessHint, IOContext}

import java.io.{EOFException, IOException}
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.file.NoSuchFileException
import java.util.UUID
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import scala.concurrent.{Await, ExecutionContext, Future, Promise}
import scala.concurrent.duration.*
import scala.util.Random

class AspenIndexInputSuite extends LuceneAspenSuite with Eventually:
  override implicit val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(10, Seconds), interval = Span(20, Millis))

  private val opts = DirectoryOptions(ioTimeout = 10.seconds, writeBufferSize = 1024, blockSize = 512,
    readAheadBlocks = 2, holder = "test")

  private def randomBytes(n: Int, seed: Int = 1): Array[Byte] =
    val b = new Array[Byte](n)
    new Random(seed).nextBytes(b)
    b

  /** Writes `bytes` as file `name` (chunk 4096) and completes it */
  private def write(index: AspenIndex, t: FileTable, name: String, bytes: Array[Byte], close: Boolean = true): Future[Unit] =
    t.create(name, None).flatMap: e =>
      blockingly:
        val out = new AspenIndexOutput(name, e, t, index, None, opts)(using executionContext)
        out.writeBytes(bytes, 0, bytes.length)
        if close then out.close()

  private def open(index: AspenIndex, t: FileTable, lm: LeaseManager, name: String, cache: BlockCache = new BlockCache(1L << 24),
                   context: IOContext = IOContext.DEFAULT): Future[AspenIndexInput] =
    blockingly(AspenIndexInput.open(name, index, t, lm, opts.copy(blockCache = cache), context)(using executionContext))

  private def readerKeys(ptr: KeyValueObjectPointer): Future[Set[Key]] = client.read(ptr).map(_.contents.keySet)

  private def setup(bytes: Array[Byte], name: String = "f"): Future[(AspenIndex, FileTable, LeaseManager)] =
    for
      index <- newIndex()
      t = new FileTable(index, opts)
      _ <- write(index, t, name, bytes)
      lm = new LeaseManager(index, opts)
      _ <- lm.start()
    yield (index, t, lm)

  atest("random reads match the written bytes across chunk and block boundaries"):
    val bytes = randomBytes(20000)
    for
      (index, t, lm) <- setup(bytes)
      in <- open(index, t, lm, "f")
      ok <- blockingly:
        val rnd = new Random(7)
        (0 until 1000).forall: _ =>
          val pos = rnd.nextInt(bytes.length)
          val len = rnd.nextInt(math.min(3000, bytes.length - pos) + 1)
          val buf = new Array[Byte](len)
          in.seek(pos)
          in.readBytes(buf, 0, len)
          val single = if pos + len < bytes.length then in.readByte() == bytes(pos + len) else true
          java.util.Arrays.equals(buf, java.util.Arrays.copyOfRange(bytes, pos, pos + len)) && single &&
            in.getFilePointer == pos + len + (if pos + len < bytes.length then 1 else 0)
      _ <- blockingly(in.close())
      _ <- lm.stop()
    yield
      in.length should be (20000L)
      ok should be (true)

  atest("slice and slice-of-slice read the right ranges; out-of-bounds slice throws IllegalArgumentException"):
    val bytes = randomBytes(10000)
    for
      (index, t, lm) <- setup(bytes)
      in <- open(index, t, lm, "f")
      r <- blockingly:
        val s1 = in.slice("s1", 3000, 5000)
        val s2 = s1.slice("s2", 1100, 2000)
        val b1 = new Array[Byte](5000)
        s1.readBytes(b1, 0, 5000)
        val b2 = new Array[Byte](2000)
        s2.readBytes(b2, 0, 2000)
        s2.seek(10)
        val one = s2.readByte()
        val outOfBounds = List(
          () => in.slice("x", 0, 10001), () => in.slice("x", -1, 10), () => s1.slice("x", 4000, 1001)
        ).map(f => try { f(); false } catch case _: IllegalArgumentException => true)
        val pastEnd = try { s2.seek(2000); s2.readByte(); false } catch case _: EOFException => true
        (b1, b2, one, s1.length, s2.length, outOfBounds, pastEnd)
      _ <- blockingly(in.close())
      _ <- lm.stop()
    yield
      r._1 should be (bytes.slice(3000, 8000))
      r._2 should be (bytes.slice(4100, 6100))
      r._3 should be (bytes(4110))
      (r._4, r._5) should be ((5000L, 2000L))
      r._6 should be (List(true, true, true))
      r._7 should be (true)

  atest("clones read independently"):
    val bytes = randomBytes(9000)
    for
      (index, t, lm) <- setup(bytes)
      in <- open(index, t, lm, "f")
      r <- blockingly:
        in.seek(100)
        val c = in.clone()
        val clonePos = c.getFilePointer
        c.seek(6000)
        val fromClone = c.readByte()
        val fromMaster = in.readByte()
        (clonePos, fromClone, fromMaster, in.getFilePointer, c.getFilePointer)
      _ <- blockingly(in.close())
      _ <- lm.stop()
    yield
      r should be ((100L, bytes(6000), bytes(100), 101L, 6001L))

  atest("reading past EOF throws EOFException"):
    val bytes = randomBytes(5000)
    for
      (index, t, lm) <- setup(bytes)
      in <- open(index, t, lm, "f")
      r <- blockingly:
        def eof(f: => Unit): Boolean = try { f; false } catch case _: EOFException => true
        val seekPast = eof(in.seek(5001))
        in.seek(5000)
        val byte = eof(in.readByte())
        in.seek(4990)
        val bytesPast = eof(in.readBytes(new Array[Byte](11), 0, 11))
        val randomPast = eof(in.readLong(4993L))
        (seekPast, byte, bytesPast, randomPast)
      _ <- blockingly(in.close())
      _ <- lm.stop()
    yield r should be ((true, true, true, true))

  atest("RandomAccessInput readLong/readInt at arbitrary offsets"):
    val bytes = randomBytes(10000)
    val le = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN)
    for
      (index, t, lm) <- setup(bytes)
      in <- open(index, t, lm, "f")
      ok <- blockingly:
        val rnd = new Random(3)
        val slice = in.slice("s", 777, 8000)
        (0 until 500).forall: _ =>
          val p = rnd.nextInt(bytes.length - 8)
          val q = rnd.nextInt(8000 - 8)
          in.readLong(p) == le.getLong(p) && in.readInt(p) == le.getInt(p) && in.readShort(p) == le.getShort(p) &&
            in.readByte(p.toLong) == bytes(p) && slice.asInstanceOf[AspenIndexInput].readLong(q) == le.getLong(777 + q)
        && in.getFilePointer == 0
      _ <- blockingly(in.close())
      _ <- lm.stop()
    yield ok should be (true)

  // ---- Sequential decoding: readShort/Int/Long, readVInt/VLong, readLongs/Ints/Floats ----

  /** A decode at the file pointer: its name, the bytes it reads at most, and the read, returning a value to compare */
  private val decodes: List[(String, Int, org.apache.lucene.store.DataInput => Any)] = List(
    ("readShort", 2, _.readShort()),
    ("readInt", 4, _.readInt()),
    ("readLong", 8, _.readLong()),
    ("readVInt", 40, _.readVInt()),
    ("readVLong", 80, _.readVLong()),
    ("readLongs", 8 * 200, { in =>
      val a = new Array[Long](205)
      in.readLongs(a, 3, 200)
      a.toSeq
    }),
    ("readInts", 4 * 300, { in =>
      val a = new Array[Int](301)
      in.readInts(a, 1, 300)
      a.toSeq
    }),
    ("readFloats", 4 * 150, { in =>
      val a = new Array[Float](150)
      in.readFloats(a, 0, 150)
      a.toSeq.map(java.lang.Float.floatToRawIntBits)
    }),
    ("readLongs short", 8 * 3, { in =>
      val a = new Array[Long](3)
      in.readLongs(a, 0, 3)
      a.toSeq
    })
  )

  /** Runs `count` decodes from random positions (half of them just before a 512-byte block boundary) through `in` and
    * through a `ByteArrayDataInput` of `bytes`, several in a row from each position; the mismatches, with the file
    * pointer after each decode compared too
    */
  private def decodeMismatches(in: AspenIndexInput, bytes: Array[Byte], seed: Int, count: Int): List[String] =
    val rnd = new Random(seed)
    val ref = new org.apache.lucene.store.ByteArrayDataInput(bytes)
    val bad = List.newBuilder[String]
    var done = 0
    while done < count do
      val p =
        if rnd.nextBoolean() then math.max(0, (1 + rnd.nextInt(bytes.length / 512)) * 512 - 1 - rnd.nextInt(9))
        else rnd.nextInt(bytes.length)
      in.seek(p)
      ref.setPosition(p)
      var run = 1 + rnd.nextInt(6)
      while run > 0 && done < count do
        val (name, most, decode) = decodes(rnd.nextInt(decodes.length))
        if bytes.length - in.getFilePointer > most then
          val at = in.getFilePointer
          val got = decode(in)
          val want = decode(ref)
          if got != want || in.getFilePointer != ref.getPosition then
            bad += s"$name at $at: $got (fp ${in.getFilePointer}) != $want (fp ${ref.getPosition})"
        run -= 1
        done += 1
    bad.result()

  atest("sequential fixed-width, variable-length and bulk reads match the written bytes, within and across blocks"):
    val bytes = randomBytes(20000)
    for
      (index, t, lm) <- setup(bytes)
      in <- open(index, t, lm, "f")
      bad <- blockingly:
        val slice = in.slice("s", 777, 15000).asInstanceOf[AspenIndexInput]
        decodeMismatches(in, bytes, 11, 3000) ++ decodeMismatches(slice, bytes.slice(777, 15777), 12, 3000)
      _ <- blockingly(in.close())
      _ <- lm.stop()
    yield bad shouldBe empty

  atest("variable-length ints of every length and the malformed ones decode as DataInput does"):
    // Every length of VInt and VLong, the largest values, then 12 continuation bytes in a row (malformed), at each
    // offset around a block boundary
    val out = new org.apache.lucene.store.ByteBuffersDataOutput()
    for k <- 0 until 600 do
      out.writeVInt(if k % 7 == 6 then -1 else (1 << (k % 32)) - 1 + (k % 3))
      out.writeVLong(if k % 11 == 10 then Long.MaxValue else (1L << (k % 63)) + k)
      if k % 50 == 0 then
        (0 until 12).foreach(_ => out.writeByte(0x80.toByte))
        out.writeByte(1)
    val bytes = out.toArrayCopy
    for
      (index, t, lm) <- setup(bytes)
      in <- open(index, t, lm, "f")
      r <- blockingly:
        val ref = new org.apache.lucene.store.ByteArrayDataInput(bytes)
        val mismatches = (0 until bytes.length - 100).filter: p =>
          in.seek(p)
          ref.setPosition(p)
          val v = in.readVInt()
          val fp = in.getFilePointer
          in.seek(p)
          val l = in.readVLong()
          v != ref.readVInt() || fp != ref.getPosition || { ref.setPosition(p); l != ref.readVLong() } ||
            in.getFilePointer != ref.getPosition
        mismatches.take(5)
      _ <- blockingly(in.close())
      _ <- lm.stop()
    yield r shouldBe empty

  atest("sequential decodes past the end of the input throw EOFException"):
    val bytes = randomBytes(5000)
    bytes(4996) = 0x80.toByte // a VInt at 4996 whose continuation runs past the end of a slice [0, 4998)
    bytes(4997) = 0x80.toByte
    bytes(4998) = 0x80.toByte
    bytes(4999) = 1
    for
      (index, t, lm) <- setup(bytes)
      in <- open(index, t, lm, "f")
      r <- blockingly:
        def eof(at: Long, i: org.apache.lucene.store.IndexInput = in)(f: org.apache.lucene.store.IndexInput => Unit) =
          i.seek(at)
          try { f(i); false } catch case _: EOFException => true
        val slice = in.slice("s", 0, 4998)
        List(
          eof(4999)(_.readShort()), eof(4997)(_.readInt()), eof(4993)(_.readLong()),
          eof(4985)(_.readLongs(new Array[Long](2), 0, 2)), eof(4993)(_.readInts(new Array[Int](2), 0, 2)),
          eof(4993)(_.readFloats(new Array[Float](2), 0, 2)), eof(4996, slice)(_.readVInt()),
          eof(4996, slice)(_.readVLong()), eof(4993, slice)(_.readLong()), eof(5000)(_.readVInt()),
          { in.seek(4996); in.readVInt() == 1 << 21 },
          { in.seek(0)
            try { in.readLongs(new Array[Long](4), 2, 3); false } catch case _: IndexOutOfBoundsException => true }
        )
      _ <- blockingly(in.close())
      _ <- lm.stop()
    yield r shouldBe List.fill(12)(true)

  atest("prefetch loads blocks so later reads hit the cache"):
    val bytes = randomBytes(6000)
    val cache = new BlockCache(1L << 24)
    for
      (index, t, lm) <- setup(bytes)
      in <- open(index, t, lm, "f", cache)
      r <- blockingly:
        val before = cache.stats
        in.prefetch(1000, 2000) // blocks 1 to 5 of chunk 0
        val afterPrefetch = cache.stats
        in.seek(1024)
        val buf = new Array[Byte](1976)
        in.readBytes(buf, 0, buf.length)
        (before, afterPrefetch, cache.stats, java.util.Arrays.equals(buf, bytes.slice(1024, 3000)))
      _ <- blockingly(in.close())
      _ <- lm.stop()
    yield
      val (before, afterPrefetch, afterRead, same) = r
      before should be ((hits = 0L, misses = 0L))
      afterPrefetch.misses should be (5L)
      afterRead.misses should be (5L)
      afterRead.hits should be >= 4L
      same should be (true)

  atest("prefetchLoaded completes once every block of the range is cached"):
    val bytes = randomBytes(10000)
    val cache = new BlockCache(1L << 24)
    for
      (index, t, lm) <- setup(bytes)
      in <- open(index, t, lm, "f", cache)
      e <- t.lookup("f", client)
      _ <- in.prefetchLoaded(1000, 5000)
      r <- blockingly:
        val keys = (1000L until 6000L).map(p => (p / 4096).toInt -> (((p % 4096) / 512).toInt * 512)).distinct
          .map((c, off) => BlockKey(e.get.fileId, c, off, math.min(512, math.min(4096, 10000 - c * 4096) - off)))
        (keys.forall(cache.contains), cache.stats.hits)
      _ <- blockingly(in.close())
      _ <- lm.stop()
    yield
      r._1 should be (true)
      r._2 should be (0L)

  atest("prefetchLoaded of a slice loads the slice's range of the file"):
    val bytes = randomBytes(10000)
    val cache = new BlockCache(1L << 24)
    for
      (index, t, lm) <- setup(bytes)
      in <- open(index, t, lm, "f", cache)
      e <- t.lookup("f", client)
      s = in.slice("s", 4096, 2000)
      _ <- s.asInstanceOf[AspenIndexInput].prefetchLoaded(0, 2000)
      r <- blockingly:
        val fid = e.get.fileId
        ((0 until 4).map(b => cache.contains(BlockKey(fid, 1, b * 512, 512))),
          (0 until 8).exists(b => cache.contains(BlockKey(fid, 0, b * 512, 512))))
      _ <- blockingly(in.close())
      _ <- lm.stop()
    yield
      r._1.forall(identity) should be (true)
      r._2 should be (false)

  atest("prefetchLoaded of a cached range starts no load"):
    val bytes = randomBytes(10000)
    val cache = new BlockCache(1L << 24)
    for
      (index, t, lm) <- setup(bytes)
      in <- open(index, t, lm, "f", cache)
      misses <- blockingly:
        in.readBytes(new Array[Byte](2048), 0, 2048)
        cache.stats.misses
      _ <- in.prefetchLoaded(0, 2048)
      _ <- blockingly(in.close())
      _ <- lm.stop()
    yield cache.stats.misses should be (misses)

  atest("a SEQUENTIAL context reads readAheadBlocks ahead; the default context does not"):
    val bytes = randomBytes(6000)
    val seqCache = new BlockCache(1L << 24)
    val defCache = new BlockCache(1L << 24)
    for
      (index, t, lm) <- setup(bytes)
      seq <- open(index, t, lm, "f", seqCache, IOContext.DEFAULT.withHints(DataAccessHint.SEQUENTIAL))
      dflt <- open(index, t, lm, "f", defCache)
      r <- blockingly:
        seq.readByte()
        dflt.readByte()
        val s1 = seqCache.stats
        seq.seek(1024) // block 2: loaded ahead
        seq.readByte()
        (s1, seqCache.stats, defCache.stats)
      _ <- blockingly { seq.close(); dflt.close() }
      _ <- lm.stop()
    yield
      r._1.misses should be (3L)
      r._2.misses should be (5L) // block 2 was read ahead; reading it reads blocks 3 and 4 ahead
      r._2.hits should be (1L)
      r._3 should be ((hits = 0L, misses = 1L))

  atest("open of a missing file throws NoSuchFileException and registers nothing"):
    for
      (index, t, lm) <- setup(randomBytes(100))
      missing <- open(index, t, lm, "nope").failed
      in <- open(index, t, lm, "f")
      entry <- t.lookup("f", client).map(_.get)
      keys <- readerKeys(entry.readers)
      _ <- blockingly(in.close())
      _ <- lm.stop()
    yield
      missing shouldBe a [NoSuchFileException]
      keys should be (Set(Keys.readerKey(lm.instanceId, 0))) // the failed open took no sequence

  atest("closing the master unregisters; closing a clone does not"):
    for
      (index, t, lm) <- setup(randomBytes(5000))
      entry <- t.lookup("f", client).map(_.get)
      in <- open(index, t, lm, "f")
      c = in.clone()
      s = in.slice("s", 10, 4000)
      _ <- blockingly { c.close(); s.close() }
      afterClones <- readerKeys(entry.readers)
      _ <- blockingly { in.close(); in.close() }
      afterMaster <- readerKeys(entry.readers)
      useAfter <- blockingly:
        c.seek(4500)
        try { c.readByte(); None } catch case e: AlreadyClosedException => Some(e)
      _ <- lm.stop()
    yield
      afterClones should be (Set(Keys.readerKey(lm.instanceId, 0)))
      afterMaster should be (Set.empty[Key])
      useAfter.isDefined should be (true)

  atest("20 instances opening one file at once all register on the first attempt"):
    val bytes = randomBytes(5000)
    for
      index <- newIndex()
      t = new FileTable(index, opts)
      _ <- write(index, t, "f", bytes)
      entry <- t.lookup("f", client).map(_.get)
      managers = List.fill(20)(new LeaseManager(index, opts.copy(leaseRenewInterval = 100.millis)))
      _ <- Future.sequence(managers.map(_.start()))
      inputs <- Future.sequence(managers.map(lm => open(index, t, lm, "f")))
      keys <- readerKeys(entry.readers)
      firstBytes <- blockingly(inputs.map(_.readByte()))
      _ <- blockingly(inputs.foreach(_.close()))
      afterClose <- readerKeys(entry.readers)
      _ <- Future.sequence(managers.map(_.stop()))
    yield
      keys should be (managers.map(lm => Keys.readerKey(lm.instanceId, 0)).toSet)
      managers.map(_.registrationCommits) should be (List.fill(20)(1L))
      firstBytes.forall(_ == bytes(0)) should be (true)
      afterClose should be (Set.empty[Key])

  atest("a Writing file reads up to its entry's committed length"):
    val bytes = randomBytes(5000)
    for
      index <- newIndex()
      t = new FileTable(index, opts)
      _ <- write(index, t, "w", bytes, close = false)
      entry <- t.lookup("w", client).map(_.get)
      lm = new LeaseManager(index, opts)
      _ <- lm.start()
      in <- open(index, t, lm, "w")
      r <- blockingly:
        val buf = new Array[Byte](in.length.toInt)
        in.readBytes(buf, 0, buf.length)
        val past = try { in.readByte(); false } catch case _: EOFException => true
        (buf, past)
      _ <- blockingly(in.close())
      _ <- lm.stop()
    yield
      entry.state should be (FileState.Writing)
      in.length should be (entry.length)
      (entry.length > 0) should be (true)
      r._1 should be (bytes.take(entry.length.toInt))
      r._2 should be (true)

  atest("a Writing file's short last block is not served to a later input of the grown file"):
    val bytes = randomBytes(3000)
    val cache = new BlockCache(1L << 24)
    val writeOpts = opts.copy(writeBufferSize = 700) // the first flush commits length 700: block 1 is 188 bytes
    for
      index <- newIndex()
      t = new FileTable(index, opts)
      e <- t.create("g", None)
      out = new AspenIndexOutput("g", e, t, index, None, writeOpts)(using executionContext)
      _ <- blockingly(out.writeBytes(bytes, 0, 1000))
      lm = new LeaseManager(index, opts)
      _ <- lm.start()
      early <- open(index, t, lm, "g", cache)
      earlyBytes <- blockingly:
        val b = new Array[Byte](early.length.toInt)
        early.seek(0)
        early.readBytes(b, 0, b.length)
        b
      _ <- blockingly:
        out.writeBytes(bytes, 1000, 2000)
        out.close()
      late <- open(index, t, lm, "g", cache)
      lateBytes <- blockingly:
        late.seek(600)
        val single = (600 until 1100).map(_ => late.readByte()).toArray
        val bulk = new Array[Byte](2400)
        late.seek(600)
        late.readBytes(bulk, 0, bulk.length)
        (single, bulk)
      _ <- blockingly { early.close(); late.close() }
      _ <- lm.stop()
    yield
      early.length should be (700L)
      earlyBytes should be (bytes.take(700))
      late.length should be (3000L)
      lateBytes._1 should be (bytes.slice(600, 1100))
      lateBytes._2 should be (bytes.slice(600, 3000))

  atest("open fails NoSuchFileException for a freed readers object, IOException for a registration timeout"):
    for
      (index, t, lm) <- setup(randomBytes(100))
      _ <- write(index, t, "freed", randomBytes(100))
      freedEntry <- t.lookup("freed", client).map(_.get)
      st <- client.read(freedEntry.readers)
      _ <- client.transact: tx =>
        tx.setRefcount(freedEntry.readers, st.refcount, st.refcount.update(0))
        Future.unit
      freed <- open(index, t, lm, "freed").failed
      entry <- t.lookup("f", client).map(_.get)
      started = System.nanoTime()
      timedOut <- net.withObjectReadsSilenced(Set(entry.readers.id)):
        blockingly(AspenIndexInput.open("f", index, t, lm, opts.copy(ioTimeout = 300.millis), IOContext.DEFAULT)
          (using executionContext)).failed
      elapsed = (System.nanoTime() - started).nanos
      _ <- lm.stop()
    yield
      freed shouldBe a [NoSuchFileException]
      timedOut shouldBe an [IOException]
      timedOut should not be a [NoSuchFileException]
      elapsed should be < 5.seconds

  atest("inputs of one file with different block sizes sharing one cache read the right bytes"):
    // The last chunk is 1536 bytes: its block 1 is 512 bytes long at block size 512 ([512, 1024)) and at 1024 ([1024, 1536))
    val bytes = randomBytes(2 * 4096 + 1536)
    val cache = new BlockCache(1L << 24)
    def openWith(index: AspenIndex, t: FileTable, lm: LeaseManager, blockSize: Int) =
      blockingly(AspenIndexInput.open("f", index, t, lm, opts.copy(blockCache = cache, blockSize = blockSize),
        IOContext.DEFAULT)(using executionContext))
    def readAll(in: AspenIndexInput): Future[(Array[Byte], Array[Byte])] = blockingly:
      val single = (0 until bytes.length).map(_ => in.readByte()).toArray
      val bulk = new Array[Byte](bytes.length)
      in.seek(0)
      in.readBytes(bulk, 0, bulk.length)
      (single, bulk)
    for
      (index, t, lm) <- setup(bytes)
      small <- openWith(index, t, lm, 512)
      fromSmall <- readAll(small)
      large <- openWith(index, t, lm, 1024)
      fromLarge <- readAll(large)
      _ <- blockingly { small.close(); large.close() }
      _ <- lm.stop()
    yield
      List(fromSmall._1, fromSmall._2, fromLarge._1, fromLarge._2).map(_.sameElements(bytes)) should be (List.fill(4)(true))

  atest("an open whose chunk pointers cannot be read releases its registration"):
    for
      (index, t, lm) <- setup(randomBytes(10000))
      entry <- t.lookup("f", client).map(_.get)
      // The entry names 3 chunks; with chunk 1's key gone, reading the pointers fails after the registration
      chunk1 <- index.chunks.get(Keys.chunkKey(entry.fileId, 1))
      _ <- client.transact: tx =>
        given io.github.aspen_ddp.aspen.client.Transaction = tx
        index.chunks.prepareUpdates(Nil, Nil, deletesAtRevision = List(Keys.chunkKey(entry.fileId, 1) -> chunk1.get.revision))
      failure <- open(index, t, lm, "f").failed
      keys <- readerKeys(entry.readers)
      _ <- lm.stop()
    yield
      failure shouldBe an [IOException]
      failure should not be a [NoSuchFileException]
      failure.getMessage should include ("expected 3")
      keys should be (Set.empty[Key])

  atest("chunk pointers of an entry read before more chunks were added are that entry's chunks"):
    for
      index <- newIndex()
      t = new FileTable(index, opts)
      _ <- write(index, t, "f", randomBytes(10000))
      entry <- t.lookup("f", client).map(_.get)
      all <- t.chunkPointers(entry, client)
      earlier <- t.chunkPointers(entry.copy(state = FileState.Writing, chunkCount = 2, length = 8192), client)
    yield
      all.length should be (3)
      earlier should be (all.take(2))

  atest("a read of a freed chunk throws IOException, and LeaseLost once the lease is lost"):
    val bytes = randomBytes(9000)
    val clock = new AtomicLong(0)
    for
      index <- newIndex()
      t = new FileTable(index, opts)
      _ <- write(index, t, "f", bytes)
      lm = new LeaseManager(index, opts, () => clock.get) // never started: lost only when the clock moves on
      in <- open(index, t, lm, "f")
      entry <- t.lookup("f", client).map(_.get)
      ptrs <- t.chunkPointers(entry, client)
      st <- client.read(ptrs(1))
      _ <- client.transact: tx =>
        tx.setRefcount(ptrs(1), st.refcount, st.refcount.update(0))
        Future.unit
      r <- blockingly:
        def failure(): Throwable =
          try { in.seek(5000); in.readByte(); fail("read of a freed chunk succeeded") } catch case e: IOException => e
        val first = failure()
        clock.set(opts.leaseExpiry.toNanos + 1)
        (first, failure())
      _ <- blockingly(in.close())
    yield
      r._1 should not be a [LeaseLost]
      r._1.getMessage should include ("chunk 1")
      r._2 shouldBe a [LeaseLost]

  atest("block cache: concurrent misses share one load; a failed load is not kept"):
    val cache = new BlockCache(1L << 20)
    val key = BlockKey(UUID.randomUUID(), 0, 0, 3)
    val loads = new AtomicInteger(0)
    val p = Promise[Array[Byte]]()
    val gets = (0 until 10).map(_ => cache.get(key, { loads.incrementAndGet(); p.future }))
    p.success(Array[Byte](1, 2, 3))
    val failKey = BlockKey(UUID.randomUUID(), 0, 0, 3)
    for
      all <- Future.sequence(gets)
      failed <- cache.get(failKey, Future.failed(new IOException("boom"))).failed
      retried <- cache.get(failKey, Future.successful(Array[Byte](9)))
    yield
      loads.get should be (1)
      all.forall(b => b.length == 3 && (0 until 3).map(b.byteAt) == Seq[Byte](1, 2, 3)) should be (true)
      failed.getMessage should be ("boom")
      (0 until retried.length).map(retried.byteAt) should be (Seq[Byte](9))
      cache.stats should be ((hits = 9L, misses = 3L))

  atest("a bulk read that fails writes nothing into the caller's buffer afterwards"):
    val cache = new BlockCache(1L << 20)
    val entry = FileEntry(UUID.randomUUID(), FileState.Complete, 1024L, 4096, 1, null)
    // Both blocks are being loaded already, so the read takes them from the cache and never reads Aspen
    val first = Promise[Array[Byte]]()
    val second = Promise[Array[Byte]]()
    cache.get(BlockKey(entry.fileId, 0, 0, 512), first.future)
    cache.get(BlockKey(entry.fileId, 0, 512, 512), second.future)
    val chunks = new ChunkReader(entry, Vector(null), null, cache, 512)(using executionContext)
    val dst = new Array[Byte](1024)
    // Asked for before the first load fails: a failed load leaves the cache at once, and a read begun after it would
    // load the block again (through the null reader)
    val loading = chunks.blocks(0, 1024)
    // As AspenIndexInput reads: wait for the blocks, then copy them on this thread
    val reading = blockingly(Blocking.await(loading, 10.seconds, "bulk read"))
      .map(loaded => chunks.copy(loaded, 0, dst, 0, 1024))
    first.failure(new IOException("boom"))
    for
      failure <- reading.failed
      _ = second.success(Array.fill[Byte](512)(7))
      _ <- second.future
      _ <- blockingly(Thread.sleep(100))
    yield
      failure.getMessage should be ("boom")
      dst.forall(_ == 0) should be (true)

  atest("a read of a freed chunk under a registration of an earlier lease generation is LeaseLost"):
    val bytes = randomBytes(9000)
    for
      index <- newIndex()
      t = new FileTable(index, opts)
      _ <- write(index, t, "f", bytes)
      // Never lost by its own clock: only the generation can tell
      lm = new LeaseManager(index, opts, () => 0L)
      _ <- lm.start()
      _ = lm.pauseRenewal()
      in <- open(index, t, lm, "f")
      // The lease is removed (as the reclaimer removes an expired one); the next renewal re-inserts it, a new generation
      vs <- index.leases.get(Keys.leaseKey(lm.instanceId))
      _ <- client.transact: tx =>
        given io.github.aspen_ddp.aspen.client.Transaction = tx
        index.leases.prepareUpdates(Nil, Nil, deletesAtRevision = List(Keys.leaseKey(lm.instanceId) -> vs.get.revision))
      _ <- lm.renewNow()
      entry <- t.lookup("f", client).map(_.get)
      ptrs <- t.chunkPointers(entry, client)
      st <- client.read(ptrs(1))
      _ <- client.transact: tx =>
        tx.setRefcount(ptrs(1), st.refcount, st.refcount.update(0))
        Future.unit
      failure <- blockingly:
        try { in.seek(5000); in.readByte(); None } catch case e: IOException => Some(e)
      _ <- blockingly(in.close())
      _ <- lm.stop()
    yield
      lm.isLost should be (false)
      (in.registration.generation, lm.generation) should be ((0L, 1L))
      failure.get shouldBe a [LeaseLost]

  atest("clones read concurrently from several threads, missing the cache at once"):
    val bytes = randomBytes(40000, seed = 5)
    val cache = new BlockCache(1L << 24)
    for
      (index, t, lm) <- setup(bytes)
      in <- open(index, t, lm, "f", cache)
      clones = (0 until 8).map(_ => in.clone())
      start = new java.util.concurrent.CountDownLatch(1)
      results <- Future.sequence(clones.zipWithIndex.map: (c, i) =>
        blockingly:
          start.await()
          val rnd = new Random(i)
          (0 until 200).forall: _ =>
            val pos = rnd.nextInt(bytes.length)
            val len = rnd.nextInt(math.min(1500, bytes.length - pos) + 1)
            val buf = new Array[Byte](len)
            c.seek(pos)
            c.readBytes(buf, 0, len)
            java.util.Arrays.equals(buf, java.util.Arrays.copyOfRange(bytes, pos, pos + len))
      .toList.prepended(blockingly(start.countDown()).map(_ => true)))
      _ <- blockingly(in.close())
      _ <- lm.stop()
    yield
      results.forall(identity) should be (true)
      cache.stats.misses should be <= cache.stats.hits

  /** An ObjectReader that counts the byte ranges read through it */
  private class CountingReader(underlying: ObjectReader) extends ObjectReader:
    val rangesRead = new AtomicInteger(0)

    def client: AspenClient = underlying.client
    def read(pointer: DataObjectPointer, comment: String): Future[DataObjectState] = underlying.read(pointer, comment)
    def read(pointer: KeyValueObjectPointer, comment: String): Future[KeyValueObjectState] =
      underlying.read(pointer, comment)
    def readKeys(pointer: KeyValueObjectPointer, keys: List[Key], comment: String): Future[KeyValueObjectState] =
      underlying.readKeys(pointer, keys, comment)
    def readKeyRange(pointer: KeyValueObjectPointer, startKey: Key, endKey: Key, ordering: KeyOrdering,
                     comment: String): Future[KeyValueObjectState] =
      underlying.readKeyRange(pointer, startKey, endKey, ordering, comment)
    def readMetadata(pointer: ObjectPointer, comment: String): Future[MetadataObjectState] =
      underlying.readMetadata(pointer, comment)
    def readRange(pointer: DataObjectPointer, offset: Int, length: Option[Int],
                  comment: String): Future[DataObjectRangeState] =
      rangesRead.incrementAndGet()
      underlying.readRange(pointer, offset, length, comment)
    def readRanges(pointer: DataObjectPointer, ranges: List[(Int, Int)],
                   comment: String): Future[List[DataObjectRangeState]] =
      rangesRead.addAndGet(ranges.size)
      underlying.readRanges(pointer, ranges, comment)
    def readRangedWriteState(pointer: DataObjectPointer, writes: List[RangedWrite],
                             comment: String): Future[RangedWriteState] =
      underlying.readRangedWriteState(pointer, writes, comment)
    def readAppendPosition(pointer: DataObjectPointer, comment: String): Future[AppendPosition] =
      underlying.readAppendPosition(pointer, comment)

  /** Blocks 0-3 of chunk 0 of a 10000 byte file are on disk, in a second cache over the same directory that has
    * finished its restart scan and holds nothing in memory. Runs `body` with that cache's chunk reader (over a counting
    * reader) and the entry
    */
  private def withDiskBlocks[T](body: (ChunkReader, CountingReader, BlockCache, FileEntry, Array[Byte]) => Future[T]): Future[T] =
    val bytes = randomBytes(10000)
    val dir = os.temp.dir()
    val cache1 = new BlockCache(1L << 20, Some(DiskCacheOptions(dir, 1L << 20)))
    var cache2: BlockCache = null
    val result =
      for
        (index, t, lm) <- setup(bytes)
        entry <- t.lookup("f", client).map(_.get)
        pointers <- t.chunkPointers(entry, client)
        chunks1 = new ChunkReader(entry, pointers, new CountingReader(client), cache1, 512)(using executionContext)
        _ <- chunks1.blocks(0, 2048)
        _ <- blockingly:
          (0 until 4).foreach(b => eventually(cache1.onDisk(BlockKey(entry.fileId, 0, b * 512, 512)) shouldBe true))
          cache1.close()
          cache2 = new BlockCache(1L << 20, Some(DiskCacheOptions(dir, 1L << 20)))
          Await.result(cache2.diskTier.get.scanned, 10.seconds)
        counting = new CountingReader(client)
        chunks2 = new ChunkReader(entry, pointers, counting, cache2, 512)(using executionContext)
        r <- body(chunks2, counting, cache2, entry, bytes)
        _ <- lm.stop()
      yield r
    result.andThen(_ => if cache2 != null then cache2.close())

  atest("a read fetches from Aspen only the blocks in neither tier"):
    withDiskBlocks: (chunks2, counting, cache2, entry, bytes) =>
      for
        _ <- chunks2.blocks(2560, 512) // block 5, now in memory
        _ = counting.rangesRead.set(0)
        loaded <- chunks2.blocks(0, 4096)
      yield
        val buffer = new Array[Byte](4096)
        chunks2.copy(loaded, 0, buffer, 0, 4096)
        counting.rangesRead.get shouldBe 3 // blocks 4, 6, 7
        cache2.diskStats.hits shouldBe 4L
        buffer.toSeq shouldBe bytes.slice(0, 4096).toSeq

  atest("prefetchLoaded promotes disk blocks into memory without reading Aspen"):
    withDiskBlocks: (chunks2, counting, cache2, entry, _) =>
      counting.rangesRead.set(0)
      chunks2.prefetchLoaded(0, 2048).map: _ =>
        (0 until 4).forall(b => cache2.contains(BlockKey(entry.fileId, 0, b * 512, 512))) shouldBe true
        cache2.diskStats.hits shouldBe 4L
        counting.rangesRead.get shouldBe 0

  // ---- Stale slots: blocks whose off-heap slots were freed and reused ----

  /** Files `f` (20000 bytes) and `g` (20000 other bytes), and an input of `f` over `cache` */
  private def withTwoFiles[T](cache: BlockCache)(body: (AspenIndex, FileTable, LeaseManager, AspenIndexInput,
                                                       Array[Byte], Array[Byte]) => Future[T]): Future[T] =
    val bytes = randomBytes(20000)
    val other = randomBytes(20000, seed = 2)
    for
      (index, t, lm) <- setup(bytes)
      _ <- write(index, t, "g", other)
      in <- open(index, t, lm, "f", cache)
      r <- body(index, t, lm, in, bytes, other)
      _ <- blockingly(in.close())
      _ <- lm.stop()
    yield r

  /** Reads all of `g` through its own input, so slots freed are refilled with its bytes */
  private def readAllOf(index: AspenIndex, t: FileTable, lm: LeaseManager, cache: BlockCache): Future[Unit] =
    for
      g <- open(index, t, lm, "g", cache)
      _ <- blockingly:
        val buf = new Array[Byte](g.length.toInt)
        g.readBytes(buf, 0, buf.length)
        g.close()
    yield ()

  /** After the held block of `in` was evicted and its slots refilled: reads at 1, 126 and 250 (each straddling two
    * slots of one block), 130, 508 and 600
    */
  private def readsAfterReuse(in: AspenIndexInput, bytes: Array[Byte]) =
    val one = in.readByte()
    val int = in.readInt(130)
    val straddleInt = in.readInt(126)
    val straddleLong = in.readLong(250)
    val long = in.readLong(508)
    in.seek(600)
    val buf = new Array[Byte](400)
    in.readBytes(buf, 0, 400)
    val le = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN)
    (one, int, straddleInt, straddleLong, long, buf.toSeq) shouldBe
      ((bytes(1), le.getInt(130), le.getInt(126), le.getLong(250), le.getLong(508), bytes.slice(600, 1000).toSeq))

  atest("an input holding a block whose slots were evicted and reused reads the file's bytes"):
    val cache = new BlockCache(1L << 20, slotSize = 128)
    withTwoFiles(cache): (index, t, lm, in, bytes, _) =>
      for
        first <- blockingly(in.readByte())
        _ = cache.evictAll()
        _ <- readAllOf(index, t, lm, cache)
        _ <- blockingly(readsAfterReuse(in, bytes))
      yield first shouldBe bytes(0)

  atest("a clone holding a block across eviction reads the right bytes"):
    val cache = new BlockCache(1L << 20, slotSize = 128)
    withTwoFiles(cache): (index, t, lm, in, bytes, _) =>
      for
        c <- blockingly:
          in.readByte()
          in.clone()
        _ = cache.evictAll()
        _ <- readAllOf(index, t, lm, cache)
        _ <- blockingly(readsAfterReuse(c, bytes))
      yield succeed

  atest("each sequential decode of a held block whose slots were evicted and reused reads the file's bytes"):
    val cache = new BlockCache(1L << 20, slotSize = 128)
    withTwoFiles(cache): (index, t, lm, in, bytes, _) =>
      val ref = new org.apache.lucene.store.ByteArrayDataInput(bytes)
      // At 1, and straddling the slots of block 0 at 126 and 250; the bulk reads cross into block 1
      val cases = for
        at <- List(1, 126, 250, 380)
        (name, _, decode) <- decodes
      yield (at, name, decode)
      cases.foldLeft(Future.successful(List.empty[String])): (acc, c) =>
        val (at, name, decode) = c
        for
          bad <- acc
          _ <- blockingly:
            in.seek(0)
            in.readByte() // holds block 0
          _ = cache.evictAll()
          _ <- readAllOf(index, t, lm, cache)
          r <- blockingly:
            in.seek(at)
            ref.setPosition(at)
            val got = decode(in)
            val want = decode(ref)
            if got != want || in.getFilePointer != ref.getPosition then s"$name at $at: $got != $want" :: bad else bad
        yield r
      .map(_ shouldBe empty)

  atest("a multi-block read whose blocks were evicted before the copy is redone"):
    val cache = new BlockCache(512, slotSize = 128) // 4 slots: one block
    withTwoFiles(cache): (_, _, _, in, bytes, _) =>
      blockingly:
        val buf = new Array[Byte](5000)
        in.readBytes(buf, 0, 5000)
        buf.toSeq shouldBe bytes.slice(0, 5000).toSeq

  atest("a read larger than the whole cache completes"):
    // 256 bytes: smaller than a block, so every block is a HeapBlock; 512: one block
    val caches = List(new BlockCache(256, slotSize = 128), new BlockCache(512, slotSize = 128))
    withTwoFiles(caches.head): (index, t, lm, first, bytes, _) =>
      for
        second <- open(index, t, lm, "f", caches(1))
        read <- blockingly:
          List(first, second).map: in =>
            val buf = new Array[Byte](20000)
            in.readBytes(buf, 0, 20000)
            buf.toSeq
        _ <- blockingly(second.close())
      yield read shouldBe List(bytes.toSeq, bytes.toSeq)

  atest("after 3 stale attempts a read uses an uncached load"):
    val cache = new BlockCache(1L << 20, slotSize = 128)
    // Every block filled has its slots freed at once, so every cached load is stale
    cache.freeAfterFill = true
    withTwoFiles(cache): (_, _, _, in, bytes, _) =>
      blockingly:
        in.seek(700)
        in.readByte() shouldBe bytes(700)
        // A miss that fills, two hits of the stale entry, then the uncached load, a miss
        cache.stats shouldBe ((hits = 2L, misses = 2L))
