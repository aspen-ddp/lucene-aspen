package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.lucene.{AspenIndex, DirectoryOptions, LuceneAspenSuite, WriterFenced}

import java.io.IOException
import java.util.zip.CRC32
import scala.concurrent.Future
import scala.concurrent.duration.*
import scala.util.Random

class AspenIndexOutputSuite extends LuceneAspenSuite:
  private val opts = DirectoryOptions(ioTimeout = 10.seconds, writeBufferSize = 1024, holder = "test")

  private def output(index: AspenIndex, t: FileTable, name: String, fence: Option[FenceHolder] = None,
                       local: Option[LocalStore] = None) =
    t.create(name, fence).map(e => new AspenIndexOutput(name, e, t, index, fence, opts, local)(using executionContext))

  private def withStore[T](index: AspenIndex)(f: LocalStore => Future[T]): Future[T] =
    val store = LocalStore.open(os.temp.dir(), index.id)
    f(store).transformWith(r => Future(store.close()).flatMap(_ => Future.fromTry(r)))

  private def temps(store: LocalStore): Seq[os.Path] = os.list(store.dir).filter(_.last.endsWith(".tmp"))

  /** Writes `bytes` in odd-sized slices */
  private def writeAll(out: AspenIndexOutput, bytes: Array[Byte]): Unit =
    var off = 0
    var size = 1
    while off < bytes.length do
      val n = math.min(size, bytes.length - off)
      out.writeBytes(bytes, off, n)
      off += n
      size = (size * 7 + 3) % 1500 + 1

  private def chunksOf(t: FileTable, name: String): Future[(FileEntry, Vector[Array[Byte]])] =
    for
      e <- t.lookup(name, client).map(_.get)
      ptrs <- t.chunkPointers(e, client)
      parts <- Future.sequence(ptrs.map(p => client.readRange(p, 0, None).map(_.data.getByteArray)))
    yield (e, parts)

  private def randomBytes(n: Int): Array[Byte] =
    val b = new Array[Byte](n)
    new Random(n).nextBytes(b)
    b

  atest("bytes round-trip across several chunks"):
    val bytes = randomBytes(10000)
    for
      index <- newIndex()
      t = new FileTable(index, opts)
      out <- output(index, t, "a")
      _ <- blockingly:
        writeAll(out, bytes)
        out.close()
      (e, parts) <- chunksOf(t, "a")
    yield
      parts.flatten.toArray should be (bytes)
      e.length should be (10000L)

  atest("every chunk but the last holds exactly chunkSize bytes"):
    for
      index <- newIndex()
      t = new FileTable(index, opts)
      out <- output(index, t, "a")
      _ <- blockingly:
        writeAll(out, randomBytes(10000))
        out.close()
      (e, parts) <- chunksOf(t, "a")
    yield
      e.chunkCount should be (3)
      parts.map(_.length) should be (Vector(4096, 4096, 10000 - 8192))

  /** Totals of whole chunks: no empty or short chunk follows the last full one, written in slices or in one write */
  Seq(1, 2).foreach: n =>
    atest(s"a total of exactly $n chunkSize bytes is $n full chunks"):
      val bytes = randomBytes(n * 4096)
      for
        index <- newIndex()
        t = new FileTable(index, opts)
        sliced <- output(index, t, "sliced")
        whole <- output(index, t, "whole")
        _ <- blockingly:
          writeAll(sliced, bytes)
          sliced.close()
          whole.writeBytes(bytes, 0, bytes.length)
          whole.close()
        (e1, p1) <- chunksOf(t, "sliced")
        (e2, p2) <- chunksOf(t, "whole")
      yield
        Seq(e1, e2).map(e => (e.chunkCount, e.length, e.state)) should be (Seq.fill(2)((n, n * 4096L, FileState.Complete)))
        Seq(p1, p2).map(_.map(_.length)) should be (Seq.fill(2)(Vector.fill(n)(4096)))
        p1.flatten.toArray should be (bytes)
        p2.flatten.toArray should be (bytes)

  atest("one write larger than the buffer and the chunk splits at both"):
    val bytes = randomBytes(9000)
    for
      index <- newIndex()
      t = new FileTable(index, opts)
      out <- output(index, t, "a")
      _ <- blockingly:
        out.writeBytes(bytes, 0, bytes.length)
        out.close()
      (_, parts) <- chunksOf(t, "a")
    yield
      parts.map(_.length) should be (Vector(4096, 4096, 808))
      parts.flatten.toArray should be (bytes)

  atest("getChecksum equals CRC32 of the bytes written"):
    val bytes = randomBytes(6000)
    val expected = new CRC32()
    expected.update(bytes)
    for
      index <- newIndex()
      t = new FileTable(index, opts)
      out <- output(index, t, "a")
      sum <- blockingly:
        writeAll(out, bytes)
        val s = out.getChecksum
        out.close()
        s
    yield sum should be (expected.getValue)

  atest("close completes the entry with the final length; a second close is a no-op"):
    for
      index <- newIndex()
      t = new FileTable(index, opts)
      out <- output(index, t, "a")
      pointer <- blockingly:
        writeAll(out, randomBytes(5000))
        val p = out.getFilePointer
        out.close()
        out.close()
        p
      e <- t.lookup("a", client).map(_.get)
    yield
      pointer should be (5000L)
      e.state should be (FileState.Complete)
      e.length should be (5000L)

  atest("an empty file completes with length 0 and no chunks"):
    for
      index <- newIndex()
      t = new FileTable(index, opts)
      out <- output(index, t, "a")
      _ <- blockingly(out.close())
      e <- t.lookup("a", client).map(_.get)
    yield
      e.state should be (FileState.Complete)
      e.length should be (0L)
      e.chunkCount should be (0)

  atest("writes after close throw IOException"):
    for
      index <- newIndex()
      t = new FileTable(index, opts)
      out <- output(index, t, "a")
      r <- blockingly:
        out.close()
        try { out.writeByte(1); None } catch case e: IOException => Some(e)
    yield r.isDefined should be (true)

  atest("a fenced writer fails WriterFenced and the output is broken afterwards"):
    for
      index <- newIndex()
      t = new FileTable(index, opts)
      lm = new LeaseManager(index, opts)
      _ <- lm.start()
      h <- Fence.obtain(index, "write.lock", lm, opts)
      out <- output(index, t, "a", Some(h))
      _ <- blockingly(new AspenLock(h, index, lm, opts).close())
      lm2 = new LeaseManager(index, opts)
      _ <- lm2.start()
      _ <- Fence.obtain(index, "write.lock", lm2, opts)
      start = System.nanoTime()
      r <- blockingly:
        val first = try { out.writeBytes(randomBytes(2000), 0, 2000); None } catch case e: IOException => Some(e)
        val after = try { out.writeByte(1); None } catch case e: IOException => Some(e)
        val closing = try { out.close(); None } catch case e: IOException => Some(e)
        (first, after, closing)
      elapsed = (System.nanoTime() - start).nanos
      e <- t.lookup("a", client).map(_.get)
      _ <- lm.stop()
      _ <- lm2.stop()
    yield
      r._1.exists(_.isInstanceOf[WriterFenced]) should be (true)
      r._2.isDefined should be (true)
      r._3.isDefined should be (true)
      (elapsed < 8.seconds) should be (true)
      e.state should be (FileState.Writing)

  atest("an output cannot complete another file later created under its name"):
    for
      index <- newIndex()
      t = new FileTable(index, opts)
      writing <- output(index, t, "a")
      _ <- t.delete("a", None)
      a2 <- t.create("a", None)
      failedWriting <- blockingly(writing.close()).failed
      afterWriting <- t.lookup("a", client).map(_.get)
      complete <- output(index, t, "c")
      _ <- t.delete("c", None)
      c2 <- output(index, t, "c")
      _ <- blockingly(c2.close())
      failedComplete <- blockingly(complete.close()).failed
    yield
      failedWriting shouldBe a [java.nio.file.NoSuchFileException]
      afterWriting should be (a2)
      failedComplete shouldBe a [java.nio.file.NoSuchFileException]

  atest("write-through: after close the local file holds the written bytes"):
    val bytes = randomBytes(10000)
    newIndex().flatMap: index =>
      withStore(index): store =>
        val t = new FileTable(index, opts)
        for
          out <- output(index, t, "a", local = Some(store))
          _ <- blockingly:
            writeAll(out, bytes)
            out.close()
          e <- t.lookup("a", client).map(_.get)
        yield
          store.isLocal(e.fileId) should be (true)
          os.read.bytes(store.dir / e.fileId.toString) should be (bytes)
          temps(store) should be (Seq.empty)

  atest("no local file before close"):
    newIndex().flatMap: index =>
      withStore(index): store =>
        val t = new FileTable(index, opts)
        for
          out <- output(index, t, "a", local = Some(store))
          e <- t.lookup("a", client).map(_.get)
          _ <- blockingly(writeAll(out, randomBytes(5000)))
          before = store.isLocal(e.fileId)
          _ <- blockingly(out.close())
        yield
          before should be (false)
          store.isLocal(e.fileId) should be (true)

  atest("a local failure does not fail the output"):
    newIndex().flatMap: index =>
      withStore(index): store =>
        val t = new FileTable(index, opts)
        store.beforeTempWrite = () => throw new IOException("disk full")
        for
          out <- output(index, t, "a", local = Some(store))
          _ <- blockingly:
            writeAll(out, randomBytes(5000))
            out.close()
          e <- t.lookup("a", client).map(_.get)
        yield
          e.state should be (FileState.Complete)
          e.length should be (5000L)
          store.isLocal(e.fileId) should be (false)
          temps(store) should be (Seq.empty)

  atest("an Aspen failure abandons the temp"):
    newIndex().flatMap: index =>
      withStore(index): store =>
        val t = new FileTable(index, opts)
        val lm = new LeaseManager(index, opts)
        val lm2 = new LeaseManager(index, opts)
        for
          _ <- lm.start()
          h <- Fence.obtain(index, "write.lock", lm, opts)
          out <- output(index, t, "a", Some(h), Some(store))
          e <- t.lookup("a", client).map(_.get)
          _ <- blockingly(new AspenLock(h, index, lm, opts).close())
          _ <- lm2.start()
          _ <- Fence.obtain(index, "write.lock", lm2, opts)
          r <- blockingly:
            try { out.writeBytes(randomBytes(2000), 0, 2000); None } catch case ex: IOException => Some(ex)
          _ <- blockingly(try out.close() catch case _: IOException => ())
          _ <- lm.stop()
          _ <- lm2.stop()
        yield
          r.isDefined should be (true)
          temps(store) should be (Seq.empty)
          store.isLocal(e.fileId) should be (false)
