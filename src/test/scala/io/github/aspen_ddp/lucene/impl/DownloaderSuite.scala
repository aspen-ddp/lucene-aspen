package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, DirectoryOptions, LuceneAspenSuite}
import org.apache.lucene.codecs.CodecUtil
import org.apache.lucene.store.IOContext

import java.io.IOException
import java.nio.file.NoSuchFileException
import java.util.UUID
import scala.concurrent.duration.*
import scala.concurrent.{Await, Future}
import scala.util.Random
import scala.jdk.CollectionConverters.*

class DownloaderSuite extends LuceneAspenSuite:
  private val opts = DirectoryOptions(leaseRenewInterval = 200.millis, leaseExpiry = 30.seconds,
    reclaimInterval = 1.hour, reclaimGrace = Duration.Zero, ioTimeout = 20.seconds, writeBufferSize = 1024, blockSize = 512, holder = "dl")

  private class Env(val index: AspenIndex, val dir: AspenDirectory, val table: FileTable, val leases: LeaseManager,
                    val store: LocalStore, val root: os.Path, val downloader: Downloader):
    var lock: org.apache.lucene.store.Lock = null
    def entry(name: String): Future[(String, FileEntry)] =
      table.lookup(name, client).map(e => name -> e.get)
    def bytesOf(id: UUID): Array[Byte] =
      val in = store.openInput(id, "_0.cfs", IOContext.DEFAULT)
      try
        val b = new Array[Byte](in.length().toInt)
        in.readBytes(b, 0, b.length)
        b
      finally in.close()
    def stop(): Future[Unit] =
      store.close()
      blockingly(lock.close()).flatMap(_ => leases.stop()).flatMap(_ => blockingly(dir.close()))

  private def env(parallelism: Int = 4): Future[Env] =
    for
      index <- newIndex(chunkSize = 4096)
      dir <- blockingly(AspenDirectory.open(index, opts)(using executionContext))
      table = new FileTable(index, opts)
      leases = new LeaseManager(index, opts)
      _ <- leases.start()
      root = os.temp.dir()
      store = LocalStore.open(root, UUID.randomUUID())
      lock <- blockingly(dir.obtainLock("write.lock"))
    yield
      // The downloader runs on the global context: tests block in its hooks, which the serial test context cannot take
      val e = new Env(index, dir, table, leases, store, root,
        new Downloader(index, table, leases, store, opts, parallelism)(using scala.concurrent.ExecutionContext.global))
      e.lock = lock
      e

  private def randomBytes(n: Int): Array[Byte] =
    val b = new Array[Byte](n)
    new Random(n).nextBytes(b)
    b

  /** Writes `n` random bytes then a footer, correct unless `badChecksum`; returns the bytes written */
  private def writeFooted(e: Env, name: String, n: Int, badChecksum: Boolean = false): Future[Array[Byte]] =
    blockingly:
      val out = e.dir.createOutput(name, IOContext.DEFAULT)
      val body = randomBytes(n)
      out.writeBytes(body, 0, body.length)
      if badChecksum then
        CodecUtil.writeBEInt(out, CodecUtil.FOOTER_MAGIC)
        CodecUtil.writeBEInt(out, 0)
        CodecUtil.writeBELong(out, out.getChecksum + 1)
      else CodecUtil.writeFooter(out)
      out.close()
      body

  private def writeRaw(e: Env, name: String, n: Int): Future[Array[Byte]] =
    blockingly:
      val out = e.dir.createOutput(name, IOContext.DEFAULT)
      val body = randomBytes(n)
      out.writeBytes(body, 0, body.length)
      out.close()
      body

  atest("downloads a multi-chunk file byte for byte"):
    for
      e <- env()
      body <- writeFooted(e, "f", 4096 * 3 + 2048)
      f <- e.entry("f")
      _ <- e.downloader.ensureLocal(Seq(f))
      local = e.bytesOf(f._2.fileId)
      _ <- e.stop()
    yield
      f._2.chunkCount should be (4)
      local.length should be (body.length + 16)
      local.take(body.length) should be (body)

  atest("a file without a footer is downloaded unchecked"):
    for
      e <- env()
      body <- writeRaw(e, "f", 100)
      f <- e.entry("f")
      _ <- e.downloader.ensureLocal(Seq(f))
      local = e.bytesOf(f._2.fileId)
      _ <- e.stop()
    yield local should be (body)

  atest("a corrupt footer checksum fails IOException and leaves no local file"):
    for
      e <- env()
      _ <- writeFooted(e, "f", 6000, badChecksum = true)
      f <- e.entry("f")
      r <- e.downloader.ensureLocal(Seq(f)).transform(scala.util.Success(_))
      local = e.store.isLocal(f._2.fileId)
      leftovers = os.list(e.root / os.RelPath(os.list(e.root).head.last)).map(_.last).filter(_ != "manifest").filter(_ != "mirror.lock")
      _ <- e.stop()
    yield
      r.isFailure should be (true)
      r.failed.get.getMessage should include ("Checksum mismatch in f")
      r.failed.get shouldBe a[IOException]
      local should be (false)
      leftovers should be (Nil)

  atest("registration is released"):
    for
      e <- env()
      _ <- writeFooted(e, "f", 5000)
      f <- e.entry("f")
      _ <- e.downloader.ensureLocal(Seq(f))
      report <- blockingly:
        e.dir.deleteFile("f")
        e.dir.reclaimNow()
      _ <- e.stop()
    yield
      report.filesFreed should be (1)
      report.filesPinned should be (0)

  atest("a deleted and reclaimed file fails NoSuchFileException naming it"):
    for
      e <- env()
      _ <- writeFooted(e, "f", 5000)
      f <- e.entry("f")
      _ = e.downloader.beforeFile = _ =>
        Await.result(blockingly { e.dir.deleteFile("f"); e.dir.reclaimNow() }, 60.seconds)
      r <- e.downloader.ensureLocal(Seq(f)).transform(scala.util.Success(_))
      _ <- e.stop()
    yield
      r.failed.get shouldBe a[NoSuchFileException]
      r.failed.get.getMessage should include ("f")
      e.store.isLocal(f._2.fileId) should be (false)

  atest("a Writing entry fails IOException"):
    for
      e <- env()
      out <- blockingly:
        val o = e.dir.createOutput("w", IOContext.DEFAULT)
        o.writeBytes(randomBytes(100), 0, 100)
        o
      f <- e.entry("w")
      r <- e.downloader.ensureLocal(Seq(f)).transform(scala.util.Success(_))
      _ <- blockingly(out.close())
      _ <- e.stop()
    yield
      f._2.state should be (FileState.Writing)
      r.failed.get shouldBe a[IOException]
      r.failed.get should not be a[NoSuchFileException]

  atest("concurrent ensureLocal of the same file downloads it once"):
    for
      e <- env()
      body <- writeFooted(e, "f", 9000)
      f <- e.entry("f")
      _ <- Future.sequence((1 to 8).map(_ => e.downloader.ensureLocal(Seq(f))))
      local = e.bytesOf(f._2.fileId)
      started = e.downloader.downloadsStarted
      _ <- e.stop()
    yield
      started should be (1L)
      local.take(body.length) should be (body)

  atest("already-local files are skipped"):
    for
      e <- env()
      _ <- writeFooted(e, "f", 9000)
      f <- e.entry("f")
      _ <- e.downloader.ensureLocal(Seq(f))
      before = e.downloader.downloadsStarted
      _ <- e.downloader.ensureLocal(Seq(f))
      _ <- e.stop()
    yield
      before should be (1L)
      e.downloader.downloadsStarted should be (before)

  atest("parallelism bounds the files in flight across callers, and cancelPending stops files not yet started"):
    for
      e <- env(parallelism = 1)
      _ <- Future.sequence((1 to 3).map(i => writeFooted(e, s"f$i", 5000)))
      fs <- Future.sequence((1 to 3).map(i => e.entry(s"f$i")))
      gate = scala.concurrent.Promise[Unit]()
      entered = scala.concurrent.Promise[Unit]()
      active = new java.util.concurrent.atomic.AtomicInteger
      maxActive = new java.util.concurrent.atomic.AtomicInteger
      _ = e.downloader.beforeFile = _ =>
        maxActive.accumulateAndGet(active.incrementAndGet(), math.max(_, _))
        entered.trySuccess(())
        Await.result(gate.future, 30.seconds)
        active.decrementAndGet()
      first = e.downloader.ensureLocal(fs.take(2))
      second = e.downloader.ensureLocal(fs.drop(2))
      _ <- entered.future // f1 is in flight, so only files not yet started are cancelled
      _ = e.downloader.cancelPending()
      later = e.downloader.ensureLocal(fs.drop(2)) // made after the cancel: unaffected
      _ = gate.success(())
      r1 <- first.transform(scala.util.Success(_))
      r2 <- second.transform(scala.util.Success(_))
      r3 <- later.transform(scala.util.Success(_))
      _ <- e.stop()
    yield
      maxActive.get should be (1)
      r1.isFailure should be (true)
      r1.failed.get.getClass.getSimpleName should be ("Cancelled")
      r2.isFailure should be (true)
      r2.failed.get.getClass.getSimpleName should be ("Cancelled")
      r3.isSuccess should be (true)
      e.downloader.downloadsStarted should be (2L)

  atest("cancelling one call stops only its files not yet started"):
    for
      e <- env(parallelism = 1)
      _ <- Future.sequence((1 to 3).map(i => writeFooted(e, s"f$i", 5000)))
      fs <- Future.sequence((1 to 3).map(i => e.entry(s"f$i")))
      gate = scala.concurrent.Promise[Unit]()
      entered = scala.concurrent.Promise[Unit]()
      _ = e.downloader.beforeFile = _ =>
        entered.trySuccess(())
        Await.result(gate.future, 30.seconds)
      a = e.downloader.newCall()
      first = e.downloader.ensureLocal(fs.take(2), a)
      second = e.downloader.ensureLocal(fs.drop(2))
      _ <- entered.future // f1 is in flight
      _ = a.cancel()
      _ = gate.success(())
      r1 <- first.transform(scala.util.Success(_))
      r2 <- second.transform(scala.util.Success(_))
      _ <- e.stop()
    yield
      r1.isFailure should be (true)
      r1.failed.get.getClass.getSimpleName should be ("Cancelled")
      r2.isSuccess should be (true)
      e.downloader.downloadsStarted should be (2L) // f1 and f3; f2 never began

  atest("a file a cancelled call queued is started by another call waiting on it"):
    for
      e <- env(parallelism = 1)
      _ <- Future.sequence((1 to 2).map(i => writeFooted(e, s"f$i", 5000)))
      fs <- Future.sequence((1 to 2).map(i => e.entry(s"f$i")))
      gate = scala.concurrent.Promise[Unit]()
      entered = scala.concurrent.Promise[Unit]()
      _ = e.downloader.beforeFile = _ =>
        entered.trySuccess(())
        Await.result(gate.future, 30.seconds)
      a = e.downloader.newCall()
      first = e.downloader.ensureLocal(fs, a)
      second = e.downloader.ensureLocal(Seq(fs(1)))
      _ <- entered.future
      _ = a.cancel()
      _ = gate.success(())
      r1 <- first.transform(scala.util.Success(_))
      r2 <- second.transform(scala.util.Success(_))
      _ <- e.stop()
    yield
      r1.failed.get.getClass.getSimpleName should be ("Cancelled")
      r2.isSuccess should be (true)
      e.store.isLocal(fs(1)._2.fileId) should be (true)

  atest("onLocal reports a file once its download committed it, never a failed or abandoned one"):
    val reported = java.util.concurrent.ConcurrentHashMap.newKeySet[UUID]()
    for
      e <- env()
      d = new Downloader(e.index, e.table, e.leases, e.store, opts, 4, onLocal = id => reported.add(id))(
        using scala.concurrent.ExecutionContext.global)
      _ <- writeFooted(e, "good", 5000)
      _ <- writeFooted(e, "bad", 5000, badChecksum = true)
      _ <- writeFooted(e, "late", 5000)
      good <- e.entry("good")
      bad <- e.entry("bad")
      late <- e.entry("late")
      _ <- d.ensureLocal(Seq(good))
      failed <- d.ensureLocal(Seq(bad)).transform(scala.util.Success(_))
      // The store closes before the download's first write: nothing is committed, so nothing is reported
      _ = d.beforeFile = _ => e.store.close()
      closed <- d.ensureLocal(Seq(late)).transform(scala.util.Success(_))
      _ <- e.stop()
    yield
      failed.isFailure should be (true)
      closed.isFailure should be (true)
      reported.asScala.toSet should be (Set(good._2.fileId))
