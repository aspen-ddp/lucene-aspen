package io.github.aspen_ddp.lucene

import io.github.aspen_ddp.lucene.impl.{Blocking, Keys}
import org.apache.lucene.store.{Lock, LockObtainFailedException}

import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.util.{Random, Try}

class AspenLogSuite extends LuceneAspenSuite:
  private val opts = DirectoryOptions(leaseRenewInterval = 200.millis, leaseExpiry = 30.seconds,
    reclaimInterval = 1.hour, reclaimGrace = Duration.Zero, ioTimeout = 20.seconds, holder = "log")
  /** Leases that expire soon after renewal stops, for the takeover scenarios */
  private val fast = opts.copy(leaseRenewInterval = 100.millis, leaseExpiry = 1500.millis)

  private def open(index: AspenIndex, o: DirectoryOptions = opts): AspenDirectory =
    AspenDirectory.open(index, o)(using executionContext)

  private def await[T](f: Future[T]): T = Blocking.await(f, 60.seconds, "test")

  private def record(i: Int, size: Int): Array[Byte] =
    val r = new Random(i)
    Array.tabulate(size)(_ => r.nextInt().toByte)

  private def readAll(log: AspenLog, from: LogPosition): Vector[(LogPosition, Array[Byte])] =
    val c = log.read(from)
    try c.toVector
    finally c.close()

  private def causes(e: Throwable): List[Throwable] =
    Iterator.iterate(e)(_.getCause).takeWhile(_ != null).take(20).toList

  /** Takes `write.lock` on `dir`, waiting while another instance's lease keeps it */
  private def takeLock(dir: AspenDirectory): Lock =
    val deadline = 20.seconds.fromNow
    var lock: Option[Lock] = None
    while lock.isEmpty do
      try lock = Some(dir.obtainLock(AspenDirectory.WriteLock))
      catch
        case e: LockObtainFailedException =>
          if deadline.isOverdue() then throw e
          Thread.sleep(100)
    lock.get

  atest("records appended round-trip in order, across segments, from any position"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        try
          val lock = dir.obtainLock(AspenDirectory.WriteLock)
          try
            val log = new AspenLog(dir, "tlog", "h1")
            val records = (0 until 300).map(i => record(i, (i * 37) % 901))
            val positions = records.grouped(30).toVector.flatMap(g => await(log.append(g)))
            positions.size should be (300)
            positions should be (positions.sorted)
            positions.last.segment should be > 2L

            val all = readAll(log, LogPosition.Zero)
            all.map(_._1) should be (positions)
            all.map(_._2.toVector) should be (records.map(_.toVector))

            val p = positions(150)
            val tail = readAll(log, p)
            tail.map(_._1) should be (positions.drop(150))
            tail.map(_._2.toVector) should be (records.drop(150).map(_.toVector))

            log.readAt(p).toVector should be (records(150).toVector)
            log.end should be > positions.last
            log.start should be (LogPosition.Zero)
            // A second handle binds to the same end
            new AspenLog(dir, "tlog", "h1").end should be (log.end)
          finally lock.close()
        finally dir.close()
    yield res

  atest("a record larger than a segment spans segments and reads back whole"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        try
          val lock = dir.obtainLock(AspenDirectory.WriteLock)
          try
            val log = new AspenLog(dir, "tlog", "h1")
            val small = record(1, 100)
            val big = record(2, 20000)
            val after = record(3, 50)
            val p1 = await(log.append(small))
            val p2 = await(log.append(big))
            val (Seq(p3), done) = log.enqueue(Seq(after)): @unchecked
            await(done)
            // About 4,000 payload bytes fit a 4,096-byte segment
            log.end.segment should be >= 4L
            readAll(log, LogPosition.Zero).map(r => (r._1, r._2.toVector)) should be (
              Vector(p1 -> small.toVector, p2 -> big.toVector, p3 -> after.toVector))
            log.readAt(p2).toVector should be (big.toVector)
            log.readAt(p3).toVector should be (after.toVector)
          finally lock.close()
        finally dir.close()
    yield res

  atest("an operation without write.lock held fails IllegalStateException"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        try
          val log = new AspenLog(dir, "tlog", "h1")
          an [IllegalStateException] should be thrownBy log.end
          an [IllegalStateException] should be thrownBy log.read(LogPosition.Zero)
          Try(Await.result(log.append(Array[Byte](1)), 60.seconds)).failed.get shouldBe an [IllegalStateException]
          // Once the lock is held, the log binds
          val lock = dir.obtainLock(AspenDirectory.WriteLock)
          try
            await(log.append(Array[Byte](1))) should be >= log.start
          finally lock.close()
        finally dir.close()
    yield res

  atest("the first bind creates the logs tree, a racing first bind uses the winner's"):
    given ExecutionContext = ExecutionContext.global
    for
      index <- newIndex()
      before <- client.read(index.root)
      _ <- blockingly:
        before.contents.contains(Keys.RootLogs) should be (false)
        val dir = open(index)
        try
          val lock = dir.obtainLock(AspenDirectory.WriteLock)
          try
            val a = new AspenLog(dir, "a", "h1")
            val b = new AspenLog(dir, "b", "h2")
            val ends = await(Future.sequence(Seq(Future(a.end), Future(b.end))))
            ends should be (Seq(LogPosition.Zero, LogPosition.Zero))
            val pa = await(a.append(Seq(record(1, 10), record(2, 20))))
            val pb = await(b.append(record(3, 30)))
            readAll(a, LogPosition.Zero).map(_._1) should be (pa)
            readAll(b, LogPosition.Zero).map(r => (r._1, r._2.toVector)) should be (Vector(pb -> record(3, 30).toVector))
          finally lock.close()
        finally dir.close()
      after <- client.read(index.root)
    yield after.contents.contains(Keys.RootLogs) should be (true)

  atest("a successor writer sees every record a crashed writer's appends completed"):
    given ExecutionContext = ExecutionContext.global
    for
      index <- newIndex()
      res <- blockingly:
        val a = open(index, fast)
        val b = open(index, fast)
        try
          a.obtainLock(AspenDirectory.WriteLock)
          val logA = new AspenLog(a, "tlog", "h1")
          val records = (0 until 100).map(i => record(i, 200 + i))
          val pa = await(Future.sequence(records.map(r => logA.append(r))))
          a.stopLeaseRenewal()
          val lock = takeLock(b)
          try
            val logB = new AspenLog(b, "tlog", "h1")
            val seen = readAll(logB, LogPosition.Zero)
            seen.map(_._1) should be (pa.sorted)
            seen.map(_._2.toVector).toSet should be (records.map(_.toVector).toSet)
            seen.map(r => r._1 -> r._2.toVector).toMap should be (pa.zip(records.map(_.toVector)).toMap)
            logB.end should be (logA.end)
          finally lock.close()
        finally
          a.close()
          b.close()
    yield res

  atest("an append by a writer that was taken over fails WriterFenced and is not visible to the successor"):
    for
      index <- newIndex()
      res <- blockingly:
        val a = open(index, fast)
        val b = open(index, fast)
        try
          a.obtainLock(AspenDirectory.WriteLock)
          val logA = new AspenLog(a, "tlog", "h1")
          val kept = await(logA.append(record(1, 100)))
          a.stopLeaseRenewal()
          val lock = takeLock(b)
          try
            val failure = Try(await(logA.append(record(2, 100)))).failed.get
            causes(failure).exists(_.isInstanceOf[WriterFenced]) should be (true)
            // The log is broken: a later call fails with the same cause
            val again = Try(await(logA.append(record(3, 100)))).failed.get
            causes(again).exists(_.isInstanceOf[WriterFenced]) should be (true)
            val logB = new AspenLog(b, "tlog", "h1")
            readAll(logB, LogPosition.Zero).map(r => (r._1, r._2.toVector)) should be (
              Vector(kept -> record(1, 100).toVector))
          finally lock.close()
        finally
          a.close()
          b.close()
    yield res

  atest("concurrent appends share batches and keep their join order"):
    given ExecutionContext = ExecutionContext.global
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        try
          val lock = dir.obtainLock(AspenDirectory.WriteLock)
          try
            val log = new AspenLog(dir, "tlog", "h1", LogOptions(maxBatchBytes = 2000))
            log.end
            // enqueue hands out positions at join time, in order
            val joined = (0 until 200).map(i => log.enqueue(Seq(record(i, 50 + i % 70))))
            await(Future.sequence(joined.map(_._2)))
            val positions = joined.flatMap(_._1)
            positions should be (positions.sorted)
            positions.distinct.size should be (200)
            readAll(log, LogPosition.Zero).map(_._1) should be (positions)
            log.batchesSent should be < 200L
          finally lock.close()
        finally dir.close()
    yield res

  atest("a batch waits out the linger, and a record over maxBatchBytes is a batch of its own"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        try
          val lock = dir.obtainLock(AspenDirectory.WriteLock)
          try
            val log = new AspenLog(dir, "tlog", "h1", LogOptions(maxBatchBytes = 2000, linger = 500.millis))
            log.end
            val joined = (0 until 10).map(i => log.enqueue(Seq(record(i, 100))))
            await(Future.sequence(joined.map(_._2))(using implicitly, executionContext))
            log.batchesSent should be (1L)
            // A record over the limit is sent alone, its neighbours in batches of their own
            val big = log.enqueue(Seq(record(10, 5000)))
            val after = log.enqueue(Seq(record(11, 100)))
            await(after._2)
            await(big._2)
            log.batchesSent should be (3L)
            readAll(log, LogPosition.Zero).map(_._1) should be (joined.flatMap(_._1) ++ big._1 ++ after._1)
          finally lock.close()
        finally dir.close()
    yield res

  atest("an append racing the teardown of a failed bind fails with the next bind instead of hanging"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        try
          val lock = dir.obtainLock(AspenDirectory.WriteLock)
          try
            new AspenLog(dir, "tlog", "h1").end
            // Another history: Task 3 fails its bind with IllegalStateException
            val other = new AspenLog(dir, "tlog", "h2")
            val once = new java.util.concurrent.atomic.AtomicBoolean(false)
            @volatile var raced: Option[Future[LogPosition]] = None
            // Runs after the failed bind took its waiting appends and before its own future fails: the window
            other.afterBindFailed = () =>
              if once.compareAndSet(false, true) then raced = Some(other.append(Array[Byte](2)))
            Try(Await.result(other.append(Array[Byte](1)), 60.seconds)).failed.get shouldBe an [IllegalStateException]
            raced.isDefined should be (true)
            Try(Await.result(raced.get, 30.seconds)).failed.get shouldBe an [IllegalStateException]
          finally lock.close()
        finally dir.close()
    yield res

