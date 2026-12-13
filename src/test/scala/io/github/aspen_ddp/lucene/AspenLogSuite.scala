package io.github.aspen_ddp.lucene

import io.github.aspen_ddp.aspen.TestNetwork
import io.github.aspen_ddp.aspen.common.transaction.{DataUpdate, KeyValueUpdate, RefcountUpdate, TransactionDescription}
import io.github.aspen_ddp.aspen.client.InvalidObject
import io.github.aspen_ddp.aspen.common.objects.ObjectPointer
import io.github.aspen_ddp.lucene.impl.{Blocking, Keys, LogFrames, LogSegment, LogStore}
import org.apache.lucene.store.{Lock, LockObtainFailedException}

import scala.concurrent.duration.*
import java.util.concurrent.{CyclicBarrier, Executors}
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

  private def tclient = net.client.asInstanceOf[TestNetwork.TClient]

  /** A batch transaction of the log `name`: it appends to a segment or writes a segment key */
  private def isBatchOf(name: String)(txd: TransactionDescription): Boolean =
    val prefix = Keys.logSegmentKey(name, 0).bytes.dropRight(java.lang.Long.BYTES)
    txd.requirements.exists:
      case _: DataUpdate => true
      case kv: KeyValueUpdate => kv.requirements.exists(_.key.bytes.startsWith(prefix))
      case _ => false

  /** A transaction rewriting the state key of log `name` and freeing nothing: a trim's state move or a reset */
  private def isStateMoveOf(name: String)(txd: TransactionDescription): Boolean =
    val key = Keys.logStateKey(name).bytes
    !txd.requirements.exists(_.isInstanceOf[RefcountUpdate]) && txd.requirements.exists:
      case kv: KeyValueUpdate => kv.requirements.exists(_.key.bytes.sameElements(key))
      case _ => false

  /** A transaction freeing objects: here, segments */
  private def isFree(txd: TransactionDescription): Boolean = txd.requirements.exists(_.isInstanceOf[RefcountUpdate])

  /** Runs `f` with the first batch transaction of log `name` committing but reported unknown, as FileTableSuite's
    * `reportedUnknown` does; waits for `f` and checks that the report was used up
    */
  private def reportedUnknown[T](name: String)(f: => Future[T]): T = reportedUnknownWhere(isBatchOf(name))(f)

  /** Runs `f` with the first transaction matching each of `matching` committing but reported unknown */
  private def reportedUnknownWhere[T](matching: (TransactionDescription => Boolean)*)(f: => Future[T]): T =
    val retried = new java.util.concurrent.atomic.AtomicInteger(0)
    tclient.beforeRetry = _ =>
      retried.incrementAndGet()
      Future.unit
    matching.foreach(m => net.reportCommitAsUnknown(m))
    try
      val r = await(f)
      net.pendingUnknownCommits should be (0)
      retried.get should be >= 1
      r
    finally tclient.beforeRetry = _ => Future.unit

  /** The failure of `f`, as it failed */
  private def failureOf(f: Future[?]): Throwable = Try(Await.result(f, 60.seconds)).failed.get

  private def storeOf(index: AspenIndex, name: String): LogStore = new LogStore(index, name, opts)(using executionContext)

  /** The segments of log `name`, as a settled read lists them */
  private def segmentsOf(index: AspenIndex, name: String): Vector[LogSegment] =
    val store = storeOf(index, name)
    await(store.segments(0, Long.MaxValue, store.settled()))

  /** True iff a read of `p` proves the object deleted */
  private def gone(p: ObjectPointer): Boolean =
    await(client.readMetadata(p).transform(r => scala.util.Success(r.failed.toOption.exists:
      case i: InvalidObject => i.provesDeletion
      case _ => false))(using executionContext))

  /** Appends one record that fills the end's segment exactly, so that the next batch only starts a segment: it has no
    * tail, and pins on the state key. The end must be in a segment that holds records
    */
  private def fillSegment(log: AspenLog, segmentSize: Int): Unit =
    val room = segmentSize - log.end.offset - LogFrames.FrameHeaderBytes
    if room >= 0 then
      await(log.append(record(room, room)))
      log.end.offset should be (segmentSize)

  /** `count` records of 100 to 149 bytes appended in batches of 20, with their positions */
  private def appendMany(log: AspenLog, count: Int): Vector[(LogPosition, Array[Byte])] =
    val records = (0 until count).map(i => record(i, 100 + i % 50))
    val positions = records.grouped(20).toVector.flatMap(g => await(log.append(g)))
    positions.zip(records)

  private def asVectors(rs: Seq[(LogPosition, Array[Byte])]): Seq[(LogPosition, Vector[Byte])] =
    rs.map((p, r) => p -> r.toVector)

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

  atest("a call over maxRecordBytes fails IllegalArgumentException alone; a record within it spans segments"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        try
          val lock = dir.obtainLock(AspenDirectory.WriteLock)
          try
            val limit = 10000
            val log = new AspenLog(dir, "tlog", "h1", LogOptions(maxRecordBytes = limit))
            val first = record(1, 100)
            val p1 = await(log.append(first))
            val before = log.batchesCommitted
            failureOf(log.append(record(2, limit + 1))) shouldBe an [IllegalArgumentException]
            // Records each within the limit, but not together: one call's records are one batch
            failureOf(log.append(Seq(record(3, limit / 2), record(4, limit / 2 + 1)))) shouldBe an [IllegalArgumentException]
            an [IllegalArgumentException] should be thrownBy log.enqueue(Seq(record(5, limit + 1)))
            log.batchesCommitted should be (before)
            // The log stays usable: a record of the limit, larger than a 4,096-byte segment, round-trips
            val big = record(6, limit)
            val p2 = await(log.append(big))
            val after = record(7, 50)
            val p3 = await(log.append(after))
            log.end.segment should be >= 2L
            readAll(log, LogPosition.Zero).map(r => (r._1, r._2.toVector)) should be (
              Vector(p1 -> first.toVector, p2 -> big.toVector, p3 -> after.toVector))
          finally lock.close()
        finally dir.close()
    yield res

  test("LogOptions bounds maxRecordBytes and maxBatchBytes"):
    an [IllegalArgumentException] should be thrownBy LogOptions(maxRecordBytes = 0)
    an [IllegalArgumentException] should be thrownBy LogOptions(maxRecordBytes = LogOptions.MaxBytesLimit + 1)
    an [IllegalArgumentException] should be thrownBy LogOptions(maxBatchBytes = LogOptions.MaxBytesLimit + 1)
    LogOptions(maxRecordBytes = LogOptions.MaxBytesLimit).maxRecordBytes should be (LogOptions.MaxBytesLimit)

  atest("a history id whose segment header leaves no room for a frame fails IllegalArgumentException at construction"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        try
          // No write.lock: construction fails before anything would bind
          an [IllegalArgumentException] should be thrownBy new AspenLog(dir, "tlog", "h" * 4096)
          val lock = dir.obtainLock(AspenDirectory.WriteLock)
          try
            // A long id that still fits works
            val log = new AspenLog(dir, "tlog", "h" * 2000)
            val p = await(log.append(record(1, 3000)))
            log.readAt(p).toVector should be (record(1, 3000).toVector)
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
            log.batchesCommitted should be < 200L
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
            log.batchesCommitted should be (1L)
            // A record over the limit is sent alone, its neighbours in batches of their own
            val big = log.enqueue(Seq(record(10, 5000)))
            val after = log.enqueue(Seq(record(11, 100)))
            await(after._2)
            await(big._2)
            log.batchesCommitted should be (3L)
            readAll(log, LogPosition.Zero).map(_._1) should be (joined.flatMap(_._1) ++ big._1 ++ after._1)
          finally lock.close()
        finally dir.close()
    yield res

  atest("an append racing the teardown of a failed bind fails with the next bind instead of hanging"):
    for
      index <- newIndex()
      res <- blockingly:
        val a = open(index, fast)
        val b = open(index, fast)
        try
          a.obtainLock(AspenDirectory.WriteLock)
          new AspenLog(a, "tlog", "h1").end
          a.stopLeaseRenewal()
          val lock = takeLock(b)
          try
            // Another history: its bind's reset is fenced, as is the next bind's
            val other = new AspenLog(a, "tlog", "h2")
            val once = new java.util.concurrent.atomic.AtomicBoolean(false)
            @volatile var raced: Option[Future[LogPosition]] = None
            // Runs after the failed bind took its waiting appends and before its own future fails: the window
            other.afterBindFailed = () =>
              if once.compareAndSet(false, true) then raced = Some(other.append(Array[Byte](2)))
            failureOf(other.append(Array[Byte](1))).isInstanceOf[WriterFenced] should be (true)
            raced.isDefined should be (true)
            failureOf(raced.get).isInstanceOf[WriterFenced] should be (true)
          finally lock.close()
        finally
          a.close()
          b.close()
    yield res

  atest("concurrent appends share transactions"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        val pool = Executors.newFixedThreadPool(8)
        try
          val lock = dir.obtainLock(AspenDirectory.WriteLock)
          try
            val log = new AspenLog(dir, "tlog", "h1")
            log.end
            val barrier = new CyclicBarrier(8)
            given ExecutionContext = ExecutionContext.fromExecutor(pool)
            // 64 appends started at once from 8 threads
            val started = Future.sequence((0 until 8).map: t =>
              Future:
                barrier.await()
                (0 until 8).map(j => t * 8 + j).map(i => i -> log.append(record(i, 100 + i))))
            val appended = await(started).flatten
            val positions = appended.map((i, f) => i -> await(f)).toMap
            positions.values.toSet.size should be (64)
            log.batchesCommitted should be < 64L
            val all = readAll(log, LogPosition.Zero)
            all.map(_._1) should be (positions.values.toVector.sorted)
            all.map(r => r._1 -> r._2.toVector).toMap should be (
              positions.map((i, p) => p -> record(i, 100 + i).toVector))
          finally lock.close()
        finally
          pool.shutdown()
          dir.close()
    yield res

  atest("enqueue returns positions at once and its future completes once durable"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        try
          val lock = dir.obtainLock(AspenDirectory.WriteLock)
          try
            // The linger holds the batch open, so nothing is durable when enqueue returns
            val log = new AspenLog(dir, "tlog", "h1", LogOptions(linger = 1.second))
            val before = log.end
            val (positions, done) = log.enqueue(Seq(record(1, 100), record(2, 200)))
            positions.size should be (2)
            positions.head should be >= before
            positions should be (positions.sorted)
            done.isCompleted should be (false)
            log.end should be (before)
            await(done)
            log.end should be > positions.last
            log.readAt(positions(0)).toVector should be (record(1, 100).toVector)
            log.readAt(positions(1)).toVector should be (record(2, 200).toVector)
          finally lock.close()
        finally dir.close()
    yield res

  atest("an append reported unknown is neither lost nor duplicated"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        try
          val lock = dir.obtainLock(AspenDirectory.WriteLock)
          try
            val log = new AspenLog(dir, "tlog", "h1")
            log.end should be (LogPosition.Zero)
            // (b) The log is empty: the batch only starts a new segment
            val p1 = reportedUnknown("tlog")(log.append(record(1, 100)))
            // (a) The batch appends to the current segment
            val p2 = reportedUnknown("tlog")(log.append(record(2, 200)))
            // And the log goes on appending
            val p3 = await(log.append(record(3, 300)))
            val expected = Vector(p1 -> record(1, 100).toVector, p2 -> record(2, 200).toVector,
              p3 -> record(3, 300).toVector)
            readAll(log, LogPosition.Zero).map(r => (r._1, r._2.toVector)) should be (expected)
            // A fresh handle sees each record once
            val fresh = new AspenLog(dir, "tlog", "h1")
            fresh.end should be (log.end)
            readAll(fresh, LogPosition.Zero).map(r => (r._1, r._2.toVector)) should be (expected)
          finally lock.close()
        finally dir.close()
    yield res

  atest("a batch sent after a takeover fails WriterFenced and is not replayed"):
    for
      index <- newIndex()
      res <- blockingly:
        val a = open(index, fast)
        val b = open(index, fast)
        try
          a.obtainLock(AspenDirectory.WriteLock)
          val logA = new AspenLog(a, "tlog", "h1")
          val records = (0 until 10).map(i => record(i, 150))
          val kept = records.map(r => await(logA.append(r)))
          val endA = logA.end
          a.stopLeaseRenewal()
          val lock = takeLock(b)
          try
            val failure = failureOf(logA.append(record(10, 150)))
            failure.isInstanceOf[WriterFenced] should be (true)
            failureOf(logA.append(record(11, 150))) should be theSameInstanceAs failure
            Try(logA.enqueue(Seq(record(12, 150)))).failed.get should be theSameInstanceAs failure
            val logB = new AspenLog(b, "tlog", "h1")
            readAll(logB, LogPosition.Zero).map(r => (r._1, r._2.toVector)) should be (
              kept.zip(records.map(_.toVector)))
            logB.end should be (endA)
          finally lock.close()
        finally
          a.close()
          b.close()
    yield res

  atest("a broken log fails every later call with the same cause"):
    for
      index <- newIndex()
      res <- blockingly:
        val a = open(index, fast)
        val b = open(index, fast)
        try
          a.obtainLock(AspenDirectory.WriteLock)
          // Small batches, so that batches queue behind the one in flight
          val logA = new AspenLog(a, "tlog", "h1", LogOptions(maxBatchBytes = 1000))
          val kept = await(logA.append(record(0, 100)))
          a.stopLeaseRenewal()
          val lock = takeLock(b)
          try
            val appends = (1 to 20).map(i => logA.append(record(i, 400)))
            val enqueued = (21 to 25).map(i => logA.enqueue(Seq(record(i, 400))))
            val cause = failureOf(appends.head)
            cause.isInstanceOf[WriterFenced] should be (true)
            // The batch in flight and every queued one fail with the breaking cause
            appends.foreach(f => failureOf(f) should be theSameInstanceAs cause)
            enqueued.foreach(e => failureOf(e._2) should be theSameInstanceAs cause)
            // So does every later call
            failureOf(logA.append(record(30, 10))) should be theSameInstanceAs cause
            failureOf(logA.append(Seq(record(31, 10), record(32, 10)))) should be theSameInstanceAs cause
            Try(logA.enqueue(Seq(record(33, 10)))).failed.get should be theSameInstanceAs cause
            Try(logA.end).failed.get should be theSameInstanceAs cause
            Try(logA.start).failed.get should be theSameInstanceAs cause
            Try(logA.read(LogPosition.Zero)).failed.get should be theSameInstanceAs cause
            Try(logA.readAt(kept)).failed.get should be theSameInstanceAs cause
            failureOf(logA.trimBefore(kept)) should be theSameInstanceAs cause
            readAll(new AspenLog(b, "tlog", "h1"), LogPosition.Zero).map(_._1) should be (Vector(kept))
          finally lock.close()
        finally
          a.close()
          b.close()
    yield res

  atest("a batch that only starts a segment, sent after a successor wrote the log, fails WriterFenced"):
    for
      index <- newIndex()
      res <- blockingly:
        val a = open(index, fast)
        val b = open(index, fast)
        try
          a.obtainLock(AspenDirectory.WriteLock)
          val logA = new AspenLog(a, "tlog", "h1")
          logA.end should be (LogPosition.Zero)
          a.stopLeaseRenewal()
          val lock = takeLock(b)
          try
            // B's first batch rewrites the state key and creates segment 0, both of which A's batch would write
            val logB = new AspenLog(b, "tlog", "h1")
            val kept = await(logB.append(record(1, 100)))
            val failure = failureOf(logA.append(record(2, 100)))
            failure.isInstanceOf[WriterFenced] should be (true)
            readAll(logB, LogPosition.Zero).map(r => (r._1, r._2.toVector)) should be (
              Vector(kept -> record(1, 100).toVector))
          finally lock.close()
        finally
          a.close()
          b.close()
    yield res

  atest("trimBefore frees whole segments before the position and reads start there"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        try
          val lock = dir.obtainLock(AspenDirectory.WriteLock)
          try
            val log = new AspenLog(dir, "tlog", "h1")
            val appended = appendMany(log, 200)
            appended.last._1.segment should be >= 4L
            val before = segmentsOf(index, "tlog")
            // A record in segment 3 that does not start it
            val i = appended.indexWhere(_._1.segment == 3) + 1
            val p = appended(i)._1
            p.segment should be (3L)
            await(log.trimBefore(p))
            log.start should be (p)
            val after = segmentsOf(index, "tlog")
            after.map(_.number) should be (before.map(_.number).filter(_ >= 3))
            before.filter(_.number < 3).foreach(s => gone(s.pointer) should be (true))
            after.foreach(s => gone(s.pointer) should be (false))
            asVectors(readAll(log, LogPosition.Zero)) should be (asVectors(appended.drop(i)))
            readAll(log, log.start).head._1 should be (p)
            // Trimming to the start or before it does nothing
            await(log.trimBefore(appended.head._1))
            await(log.trimBefore(p))
            log.start should be (p)
            segmentsOf(index, "tlog") should be (after)
            // Appends go on after the trim, including a batch that only starts a segment
            fillSegment(log, index.config.chunkSize)
            val endSegment = log.end.segment
            val q = await(log.append(record(1000, 10)))
            q.segment should be (endSegment + 1)
            val fresh = new AspenLog(dir, "tlog", "h1")
            fresh.start should be (p)
            fresh.end should be (log.end)
            readAll(fresh, LogPosition.Zero).last._1 should be (q)
          finally lock.close()
        finally dir.close()
    yield res

  atest("segments left below start by a crash are freed at the next bind"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        try
          val lock = dir.obtainLock(AspenDirectory.WriteLock)
          try
            val log = new AspenLog(dir, "tlog", "h1")
            val appended = appendMany(log, 200)
            val before = segmentsOf(index, "tlog")
            val i = appended.indexWhere(_._1.segment == 3)
            val p = appended(i)._1
            // The state move alone, as a crash before the frees leaves it
            await(storeOf(index, "tlog").moveStart(dir.heldWriterFence.get, p))
            segmentsOf(index, "tlog") should be (before)
            val next = new AspenLog(dir, "tlog", "h1")
            next.start should be (p)
            next.end should be (log.end)
            segmentsOf(index, "tlog").map(_.number) should be (before.map(_.number).filter(_ >= 3))
            before.filter(_.number < 3).foreach(s => gone(s.pointer) should be (true))
            asVectors(readAll(next, LogPosition.Zero)) should be (asVectors(appended.drop(i)))
          finally lock.close()
        finally dir.close()
    yield res

  atest("a new history id empties the log and keeps numbering segments upwards"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        try
          val lock = dir.obtainLock(AspenDirectory.WriteLock)
          try
            val log = new AspenLog(dir, "tlog", "h1")
            appendMany(log, 100)
            val last = log.end.segment
            val before = segmentsOf(index, "tlog")
            val reset = new AspenLog(dir, "tlog", "h2")
            reset.start should be (LogPosition(last + 1, 0))
            reset.end should be (LogPosition(last + 1, 0))
            readAll(reset, LogPosition.Zero) shouldBe empty
            segmentsOf(index, "tlog") shouldBe empty
            before.foreach(s => gone(s.pointer) should be (true))
            // The new history's first batch only starts a segment: it pins on the state key the reset rewrote
            val q = await(reset.append(record(7, 70)))
            q.segment should be (last + 1)
            asVectors(readAll(reset, LogPosition.Zero)) should be (Seq(q -> record(7, 70).toVector))
            val again = new AspenLog(dir, "tlog", "h2")
            again.start should be (LogPosition(last + 1, 0))
            again.end should be (reset.end)
            // Trimmed to its end and reset once more, the numbering still rises
            await(again.trimBefore(again.end))
            again.start should be (again.end)
            segmentsOf(index, "tlog").map(_.number) should be (Vector(last + 1))
            val third = new AspenLog(dir, "tlog", "h3")
            third.start should be (LogPosition(last + 2, 0))
            segmentsOf(index, "tlog") shouldBe empty
            // A log that never had a segment starts its new history at zero
            new AspenLog(dir, "empty", "h1").end should be (LogPosition.Zero)
            val fresh = new AspenLog(dir, "empty", "h2")
            fresh.start should be (LogPosition.Zero)
            fresh.end should be (LogPosition.Zero)
          finally lock.close()
        finally dir.close()
    yield res

  atest("a trim and a history reset reported unknown are recognised by what is left"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        try
          val lock = dir.obtainLock(AspenDirectory.WriteLock)
          try
            val log = new AspenLog(dir, "tlog", "h1")
            val appended = appendMany(log, 200)
            val before = segmentsOf(index, "tlog")
            val i = appended.indexWhere(_._1.segment == 3)
            val p = appended(i)._1
            reportedUnknownWhere(isStateMoveOf("tlog"), isFree)(log.trimBefore(p))
            log.start should be (p)
            segmentsOf(index, "tlog").map(_.number) should be (before.map(_.number).filter(_ >= 3))
            before.filter(_.number < 3).foreach(s => gone(s.pointer) should be (true))
            asVectors(readAll(log, LogPosition.Zero)) should be (asVectors(appended.drop(i)))
            val last = log.end.segment
            val left = segmentsOf(index, "tlog")
            val reset = new AspenLog(dir, "tlog", "h2")
            reportedUnknownWhere(isStateMoveOf("tlog"), isFree)(Future(reset.end)(using ExecutionContext.global)) should be (
              LogPosition(last + 1, 0))
            reset.start should be (LogPosition(last + 1, 0))
            segmentsOf(index, "tlog") shouldBe empty
            left.foreach(s => gone(s.pointer) should be (true))
            val q = await(reset.append(record(9, 90)))
            asVectors(readAll(new AspenLog(dir, "tlog", "h2"), LogPosition.Zero)) should be (Seq(q -> record(9, 90).toVector))
          finally lock.close()
        finally dir.close()
    yield res

  atest("trimBefore past end fails IllegalArgumentException"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        try
          val lock = dir.obtainLock(AspenDirectory.WriteLock)
          try
            val log = new AspenLog(dir, "tlog", "h1")
            await(log.append(record(1, 100)))
            val end = log.end
            failureOf(log.trimBefore(LogPosition(end.segment, end.offset + 1))) shouldBe an [IllegalArgumentException]
            failureOf(log.trimBefore(LogPosition(end.segment + 1, 0))) shouldBe an [IllegalArgumentException]
            log.start should be (LogPosition.Zero)
            // Trimming to the end is allowed and leaves nothing to read; the log goes on appending
            await(log.trimBefore(end))
            log.start should be (end)
            readAll(log, LogPosition.Zero) shouldBe empty
            val q = await(log.append(record(2, 10)))
            readAll(log, LogPosition.Zero).map(_._1) should be (Vector(q))
          finally lock.close()
        finally dir.close()
    yield res

  atest("trimBefore racing batches that rewrite the state breaks nothing and loses no record"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        try
          val lock = dir.obtainLock(AspenDirectory.WriteLock)
          try
            val log = new AspenLog(dir, "tlog", "h1")
            val appended = scala.collection.mutable.ArrayBuffer.empty[(LogPosition, Array[Byte])]
            def add(p: LogPosition, r: Array[Byte]): Unit = appended.synchronized(appended += (p -> r))
            val first = record(0, 10)
            add(await(log.append(first)), first)
            @volatile var done = false
            val trimmer = Future {
              var trims = 0
              var last = LogPosition.Zero
              while !done do
                val target = appended.synchronized(if appended.size > 3 then Some(appended(appended.size - 3)._1) else None)
                target.filter(t => Ordering[LogPosition].gt(t, last)).foreach: t =>
                  await(log.trimBefore(t))
                  last = t
                  trims += 1
                Thread.sleep(1)
              (trims, last)
            }(using ExecutionContext.global)
            try
              for i <- 1 to 15 do
                fillSegment(log, index.config.chunkSize)
                val r = record(i, 20)
                // Only starts a segment: its pin rewrites the state key, as a trim does
                add(await(log.append(r)), r)
            finally done = true
            val (trims, last) = await(trimmer)
            trims should be >= 1
            log.start should be (last)
            val live = appended.synchronized(appended.toVector).filter(r => Ordering[LogPosition].gteq(r._1, last))
            val all = readAll(log, LogPosition.Zero)
            // The fills' records are not in `appended`: keep the ones it holds
            asVectors(all.filter(r => live.exists(_._1 == r._1))) should be (asVectors(live))
            val fresh = new AspenLog(dir, "tlog", "h1")
            fresh.start should be (last)
            fresh.end should be (log.end)
          finally lock.close()
        finally dir.close()
    yield res

  test("commitData and committedPosition round-trip"):
    val (key, value) = AspenLog.commitData("tlog", LogPosition(12, 345))
    key should be ("aspen.log.tlog")
    value should be ("12:345")
    AspenLog.committedPosition(java.util.Map.of(key, value), "tlog") should be (Some(LogPosition(12, 345)))
    AspenLog.committedPosition(java.util.Map.of(key, value), "other") should be (None)
    AspenLog.committedPosition(java.util.Map.of(), "tlog") should be (None)
    for bad <- Seq("", "12", "12:", ":3", "a:3", "1:2:3", "-1:3", "1:-3", "1:99999999999", " 1:3") do
      an [java.io.IOException] should be thrownBy AspenLog.committedPosition(java.util.Map.of(key, bad), "tlog")
    succeed
