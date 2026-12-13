package io.github.aspen_ddp.lucene

import io.github.aspen_ddp.lucene.impl.Blocking

import scala.concurrent.Future
import scala.concurrent.duration.*
import scala.util.Random

class AspenLogReaderSuite extends LuceneAspenSuite:
  private val opts = DirectoryOptions(leaseRenewInterval = 200.millis, leaseExpiry = 30.seconds,
    reclaimInterval = 1.hour, reclaimGrace = Duration.Zero, ioTimeout = 20.seconds, holder = "log-reader")

  private def open(index: AspenIndex, o: DirectoryOptions = opts): AspenDirectory =
    AspenDirectory.open(index, o)(using executionContext)

  private def await[T](f: Future[T]): T = Blocking.await(f, 60.seconds, "test")

  private def record(i: Int, size: Int): Array[Byte] =
    val r = new Random(i)
    Array.tabulate(size)(_ => r.nextInt().toByte)

  private def asVectors(c: LogCursor): Vector[(LogPosition, Vector[Byte])] =
    try c.map((p, r) => p -> r.toVector).toVector
    finally c.close()

  /** `count` records of 100 to 149 bytes appended in batches of 10 */
  private def appendMany(log: AspenLog, count: Int, seed: Int = 0): Unit =
    (0 until count).map(i => record(seed + i, 100 + i % 50)).grouped(10).foreach(g => await(log.append(g)))

  private def withDirs[T](dirs: AspenDirectory*)(body: => T): T =
    try body
    finally dirs.foreach(d => try d.close() catch case _: Throwable => ())

  /** Runs `body` with directory `a` holding `write.lock` and log "tlog" of history "h1" on it */
  private def withWriter[T](index: AspenIndex)(body: (AspenDirectory, AspenLog) => T): T =
    val a = open(index)
    withDirs(a):
      val lock = a.obtainLock(AspenDirectory.WriteLock)
      try body(a, new AspenLog(a, "tlog", "h1"))
      finally lock.close()

  /** The reader sees what `log` holds: history, start, end, records */
  private def sameAs(reader: AspenLogReader, log: AspenLog): org.scalatest.Assertion =
    reader.historyId shouldBe "h1"
    reader.start shouldBe log.start
    reader.end shouldBe log.end
    val expected = asVectors(log.read(log.start))
    expected.size shouldBe 50
    asVectors(reader.read(reader.start)) shouldBe expected
    val (p, r) = expected(17)
    reader.readAt(p).toVector shouldBe r

  atest("a log that does not exist opens as None"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        withDirs(dir):
          // No logs tree yet
          AspenLogReader.open(dir, "nolog") shouldBe None
          withWriter(index): (_, log) =>
            appendMany(log, 5)
          // The tree exists, the log does not
          AspenLogReader.open(dir, "nolog") shouldBe None
    yield res

  atest("a reader sees the writer's history, start, end and records, without write.lock"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriter(index): (_, logA) =>
          appendMany(logA, 50)
          val b = open(index)
          withDirs(b):
            b.heldWriterFence shouldBe None
            sameAs(AspenLogReader.open(b, "tlog").get, logA)
    yield res

  atest("records appended after open are not seen"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriter(index): (_, logA) =>
          appendMany(logA, 50)
          val b = open(index)
          withDirs(b):
            val reader = AspenLogReader.open(b, "tlog").get
            val before = asVectors(reader.read(reader.start)).size
            val end = reader.end
            await(logA.append(record(999, 70)))
            asVectors(reader.read(reader.start)).size shouldBe before
            reader.end shouldBe end
            an [IllegalArgumentException] should be thrownBy reader.readAt(end)
    yield res

  atest("firstRecordIn gives the first frame starting in each segment"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriter(index): (_, logA) =>
          // 6,000 bytes span two 4,096-byte segments, 10,000 cover at least one whole
          Seq(1000, 6000, 300, 10000, 50).zipWithIndex.foreach((size, i) => await(logA.append(record(i, size))))
          val positions = asVectors(logA.read(logA.start)).map(_._1)
          val b = open(index)
          withDirs(b):
            val reader = AspenLogReader.open(b, "tlog").get
            val segments = reader.start.segment to reader.end.segment
            val found = segments.map(n => n -> reader.firstRecordIn(n))
            found shouldBe segments.map(n => n -> positions.find(_.segment == n))
            found.count(_._2.isEmpty) should be >= 1
            reader.firstRecordIn(reader.end.segment + 1) shouldBe None
    yield res

  atest("a reset history is seen as the new history"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriter(index): (a, logA) =>
          appendMany(logA, 50)
          val reset = new AspenLog(a, "tlog", "h2")
          reset.end shouldBe reset.start
          val b = open(index)
          withDirs(b):
            val reader = AspenLogReader.open(b, "tlog").get
            reader.historyId shouldBe "h2"
            reader.start shouldBe reset.start
            reader.end shouldBe reset.end
            asVectors(reader.read(reader.start)) shouldBe empty
            asVectors(reader.read(LogPosition.Zero)) shouldBe empty
    yield res

  atest("a trim moves the reader's start"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriter(index): (_, logA) =>
          appendMany(logA, 200)
          val positions = asVectors(logA.read(logA.start)).map(_._1)
          val p = positions(positions.indexWhere(_.segment == 3) + 1)
          await(logA.trimBefore(p))
          val b = open(index)
          withDirs(b):
            val reader = AspenLogReader.open(b, "tlog").get
            reader.start shouldBe p
            // p is not segment 3's first frame: the trimmed frames before it are not given
            reader.firstRecordIn(3) shouldBe Some(p)
            reader.firstRecordIn(2) shouldBe None
            asVectors(reader.read(LogPosition.Zero)).map(_._1) shouldBe positions.dropWhile(_ != p)
    yield res

  atest("a read of segments a reset freed after open fails IOException"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriter(index): (a, logA) =>
          appendMany(logA, 50)
          val b = open(index)
          withDirs(b):
            val reader = AspenLogReader.open(b, "tlog").get
            val p = asVectors(logA.read(logA.start))(17)._1
            // The new history frees every segment of the old one, and numbers its own above them
            new AspenLog(a, "tlog", "h2").end
            an [java.io.IOException] should be thrownBy asVectors(reader.read(reader.start))
            an [java.io.IOException] should be thrownBy reader.readAt(p)
    yield res

  atest("a read of segments a trim freed after open fails IOException"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriter(index): (_, logA) =>
          appendMany(logA, 50)
          val b = open(index)
          withDirs(b):
            val reader = AspenLogReader.open(b, "tlog").get
            val p = asVectors(logA.read(logA.start)).head._1
            await(logA.trimBefore(logA.end))
            an [java.io.IOException] should be thrownBy asVectors(reader.read(reader.start))
            an [java.io.IOException] should be thrownBy reader.readAt(p)
    yield res

  atest("a reader-mode directory can open the reader"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriter(index): (_, logA) =>
          appendMany(logA, 50)
          val b = open(index, opts.copy(mirror = Some(MirrorOptions(os.temp.dir()))))
          withDirs(b):
            b.localMirror should not be empty
            sameAs(AspenLogReader.open(b, "tlog").get, logA)
    yield res
