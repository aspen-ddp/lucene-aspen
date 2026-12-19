package io.github.aspen_ddp.lucene

import io.github.aspen_ddp.lucene.impl.NrtCheckpoint
import org.apache.lucene.document.{Document, Field, StringField}
import org.apache.lucene.index.{DirectoryReader, IndexWriter, IndexWriterConfig, SerialMergeScheduler}
import org.scalatest.concurrent.Eventually.*
import org.scalatest.time.{Millis, Seconds, Span}

import java.io.IOException
import java.util.UUID
import scala.jdk.CollectionConverters.*
import java.util.concurrent.{CountDownLatch, TimeUnit}
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future}

/** `AspenNrtReaderManager` over a mirror-mode reader directory: a checkpoint is shown once its files are local, and
  * they stay local while a reader uses them. Directories run on the global context, because tests block in the
  * mirror's download hook
  */
class NrtMirrorSuite extends LuceneAspenSuite:
  private val opts = DirectoryOptions(leaseRenewInterval = 200.millis, leaseExpiry = 30.seconds,
    reclaimInterval = 1.hour, reclaimGrace = Duration.Zero, ioTimeout = 20.seconds, holder = "nrt-mirror")

  private given PatienceConfig = PatienceConfig(timeout = Span(30, Seconds), interval = Span(50, Millis))

  private val global = ExecutionContext.global

  private def doc(id: String): Document =
    val d = new Document()
    d.add(new StringField("id", id, Field.Store.YES))
    d

  private def config(): IndexWriterConfig = new IndexWriterConfig().setMergeScheduler(new SerialMergeScheduler())

  private def add(writer: IndexWriter, prefix: String, n: Int): Unit =
    (0 until n).foreach(i => writer.addDocument(doc(s"$prefix$i")))

  private def numDocs(manager: AspenNrtReaderManager): Int =
    val r = manager.acquire()
    try r.numDocs()
    finally manager.release(r)

  /** Waits until the mirror of `rd` shows the newest commit, so no download of it is left running */
  private def awaitShown(rd: AspenDirectory): Unit =
    eventually:
      rd.listAll()
      rd.shownCommitGeneration should be (Some(rd.newestCommitGeneration()))

  private def isLocal(rd: AspenDirectory, id: UUID): Boolean = rd.localMirror.get.store.isLocal(id)

  /** A gate for the mirror's downloads: every file signals `entered` and waits in `beforeFile` until `open` */
  private class Gate:
    private val latch = new CountDownLatch(1)
    val entered = new CountDownLatch(1)
    def hook: UUID => Unit = _ =>
      entered.countDown()
      if !latch.await(30, TimeUnit.SECONDS) then throw new IOException("gate never opened")
    def open(): Unit = latch.countDown()

  /** Runs `body` with a remote writer directory, its writer and publisher, and a mirror reader directory */
  private def withWriter[T](index: AspenIndex, parallelism: Int = 4, showBeforeLocal: Boolean = false,
                            minFreeBytes: () => Long = MirrorOptions.NoFloor)(
      body: (AspenDirectory, IndexWriter, AspenNrtPublisher, AspenDirectory) => T): T =
    val dir = AspenDirectory.open(index, opts)(using global)
    try
      val writer = new IndexWriter(dir, config())
      try
        val publisher = new AspenNrtPublisher(writer, dir)
        try
          val root = os.temp.dir()
          val mirror = MirrorOptions(root, parallelism, showBeforeLocal = showBeforeLocal, minFreeBytes = minFreeBytes)
          val rd = AspenDirectory.open(index, opts.copy(mirror = Some(mirror)))(using global)
          try body(dir, writer, publisher, rd)
          finally rd.close()
        finally publisher.close()
      finally writer.close()
    finally dir.close()

  private def userData(manager: AspenNrtReaderManager): Map[String, String] =
    val r = manager.acquire()
    try AspenNrtReaderManager.segmentInfos(r).getUserData.asScala.toMap
    finally manager.release(r)

  /** As `withWriter`, its publisher adding `"k" -> value` to each point's user data; `setValue` changes the value */
  private def withWriterUserData[T](index: AspenIndex)(
      body: (IndexWriter, AspenNrtPublisher, AspenDirectory, String => Unit) => T): T =
    @volatile var value = "v1"
    val dir = AspenDirectory.open(index, opts)(using global)
    try
      val writer = new IndexWriter(dir, config())
      try
        val publisher = new AspenNrtPublisher(writer, dir, Some(_ => java.util.Map.of("k", value)))
        try
          val rd = AspenDirectory.open(index, opts.copy(mirror = Some(MirrorOptions(os.temp.dir(), 4))))(using global)
          try body(writer, publisher, rd, v => value = v)
          finally rd.close()
        finally publisher.close()
      finally writer.close()
    finally dir.close()

  private def withManager[T](dir: AspenDirectory)(body: AspenNrtReaderManager => T): T =
    val manager = new AspenNrtReaderManager(dir)
    try body(manager)
    finally manager.close()

  /** The file ids of `old`'s entries whose names the writer's directory no longer lists */
  private def deletedSince(old: NrtCheckpoint, writerDir: AspenDirectory): Map[String, UUID] =
    val listed = writerDir.listAll().toSet
    old.files.collect { case (n, e) if !listed.contains(n) => n -> e.fileId }.toMap

  atest("a mirror reader downloads a checkpoint's files and then shows it"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriter(index): (_, writer, publisher, rd) =>
          add(writer, "c", 5)
          writer.commit()
          withManager(rd): manager =>
            add(writer, "u", 5)
            publisher.publish()
            manager.maybeRefresh()
            val record = rd.readCheckpoint().get
            (record.files.forall((_, e) => isLocal(rd, e.fileId)), numDocs(manager))
    yield res should be ((true, 10))

  atest("a commit still downloading is not beaten by an older checkpoint"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriter(index): (_, writer, publisher, rd) =>
          add(writer, "c", 5)
          writer.commit()
          awaitShown(rd)
          withManager(rd): manager =>
            val gate = new Gate
            try
              add(writer, "u", 5)
              publisher.publish()
              rd.localMirror.get.beforeFile = gate.hook
              add(writer, "d", 3)
              writer.commit()
              manager.maybeRefresh()
              val whileDownloading = numDocs(manager)
              gate.open()
              eventually:
                manager.maybeRefresh()
                numDocs(manager) should be (13)
              (whileDownloading, numDocs(manager))
            finally gate.open()
    yield res should be ((5, 13))

  atest("a cancelled checkpoint download keeps the current reader and the next refresh succeeds"):
    for
      index <- newIndex()
      res <- blockingly:
        // One file at a time, so files not yet begun are left when the download is cancelled
        withWriter(index, parallelism = 1): (_, writer, publisher, rd) =>
          add(writer, "c", 5)
          writer.commit()
          awaitShown(rd)
          withManager(rd): manager =>
            val gate = new Gate
            try
              add(writer, "u", 5)
              publisher.publish()
              val before = manager.acquire()
              try
                rd.localMirror.get.beforeFile = gate.hook
                val refresh = Future(manager.maybeRefreshBlocking())(using global)
                gate.entered.await(30, TimeUnit.SECONDS) should be (true)
                rd.localMirror.get.downloader.cancelPending()
                gate.open()
                scala.concurrent.Await.result(refresh, 30.seconds)
                val after = manager.acquire()
                val kept = try after eq before finally manager.release(after)
                val behind = manager.lastRefreshKeptBehind
                // The download was cut short: files not begun before the cancel are still remote
                val cutShort = !rd.readCheckpoint().get.files.forall((_, e) => isLocal(rd, e.fileId))
                manager.maybeRefresh()
                (kept, behind, cutShort, manager.skippedCount, manager.heldLocal, numDocs(manager),
                  manager.lastRefreshKeptBehind)
              finally manager.release(before)
            finally gate.open()
    yield res should be ((true, true, true, 0, 1, 10, false))

  atest("a newer commit cancelling the mirror's target does not cancel a running checkpoint download"):
    for
      index <- newIndex()
      res <- blockingly:
        // One file at a time: the target's files queue behind the gated checkpoint file
        withWriter(index, parallelism = 1): (_, writer, publisher, rd) =>
          add(writer, "c", 5)
          writer.commit()
          awaitShown(rd)
          withManager(rd): manager =>
            val gate = new Gate
            try
              add(writer, "u", 5)
              publisher.publish()
              val before = manager.acquire()
              try
                rd.localMirror.get.beforeFile = gate.hook
                val refresh = Future(manager.maybeRefreshBlocking())(using global)
                gate.entered.await(30, TimeUnit.SECONDS) should be (true)
                add(writer, "v", 5)
                writer.commit()
                rd.listAll() // the target for this commit starts, queued behind the checkpoint file
                add(writer, "w", 5)
                writer.commit()
                rd.listAll() // cancels that target
                gate.open()
                scala.concurrent.Await.result(refresh, 30.seconds)
                val after = manager.acquire()
                try ((after ne before), manager.skippedCount, numDocs(manager))
                finally manager.release(after)
              finally manager.release(before)
            finally gate.open()
    yield res should be ((true, 0, 10))

  atest("constructing a manager never waits for a download: it shows the newest checkpoint at once, reading " +
    "remotely"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriter(index): (_, writer, publisher, rd) =>
          add(writer, "c", 5)
          writer.commit()
          awaitShown(rd)
          add(writer, "u", 5)
          publisher.publish()
          val gate = new Gate
          try
            rd.localMirror.get.beforeFile = gate.hook
            val started = System.nanoTime()
            val constructing = Future(new AspenNrtReaderManager(rd))(using global)
            val manager = scala.concurrent.Await.result(constructing, 10.seconds)
            try
              val took = (System.nanoTime() - started).nanos
              val ids = rd.readCheckpoint().get.files.map(_._2.fileId)
              val first = (numDocs(manager), ids.forall(isLocal(rd, _)))
              // The download runs in the background, held while the reader is open
              val heldFirst = manager.heldLocal
              gate.open()
              val waited = manager.waitUntilLocal(10.seconds)
              (took < 5.seconds, first, heldFirst, waited, ids.forall(isLocal(rd, _)), manager.skippedCount)
            finally manager.close()
          finally gate.open()
    yield res should be ((true, (10, false), 1, true, true, 0))

  atest("while the free-space floor holds downloads, a refresh shows a newer checkpoint and commit at once, even " +
    "without showBeforeLocal"):
    for
      index <- newIndex()
      res <- blockingly:
        val floor = new java.util.concurrent.atomic.AtomicLong(0L)
        withWriter(index, minFreeBytes = () => floor.get): (_, writer, publisher, rd) =>
          add(writer, "c", 5)
          writer.commit()
          awaitShown(rd)
          withManager(rd): manager =>
            floor.set(Long.MaxValue / 2)
            add(writer, "u", 5)
            publisher.publish()
            manager.maybeRefreshBlocking()
            val checkpoint = numDocs(manager)
            val ids = rd.readCheckpoint().get.files.map(_._2.fileId)
            val checkpointLocal = ids.forall(isLocal(rd, _))
            add(writer, "v", 5)
            publisher.publish()
            manager.maybeRefreshBlocking()
            val second = numDocs(manager)
            // A commit: the mirror's target for it is held, and the next refresh shows it
            add(writer, "d", 3)
            writer.commit()
            val commit = eventually:
              manager.maybeRefreshBlocking()
              numDocs(manager) should be (18)
              18
            floor.set(0L)
            val local = eventually:
              rd.listAll()
              manager.waitUntilLocal(10.seconds) should be (true)
              true
            (checkpoint, checkpointLocal, second, commit, local, numDocs(manager))
    yield res should be ((10, false, 15, 18, true, 18))

  atest("a checkpoint shown while the floor holds its download becomes local once space is free, with no refresh"):
    for
      index <- newIndex()
      res <- blockingly:
        val floor = new java.util.concurrent.atomic.AtomicLong(0L)
        withWriter(index, minFreeBytes = () => floor.get): (_, writer, publisher, rd) =>
          add(writer, "c", 5)
          writer.commit()
          awaitShown(rd)
          withManager(rd): manager =>
            floor.set(Long.MaxValue / 2)
            add(writer, "u", 5)
            publisher.publish()
            manager.maybeRefreshBlocking()
            val shown = numDocs(manager)
            val ids = rd.readCheckpoint().get.files.map(_._2.fileId)
            val heldLocal = ids.forall(isLocal(rd, _))
            floor.set(0L)
            // No refresh, listAll or waitUntilLocal from here: the manager restarts the download on its own
            val local = eventually:
              ids.forall(isLocal(rd, _)) should be (true)
              true
            (shown, heldLocal, local, numDocs(manager))
    yield res should be ((10, false, true, 10))

  atest("closing a checkpoint reader releases its held files"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriter(index): (dir, writer, publisher, rd) =>
          add(writer, "c", 5)
          writer.commit()
          add(writer, "u", 5)
          publisher.publish()
          val first = rd.readCheckpoint().get
          withManager(rd): manager =>
            val old = manager.acquire()
            val (gone, keptWhileAcquired) =
              try
                writer.forceMerge(1)
                publisher.publish()
                val gone = deletedSince(first, dir)
                rd.listAll() // sweeps
                val kept = gone.values.forall(isLocal(rd, _))
                manager.maybeRefresh()
                (gone, kept)
              finally manager.release(old)
            rd.listAll()
            (gone.nonEmpty, keptWhileAcquired, gone.values.exists(isLocal(rd, _)), numDocs(manager))
    yield res should be ((true, true, false, 10))

  atest("closing the manager releases every hold"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriter(index): (dir, writer, publisher, rd) =>
          add(writer, "c", 5)
          writer.commit()
          add(writer, "u", 5)
          publisher.publish()
          val first = rd.readCheckpoint().get
          val manager = new AspenNrtReaderManager(rd)
          val reader = manager.acquire()
          try
            val heldBefore = manager.heldLocal
            writer.forceMerge(1)
            publisher.publish()
            // The deleted .si files are not open: only the manager's hold keeps them
            val goneSi = deletedSince(first, dir).filter(_._1.endsWith(".si")).values.toSet
            manager.close()
            rd.listAll() // sweeps
            (heldBefore, goneSi.nonEmpty, manager.heldLocal, goneSi.exists(isLocal(rd, _)))
          finally manager.release(reader)
    yield res should be ((1, true, 0, false))

  atest("in mirror mode warming skips files that are not local"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriter(index): (_, writer, _, rd) =>
          val gate = new Gate
          try
            rd.localMirror.get.beforeFile = gate.hook
            add(writer, "c", 5)
            writer.commit()
            // The mirror cannot download the commit, so the constructor reads it remotely
            withManager(rd)(m => (m.lastWarm.get.skippedRemote, numDocs(m)))
          finally gate.open()
    yield
      val (skipped, docs) = res
      skipped should be > 0
      docs should be (5)

  atest("a checkpoint refresh in mirror mode warms its local files"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriter(index): (_, writer, publisher, rd) =>
          add(writer, "c", 5)
          writer.commit()
          awaitShown(rd)
          withManager(rd): manager =>
            add(writer, "u", 5)
            publisher.publish()
            manager.maybeRefresh()
            (manager.lastWarm.get, numDocs(manager))
    yield
      val (r, docs) = res
      docs should be (10)
      r.files.nonEmpty should be (true)
      r.skippedRemote should be (0)

  atest("publish with userData round-trips in mirror mode"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriterUserData(index): (writer, publisher, rd, setValue) =>
          writer.setLiveCommitData(java.util.Map.of("a", "1").entrySet())
          add(writer, "c", 5)
          writer.commit()
          add(writer, "u", 2)
          publisher.publish()
          withManager(rd): manager =>
            val first = userData(manager)
            add(writer, "v", 2)
            setValue("v2")
            publisher.publish()
            manager.maybeRefreshBlocking()
            val current = publisher.acquire()
            val r = manager.acquire()
            try (first, userData(manager), r.getVersion == current.getVersion, r.numDocs())
            finally
              manager.release(r)
              publisher.release(current)
    yield res should be ((Map("a" -> "1", "k" -> "v1"), Map("a" -> "1", "k" -> "v2"), true, 9))

  atest("with showBeforeLocal, an NRT replica shows a checkpoint before its files are local"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriter(index, showBeforeLocal = true): (_, writer, publisher, rd) =>
          add(writer, "c", 5)
          writer.commit()
          awaitShown(rd)
          withManager(rd): manager =>
            val gate = new Gate
            try
              rd.localMirror.get.beforeFile = gate.hook
              add(writer, "u", 5)
              publisher.publish()
              manager.maybeRefresh()
              val record = rd.readCheckpoint().get
              val ids = record.files.map(_._2.fileId)
              val shownBeforeLocal = (numDocs(manager), ids.forall(isLocal(rd, _)))
              // Held for the download and the reader: a sweep keeps what has arrived
              val heldWhileDownloading = manager.heldLocal
              gate.open()
              val waited = manager.waitUntilLocal(10.seconds)
              (shownBeforeLocal, heldWhileDownloading, waited, ids.forall(isLocal(rd, _)), numDocs(manager))
            finally gate.open()
    yield res should be (((10, false), 1, true, true, 10))

  atest("with showBeforeLocal, an NRT replica shows a newer commit before its files are local"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriter(index, showBeforeLocal = true): (_, writer, _, rd) =>
          add(writer, "c", 5)
          writer.commit()
          awaitShown(rd)
          withManager(rd): manager =>
            val gate = new Gate
            try
              rd.localMirror.get.beforeFile = gate.hook
              add(writer, "d", 3)
              writer.commit()
              manager.maybeRefresh()
              val shown = numDocs(manager)
              val early = manager.waitUntilLocal(200.millis)
              gate.open()
              (shown, early, manager.waitUntilLocal(10.seconds))
            finally gate.open()
    yield res should be ((8, false, true))

  atest("waitUntilLocal of an NRT manager is false at its time limit"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriter(index, showBeforeLocal = true): (_, writer, publisher, rd) =>
          add(writer, "c", 5)
          writer.commit()
          awaitShown(rd)
          withManager(rd): manager =>
            val gate = new Gate
            try
              rd.localMirror.get.beforeFile = gate.hook
              add(writer, "u", 5)
              publisher.publish()
              manager.maybeRefresh()
              val started = System.nanoTime()
              val waited = manager.waitUntilLocal(200.millis)
              val took = (System.nanoTime() - started).nanos
              (waited, took >= 200.millis, took < 5.seconds)
            finally gate.open()
    yield res should be ((false, true, true))

  atest("waitUntilLocal of an NRT manager is true at once once the shown point is local, and over a remote directory"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriter(index): (dir, writer, publisher, rd) =>
          add(writer, "c", 5)
          writer.commit()
          add(writer, "u", 5)
          publisher.publish()
          val mirrored = withManager(rd): manager =>
            manager.maybeRefresh()
            manager.waitUntilLocal(Duration.Zero)
          val remote = withManager(dir)(_.waitUntilLocal(Duration.Zero))
          (mirrored, remote)
    yield res should be ((true, true))

  atest("waitUntilLocal of an NRT manager is false at once while the floor holds the download back"):
    for
      index <- newIndex()
      res <- blockingly:
        val floor = new java.util.concurrent.atomic.AtomicLong(Long.MaxValue / 2)
        withWriter(index, showBeforeLocal = true, minFreeBytes = () => floor.get): (_, writer, publisher, rd) =>
          add(writer, "c", 5)
          writer.commit()
          withManager(rd): manager =>
            add(writer, "u", 5)
            publisher.publish()
            manager.maybeRefresh()
            val started = System.nanoTime()
            val waited = manager.waitUntilLocal(30.seconds)
            val took = (System.nanoTime() - started).nanos
            // The mirror's target is retried after its back-off (by a refresh), the failed checkpoint download by the
            // wait itself
            floor.set(0L)
            val after = eventually:
              rd.listAll()
              manager.waitUntilLocal(10.seconds) should be (true)
              true
            (numDocs(manager), waited, took < 1.second, after)
    yield res should be ((10, false, true, true))
