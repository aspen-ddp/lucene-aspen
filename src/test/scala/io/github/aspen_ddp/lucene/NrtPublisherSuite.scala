package io.github.aspen_ddp.lucene

import io.github.aspen_ddp.aspen.common.objects.DataObjectPointer
import io.github.aspen_ddp.lucene.impl.{FileState, Keys, NrtCheckpoint}
import org.apache.lucene.document.{Document, Field, StringField}
import org.apache.lucene.index.{DirectoryReader, IndexWriter, IndexWriterConfig, NoMergePolicy, SegmentInfos, SerialMergeScheduler,
  StandardDirectoryReader, Term}
import org.apache.lucene.store.{BufferedChecksumIndexInput, ByteBuffersDataInput, ByteBuffersIndexInput, Directory,
  LockObtainFailedException}

import java.nio.ByteBuffer
import java.nio.file.NoSuchFileException
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters.*
import scala.util.Try

class NrtPublisherSuite extends LuceneAspenSuite:
  private val opts = DirectoryOptions(leaseRenewInterval = 200.millis, leaseExpiry = 30.seconds,
    reclaimInterval = 1.hour, reclaimGrace = Duration.Zero, ioTimeout = 20.seconds, holder = "nrt")
  /** Leases that expire soon after renewal stops, for the takeover scenario */
  private val fast = opts.copy(leaseRenewInterval = 100.millis, leaseExpiry = 1500.millis)

  private def open(index: AspenIndex, o: DirectoryOptions = opts): AspenDirectory =
    AspenDirectory.open(index, o)(using executionContext)

  private def doc(id: String, kind: String = "doc"): Document =
    val d = new Document()
    d.add(new StringField("id", id, Field.Store.YES))
    d.add(new StringField("kind", kind, Field.Store.NO))
    d

  private def config(): IndexWriterConfig =
    new IndexWriterConfig().setMergeScheduler(new SerialMergeScheduler())

  /** Runs `body` with a writer and its publisher on a new directory of `index`, closing all three after */
  private def withPublisher[T](index: AspenIndex, iwc: IndexWriterConfig = config())(
      body: (AspenDirectory, IndexWriter, AspenNrtPublisher) => T): T =
    val dir = open(index)
    try
      val writer = new IndexWriter(dir, iwc)
      try
        val publisher = new AspenNrtPublisher(writer, dir)
        try body(dir, writer, publisher)
        finally publisher.close()
      finally writer.close()
    finally dir.close()

  private def record(dir: AspenDirectory): NrtCheckpoint =
    dir.readCheckpoint().getOrElse(fail("no checkpoint was published"))

  /** The point a record holds */
  private def infosOf(dir: Directory, r: NrtCheckpoint): SegmentInfos =
    val in = new ByteBuffersIndexInput(new ByteBuffersDataInput(java.util.List.of(ByteBuffer.wrap(r.segmentInfos))), "nrt")
    SegmentInfos.readCommit(dir, new BufferedChecksumIndexInput(in), r.generation)

  /** The revision of the checkpoint object */
  private def checkpointRevision(index: AspenIndex): Any =
    val revision = for
      root <- client.read(index.root)
      ptr = DataObjectPointer(root.contents(Keys.RootNrt).value.bytes)
      state <- client.read(ptr)
    yield state.revision
    impl.Blocking.await(revision, 10.seconds, "reading the checkpoint's revision")

  private def numDocs(manager: AspenNrtReaderManager): Int =
    val r = manager.acquire()
    try r.numDocs()
    finally manager.release(r)

  private def causes(e: Throwable): List[Throwable] =
    Iterator.iterate(e)(_.getCause).takeWhile(_ != null).take(20).toList

  atest("construction publishes the writer's current point"):
    for
      index <- newIndex()
      res <- blockingly:
        withPublisher(index): (dir, _, _) =>
          val r = record(dir)
          (infosOf(dir, r).size(), r.baseGeneration, r.epoch == dir.writerEpoch, r.files)
    // A new writer's SegmentInfos has last generation 0, not -1: generations start at 1, so 0 still precedes any commit
    yield res should be ((0, 0L, true, Vector.empty))

  atest("publish after adding documents writes a record naming every file of the point with its entry"):
    for
      index <- newIndex()
      _ <- blockingly:
        withPublisher(index): (dir, writer, publisher) =>
          (0 until 10).foreach(i => writer.addDocument(doc(s"d$i")))
          publisher.publish()
          val r = record(dir)
          val infos = infosOf(dir, r)
          infos.totalMaxDoc() should be (10)
          r.version should be (infos.getVersion)
          val names = r.files.map(_._1)
          names.toSet should be (infos.files(false).asScala.toSet)
          names.size should be (names.toSet.size)
          names.exists(_.startsWith("segments")) should be (false)
          val looked = dir.lookupEntries(names)
          r.files.foreach: (n, e) =>
            e should be (looked(n))
            e.state should be (FileState.Complete)
    yield succeed

  atest("deletions are written to disk"):
    for
      index <- newIndex()
      res <- blockingly:
        // No merge, which would expunge the deletions instead of writing them
        withPublisher(index, config().setMergePolicy(NoMergePolicy.INSTANCE)): (dir, writer, publisher) =>
          (0 until 10).foreach(i => writer.addDocument(doc(s"d$i", if i < 3 then "gone" else "kept")))
          writer.commit()
          writer.deleteDocuments(new Term("kind", "gone"))
          publisher.publish()
          val r = record(dir)
          // The publisher holds the point, so its names still resolve in the directory
          val reader = StandardDirectoryReader.open(dir, infosOf(dir, r), null, null, null)
          try (r.files.exists(_._1.endsWith(".liv")), reader.numDocs())
          finally reader.close()
    yield res should be ((true, 7))

  atest("the record's bytes parse with SegmentInfos.readCommit using its generation"):
    for
      index <- newIndex()
      res <- blockingly:
        withPublisher(index): (dir, writer, publisher) =>
          writer.addDocument(doc("a"))
          writer.commit()
          // A pending commit advances the writer's generation (2) past its last committed one (1)
          writer.addDocument(doc("b"))
          writer.prepareCommit()
          publisher.publish()
          val r = record(dir)
          val infos = infosOf(dir, r)
          val result = (r.baseGeneration, r.generation, infos.getVersion == r.version, infos.totalMaxDoc())
          writer.rollback()
          result
    yield res should be ((1L, 2L, true, 2))

  atest("an unchanged point is not published again"):
    for
      index <- newIndex()
      res <- blockingly:
        withPublisher(index): (dir, writer, publisher) =>
          writer.addDocument(doc("a"))
          publisher.publish()
          val before = checkpointRevision(index)
          publisher.publish()
          before == checkpointRevision(index)
    yield res should be (true)

  atest("the last published point's files survive merges until a newer publish"):
    for
      index <- newIndex()
      _ <- blockingly:
        withPublisher(index): (dir, writer, publisher) =>
          (0 until 5).foreach(i => writer.addDocument(doc(s"a$i")))
          publisher.publish()
          val p = record(dir).files.map(_._1)
          (0 until 5).foreach(i => writer.addDocument(doc(s"b$i")))
          writer.forceMerge(1)
          dir.lookupEntries(p).keySet should be (p.toSet)
          publisher.publish()
          val now = record(dir).files.map(_._1).toSet
          val mergedAway = p.filterNot(now.contains)
          mergedAway should not be empty
          mergedAway.foreach(n => intercept[NoSuchFileException](dir.lookupEntries(Seq(n))))
    yield succeed

  atest("a point whose publish failed after its record committed stays held until a later publish commits"):
    for
      index <- newIndex()
      _ <- blockingly:
        withPublisher(index): (dir, writer, publisher) =>
          (0 until 5).foreach(i => writer.addDocument(doc(s"a$i")))
          // The record commits, then the publish fails: its outcome is unknown to the publisher
          dir.afterCheckpointPublished = () => throw new java.io.IOException("injected after the record committed")
          intercept[java.io.IOException](publisher.publish())
          dir.afterCheckpointPublished = () => ()
          val p = record(dir).files.map(_._1)
          p should not be empty
          (0 until 5).foreach(i => writer.addDocument(doc(s"b$i")))
          writer.forceMerge(1)
          // The record readers see is the failed publish's: its files must survive the merge
          dir.lookupEntries(p).keySet should be (p.toSet)
          publisher.publish()
          val now = record(dir).files.map(_._1).toSet
          val mergedAway = p.filterNot(now.contains)
          mergedAway should not be empty
          mergedAway.foreach(n => intercept[NoSuchFileException](dir.lookupEntries(Seq(n))))
    yield succeed

  atest("a point whose publish certainly wrote nothing is released at once"):
    for
      index <- newIndex()
      _ <- blockingly:
        withPublisher(index): (dir, writer, publisher) =>
          (0 until 5).foreach(i => writer.addDocument(doc(s"a$i")))
          publisher.publish()
          val live = record(dir).files.map(_._1).toSet
          (0 until 5).foreach(i => writer.addDocument(doc(s"b$i")))
          // Refused before any transaction: nothing was written
          dir.checkpointMaxBytes = Some(10)
          intercept[impl.CheckpointTooLarge](publisher.publish())
          dir.checkpointMaxBytes = None
          record(dir).files.map(_._1).toSet should be (live)
          // The failed point's own files (its new segment) are held by nothing once a merge replaces them
          val failedOnly = dir.listAll().toSet -- live - "write.lock"
          failedOnly should not be empty
          writer.forceMerge(1)
          (dir.listAll().toSet intersect failedOnly) should be (empty)
    yield succeed

  atest("a fenced writer's publish fails WriterFenced"):
    for
      index <- newIndex()
      res <- blockingly:
        val a = open(index, fast)
        val b = open(index, fast)
        try
          val writer = new IndexWriter(a, config())
          try
            val publisher = new AspenNrtPublisher(writer, a)
            try
              // Added before the takeover: Lucene validates the lock as soon as a document opens a new file
              writer.addDocument(doc("late"))
              a.stopLeaseRenewal()
              val deadline = 20.seconds.fromNow
              var lock: Option[org.apache.lucene.store.Lock] = None
              while lock.isEmpty do
                try lock = Some(b.obtainLock(AspenDirectory.WriteLock))
                catch
                  case e: LockObtainFailedException =>
                    if deadline.isOverdue() then throw e
                    Thread.sleep(100)
              try
                val failure = Try(publisher.publish()).failed.toOption
                failure.map(causes(_).exists(_.isInstanceOf[WriterFenced]))
              finally lock.foreach(_.close())
            finally Try(publisher.close())
          finally Try(writer.rollback())
        finally
          a.close()
          b.close()
    yield res should be (Some(true))

  /** Publishes, after the writer's newest point was flushed but not published and a new writer took over, which deleted
    * the point's files as unreferenced; with `opened` the point's segments were opened before the takeover (pooled in
    * the writer), so the publish reaches the file lookup of its record rather than failing to open them. What the
    * publish threw: whether it is `WriterFenced`, and whether a gone file is among what it suppressed
    */
  private def publishAfterTakeover(opened: Boolean): Future[(Option[Boolean], Boolean)] =
    for
      index <- newIndex()
      res <- blockingly:
        val a = open(index)
        val b = open(index)
        try
          val writer = new IndexWriter(a, config())
          try
            val publisher = new AspenNrtPublisher(writer, a)
            try
              writer.addDocument(doc("c"))
              writer.commit()
              writer.addDocument(doc("late"))
              writer.flush()
              if opened then DirectoryReader.open(writer).close()
              b.setLockToken(1L)
              val successor = new IndexWriter(b, config())
              try
                val failure = Try(publisher.publish()).failed.toOption
                (failure.map(_.isInstanceOf[WriterFenced]),
                  failure.toList.flatMap(_.getSuppressed.toList).flatMap(causes)
                    .exists(_.isInstanceOf[NoSuchFileException]))
              finally successor.close()
            finally Try(publisher.close())
          finally Try(writer.rollback())
        finally
          a.close()
          b.close()
    yield res

  atest("a publish failing after a takeover to open a point whose files the new writer deleted fails WriterFenced"):
    publishAfterTakeover(opened = false).map(_ should be ((Some(true), true)))

  atest("a publish failing after a takeover to look up files the new writer deleted fails WriterFenced"):
    publishAfterTakeover(opened = true).map(_ should be ((Some(true), true)))

  atest("concurrent publish calls run one at a time and the last caller sees its documents published"):
    given ExecutionContext = ExecutionContext.global
    for
      index <- newIndex()
      res <- blockingly:
        withPublisher(index): (dir, writer, publisher) =>
          def worker(t: Int): Future[Unit] = Future:
            (0 until 5).foreach: round =>
              (0 until 4).foreach(i => writer.addDocument(doc(s"$t-$round-$i")))
              publisher.publish()
          impl.Blocking.await(Future.sequence(Seq(worker(0), worker(1))), 60.seconds, "publishing threads")
          val r = record(dir)
          val current = publisher.acquire()
          try (r.version == current.getVersion, infosOf(dir, r).totalMaxDoc(), current.numDocs())
          finally publisher.release(current)
    yield res should be ((true, 40, 40))

  private def userDataOf(manager: AspenNrtReaderManager): Map[String, String] =
    val r = manager.acquire()
    try AspenNrtReaderManager.segmentInfos(r).getUserData.asScala.toMap
    finally manager.release(r)

  private def versionOf(manager: AspenNrtReaderManager): Long =
    val r = manager.acquire()
    try r.getVersion
    finally manager.release(r)

  private def entries(kv: (String, String)*): java.util.Map[String, String] = kv.toMap.asJava

  atest("publish with userData: a reader manager on another instance shows the function's entries"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        val rd = open(index)
        try
          val writer = new IndexWriter(dir, config())
          try
            writer.setLiveCommitData(entries("a" -> "1").entrySet())
            writer.addDocument(doc("c"))
            writer.commit()
            writer.addDocument(doc("d1"))
            var value = "v1"
            val publisher = new AspenNrtPublisher(writer, dir, Some(_ => entries("k" -> value)))
            try
              val manager = new AspenNrtReaderManager(rd)
              try
                val first = userDataOf(manager)
                writer.addDocument(doc("d2"))
                value = "v2"
                publisher.publish()
                manager.maybeRefreshBlocking()
                val current = publisher.acquire()
                try (first, userDataOf(manager), versionOf(manager) == current.getVersion)
                finally publisher.release(current)
              finally manager.close()
            finally publisher.close()
          finally writer.close()
        finally
          rd.close()
          dir.close()
    yield
      val (first, second, sameVersion) = res
      first should be (Map("a" -> "1", "k" -> "v1"))
      second should be (Map("a" -> "1", "k" -> "v2"))
      sameVersion should be (true)

  atest("publish with a failing userData function fails that publish and keeps the previous checkpoint"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        val rd = open(index)
        try
          val writer = new IndexWriter(dir, config())
          try
            var calls = 0
            val f: SegmentInfos => java.util.Map[String, String] = _ =>
              calls += 1
              if calls == 2 then throw new IllegalStateException("no user data")
              entries("k" -> s"v$calls")
            // The constructor's publish is the first call
            val publisher = new AspenNrtPublisher(writer, dir, Some(f))
            try
              val manager = new AspenNrtReaderManager(rd)
              try
                writer.addDocument(doc("d1"))
                val failure = intercept[IllegalStateException](publisher.publish())
                manager.maybeRefreshBlocking()
                val afterFailure = (userDataOf(manager), numDocs(manager))
                writer.addDocument(doc("d2"))
                publisher.publish()
                manager.maybeRefreshBlocking()
                (failure.getMessage, afterFailure, userDataOf(manager), numDocs(manager))
              finally manager.close()
            finally publisher.close()
          finally writer.close()
        finally
          rd.close()
          dir.close()
    yield res should be (("no user data", (Map("k" -> "v1"), 0), Map("k" -> "v3"), 2))

  atest("a commit after a checkpoint shows the commit's user data"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        val rd = open(index)
        try
          val writer = new IndexWriter(dir, config())
          try
            writer.addDocument(doc("d1"))
            val publisher = new AspenNrtPublisher(writer, dir, Some(_ => entries("k" -> "v1")))
            try
              val manager = new AspenNrtReaderManager(rd)
              try
                val before = userDataOf(manager)
                writer.setLiveCommitData(entries("k" -> "c").entrySet())
                writer.commit()
                manager.maybeRefreshBlocking()
                (before, userDataOf(manager))
              finally manager.close()
            finally publisher.close()
          finally writer.close()
        finally
          rd.close()
          dir.close()
    yield res should be ((Map("k" -> "v1"), Map("k" -> "c")))
