package io.github.aspen_ddp.lucene

import org.apache.lucene.document.{Document, Field, StringField}
import org.apache.lucene.index.{DirectoryReader, IndexNotFoundException, IndexWriter, IndexWriterConfig, NoMergePolicy,
  SegmentReader, SerialMergeScheduler, Term}
import org.apache.lucene.search.{IndexSearcher, MatchAllDocsQuery}
import org.apache.lucene.store.LockObtainFailedException

import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

class NrtReaderManagerSuite extends LuceneAspenSuite:
  private val opts = DirectoryOptions(leaseRenewInterval = 200.millis, leaseExpiry = 30.seconds,
    reclaimInterval = 1.hour, reclaimGrace = Duration.Zero, ioTimeout = 20.seconds, holder = "nrt-reader")
  /** Leases that expire soon after renewal stops, for the takeover scenario */
  private val fast = opts.copy(leaseRenewInterval = 100.millis, leaseExpiry = 1500.millis)

  private def open(index: AspenIndex, o: DirectoryOptions = opts): AspenDirectory =
    AspenDirectory.open(index, o)(using executionContext)

  private def doc(id: String): Document =
    val d = new Document()
    d.add(new StringField("id", id, Field.Store.YES))
    d

  private def config(): IndexWriterConfig =
    new IndexWriterConfig().setMergeScheduler(new SerialMergeScheduler())

  private def add(writer: IndexWriter, prefix: String, n: Int): Unit =
    (0 until n).foreach(i => writer.addDocument(doc(s"$prefix$i")))

  private def storedIds(r: DirectoryReader): Set[String] =
    val s = new IndexSearcher(r)
    val stored = s.storedFields()
    s.search(MatchAllDocsQuery.INSTANCE, 1000).scoreDocs.map(sd => stored.document(sd.doc).get("id")).toSet

  /** Runs `body` with the managed reader acquired */
  private def withReader[T](manager: AspenNrtReaderManager)(body: DirectoryReader => T): T =
    val r = manager.acquire()
    try body(r)
    finally manager.release(r)

  private def numDocs(manager: AspenNrtReaderManager): Int = withReader(manager)(_.numDocs())

  /** Runs `body` with a writer and its publisher on a new directory of `index`, and a reader directory in remote mode */
  private def withWriter[T](index: AspenIndex, iwc: IndexWriterConfig = config())(
      body: (AspenDirectory, IndexWriter, AspenNrtPublisher, AspenDirectory) => T): T =
    val dir = open(index)
    try
      val writer = new IndexWriter(dir, iwc)
      try
        val publisher = new AspenNrtPublisher(writer, dir)
        try
          val rd = open(index)
          try body(dir, writer, publisher, rd)
          finally rd.close()
        finally publisher.close()
      finally writer.close()
    finally dir.close()

  private def withManager[T](dir: AspenDirectory)(body: AspenNrtReaderManager => T): T =
    val manager = new AspenNrtReaderManager(dir)
    try body(manager)
    finally manager.close()

  atest("a reader sees published, uncommitted documents"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriter(index): (_, writer, publisher, rd) =>
          add(writer, "c", 5)
          writer.commit()
          withManager(rd): manager =>
            val before = numDocs(manager)
            add(writer, "u", 5)
            publisher.publish()
            manager.maybeRefresh()
            (before, numDocs(manager))
    yield res should be ((5, 10))

  atest("a commit after a checkpoint is shown"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriter(index): (_, writer, publisher, rd) =>
          add(writer, "c", 5)
          writer.commit()
          add(writer, "u", 5)
          publisher.publish()
          withManager(rd): manager =>
            val before = numDocs(manager)
            add(writer, "d", 3)
            writer.commit()
            manager.maybeRefresh()
            (before, numDocs(manager))
    yield res should be ((10, 13))

  atest("an empty index with a published empty point opens with 0 documents"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriter(index): (_, _, _, rd) =>
          withManager(rd)(numDocs)
    yield res should be (0)

  atest("with neither commit nor checkpoint the constructor fails IndexNotFoundException"):
    for
      index <- newIndex()
      _ <- blockingly:
        val rd = open(index)
        try intercept[IndexNotFoundException](new AspenNrtReaderManager(rd))
        finally rd.close()
    yield succeed

  atest("a checkpoint whose files were freed is skipped and the reader falls back to the newest commit"):
    for
      index <- newIndex()
      res <- blockingly:
        val a = open(index, fast)
        val b = open(index, fast)
        val rd = open(index)
        try
          val wa = new IndexWriter(a, config().setMergePolicy(NoMergePolicy.INSTANCE))
          try
            val publisher = new AspenNrtPublisher(wa, a)
            add(wa, "c", 5)
            wa.commit()
            add(wa, "u", 5)
            publisher.publish()
            // A crashes: its lease stops renewing, and B takes over once it has expired
            a.stopLeaseRenewal()
            val deadline = 20.seconds.fromNow
            var wb: Option[IndexWriter] = None
            while wb.isEmpty do
              try wb = Some(new IndexWriter(b, config()))
              catch
                case e: LockObtainFailedException =>
                  if deadline.isOverdue() then throw e
                  Thread.sleep(100)
            try
              // B's IndexFileDeleter deleted A's uncommitted files; the pass frees them
              val report = b.reclaimNow()
              withManager(rd): manager =>
                val shown = numDocs(manager)
                manager.maybeRefresh()
                manager.maybeRefresh()
                (report.filesFreed > 0, shown, numDocs(manager), manager.skippedCount)
            finally
              wb.foreach(_.close())
              scala.util.Try(publisher.close())
          finally scala.util.Try(wa.rollback())
        finally
          rd.close()
          a.close()
          b.close()
    yield res should be ((true, 5, 5, 1))

  atest("a reader on a checkpoint keeps reading it while the writer merges and reclaims"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriter(index): (dir, writer, publisher, rd) =>
          add(writer, "c", 5)
          writer.commit()
          add(writer, "u", 5)
          publisher.publish()
          withManager(rd): manager =>
            val old = manager.acquire()
            try
              val leavesBefore = old.leaves().size()
              writer.forceMerge(1)
              publisher.publish()
              val report = dir.reclaimNow()
              manager.maybeRefresh()
              val leavesAfter = withReader(manager)(_.leaves().size())
              (leavesBefore, report.filesPinned > 0, storedIds(old).size, leavesAfter, numDocs(manager))
            finally manager.release(old)
    yield res should be ((2, true, 10, 1, 10))

  atest("unchanged segments' readers are reused across a refresh"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriter(index, config().setMergePolicy(NoMergePolicy.INSTANCE)): (_, writer, publisher, rd) =>
          add(writer, "c", 5)
          writer.commit()
          withManager(rd): manager =>
            def coreKeys(): Map[String, AnyRef] = withReader(manager): r =>
              r.leaves().asScala.map: l =>
                val sr = l.reader().asInstanceOf[SegmentReader]
                sr.getSegmentName -> (sr.getCoreCacheHelper.getKey: AnyRef)
              .toMap
            val before = coreKeys()
            add(writer, "u", 5)
            publisher.publish()
            manager.maybeRefresh()
            val after = coreKeys()
            (before.size, after.size, before.forall((n, k) => after.get(n).exists(_ eq k)))
    yield res should be ((1, 2, true))

  atest("a refresh from a commit to a checkpoint with changed deletes succeeds"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriter(index, config().setMergePolicy(NoMergePolicy.INSTANCE)): (_, writer, publisher, rd) =>
          add(writer, "c", 10)
          writer.commit()
          withManager(rd): manager =>
            val before = numDocs(manager)
            writer.deleteDocuments((0 until 3).map(i => new Term("id", s"c$i"))*)
            publisher.publish()
            manager.maybeRefresh()
            val afterCheckpoint = withReader(manager)(storedIds)
            writer.deleteDocuments(new Term("id", "c3"))
            publisher.publish()
            manager.maybeRefresh()
            (before, afterCheckpoint, numDocs(manager))
    yield res should be ((10, (3 until 10).map(i => s"c$i").toSet, 6))

  atest("a refresh between two checkpoints of one epoch reuses a segment whose deletes changed"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriter(index, config().setMergePolicy(NoMergePolicy.INSTANCE)): (_, writer, publisher, rd) =>
          add(writer, "u", 10)
          publisher.publish()
          val manager = new AspenNrtReaderManager(rd)
          val result =
            try
              def core(): (Long, AnyRef) = withReader(manager): r =>
                val sr = r.leaves().get(0).reader().asInstanceOf[SegmentReader]
                (sr.getSegmentInfo.getDelGen, sr.getCoreCacheHelper.getKey)
              val (genBefore, keyBefore) = core()
              writer.deleteDocuments((0 until 3).map(i => new Term("id", s"u$i"))*)
              publisher.publish()
              manager.maybeRefresh()
              val (genAfter, keyAfter) = core()
              (genAfter > genBefore, keyAfter eq keyBefore, numDocs(manager), manager.heldViews)
            finally manager.close()
          // Closing the manager closes its reader, which releases every name it held
          (result, manager.heldViews)
    yield res should be (((true, true, 7, 1), 0))
