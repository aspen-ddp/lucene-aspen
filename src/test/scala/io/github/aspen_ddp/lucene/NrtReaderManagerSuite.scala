package io.github.aspen_ddp.lucene

import org.apache.lucene.document.{Document, Field, StringField}
import org.apache.lucene.index.{DirectoryReader, FilterDirectoryReader, IndexNotFoundException, IndexReader, LeafReader, NotStandardDirectoryReader, IndexWriter, IndexWriterConfig, NoMergePolicy,
  SegmentInfos, SegmentReader, SerialMergeScheduler, Term}
import org.apache.lucene.search.{IndexSearcher, MatchAllDocsQuery}
import org.apache.lucene.store.LockObtainFailedException

import java.util.concurrent.{CountDownLatch, TimeUnit}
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

  /** Runs `body` with a writer and its publisher on a new directory of `index`, and a reader directory in remote mode
    * with `readerOptions`
    */
  private def withWriter[T](index: AspenIndex, iwc: IndexWriterConfig = config(),
                            readerOptions: DirectoryOptions = opts)(
      body: (AspenDirectory, IndexWriter, AspenNrtPublisher, AspenDirectory) => T): T =
    val dir = open(index)
    try
      val writer = new IndexWriter(dir, iwc)
      try
        val publisher = new AspenNrtPublisher(writer, dir)
        try
          val rd = open(index, readerOptions)
          try body(dir, writer, publisher, rd)
          finally rd.close()
        finally publisher.close()
      finally writer.close()
    finally dir.close()

  /** Whether `name` is a file of segment `seg` */
  private def inSegment(seg: String)(name: String): Boolean = name.startsWith(s"${seg}_") || name.startsWith(s"$seg.")

  /** Every block of `name` is in `cache` */
  private def cachedFully(dir: AspenDirectory, cache: BlockCache, name: String): Boolean =
    val e = dir.lookupEntries(Seq(name))(name)
    val bs = dir.options.blockSize
    val keys =
      for
        c <- 0 until e.chunkCount
        chunkLength = math.min(e.chunkSize.toLong, e.length - c.toLong * e.chunkSize).toInt
        b <- 0 until (chunkLength + bs - 1) / bs
      yield BlockKey(e.fileId, c, b * bs, math.min(bs, chunkLength - b * bs))
    keys.forall(cache.contains)

  /** Runs `body` with a writer of separate (not compound) files and a reader directory with its own block cache */
  private def withWarmWriter[T](index: AspenIndex, prewarm: PrewarmOptions = PrewarmOptions())(
      body: (IndexWriter, AspenNrtPublisher, AspenDirectory, BlockCache) => T): T =
    val cache = new BlockCache(1L << 26)
    withWriter(index, config().setUseCompoundFile(false).setMergePolicy(NoMergePolicy.INSTANCE),
        opts.copy(blockCache = cache, prewarm = prewarm)): (_, writer, publisher, rd) =>
      body(writer, publisher, rd, cache)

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

  atest("a refresh that shows the newest point, or finds nothing newer, has not kept its reader behind"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriter(index): (_, writer, publisher, rd) =>
          add(writer, "c", 5)
          writer.commit()
          withManager(rd): manager =>
            val before = manager.lastRefreshKeptBehind
            add(writer, "u", 5)
            publisher.publish()
            manager.maybeRefreshBlocking()
            val shown = (numDocs(manager), manager.lastRefreshKeptBehind)
            manager.maybeRefreshBlocking()
            (before, shown, manager.lastRefreshKeptBehind)
    yield res should be ((false, (10, false), false))

  atest("a refresh meeting a second gone file keeps its reader behind, until a later refresh shows the newest point"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        try
          val rd = open(index)
          try
            val iwc = () => config().setUseCompoundFile(false).setMergePolicy(NoMergePolicy.INSTANCE)
            val writer = new IndexWriter(dir, iwc())
            val kept =
              try
                val publisher = new AspenNrtPublisher(writer, dir)
                try
                  add(writer, "c", 5)
                  writer.commit()
                  withManager(rd): manager =>
                    // A newer commit, and a checkpoint above it, both holding segment _1
                    add(writer, "u", 5)
                    writer.commit()
                    add(writer, "v", 5)
                    publisher.publish()
                    // One of _1's files gone, from both: the checkpoint is skipped, then the commit is gone too
                    dir.deleteFile(dir.listAll().find(inSegment("_1")).get)
                    dir.reclaimNow()
                    manager.maybeRefreshBlocking()
                    val kept = (numDocs(manager), manager.lastRefreshKeptBehind)
                    // A new writer, its commit and checkpoint without segment _1: both readable. The broken commit goes
                    // first, or the new writer would delete its gone file again
                    scala.util.Try(publisher.close())
                    scala.util.Try(writer.rollback())
                    dir.deleteFile(SegmentInfos.getLastCommitSegmentsFileName(dir.listAll()))
                    val again = new IndexWriter(dir, iwc().setOpenMode(IndexWriterConfig.OpenMode.CREATE))
                    try
                      val published = new AspenNrtPublisher(again, dir)
                      try
                        add(again, "w", 5)
                        again.commit()
                        add(again, "x", 2)
                        published.publish()
                        manager.maybeRefreshBlocking()
                        (kept, numDocs(manager), manager.lastRefreshKeptBehind)
                      finally published.close()
                    finally again.close()
                finally scala.util.Try(publisher.close())
              finally scala.util.Try(writer.rollback())
            kept
          finally rd.close()
        finally dir.close()
    yield res should be (((5, true), 7, false))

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

  atest("the constructor warms every segment"):
    for
      index <- newIndex()
      res <- blockingly:
        withWarmWriter(index): (writer, _, rd, _) =>
          add(writer, "c", 50)
          writer.commit()
          withManager(rd)(_.lastWarm)
    yield res.get.files.exists(_.endsWith(".tip")) should be (true)

  /** Commits segment `_0`, opens a manager, adds segment `_1` and makes it visible with `show`, refreshes; the report
    * of the refresh's warm, and whether each of its files of `_1` was cached once the refresh returned
    */
  private def refreshWarm(show: (IndexWriter, AspenNrtPublisher) => Unit) =
    for
      index <- newIndex()
      res <- blockingly:
        withWarmWriter(index): (writer, publisher, rd, cache) =>
          add(writer, "c", 50)
          writer.commit()
          withManager(rd): manager =>
            add(writer, "u", 50)
            show(writer, publisher)
            manager.maybeRefresh()
            val r = manager.lastWarm.get
            (r, r.files.filter(inSegment("_1")).forall(cachedFully(rd, cache, _)), numDocs(manager))
    yield res

  atest("a refresh to a checkpoint warms its new segments before showing it"):
    refreshWarm((_, publisher) => publisher.publish()).map: (r, cached, docs) =>
      docs should be (100)
      r.files.exists(inSegment("_1")) should be (true)
      cached should be (true)
      r.files.exists(inSegment("_0")) should be (false)

  atest("a refresh to a commit warms its new segments"):
    refreshWarm((writer, _) => writer.commit()).map: (r, cached, docs) =>
      docs should be (100)
      r.files.exists(inSegment("_1")) should be (true)
      cached should be (true)
      r.files.exists(inSegment("_0")) should be (false)

  atest("a refresh stuck in warming shows the new reader at about the time limit"):
    val latch = new CountDownLatch(1)
    for
      index <- newIndex()
      res <- blockingly:
        withWarmWriter(index, PrewarmOptions(timeout = 300.millis)): (writer, publisher, rd, _) =>
          add(writer, "c", 5)
          writer.commit()
          withManager(rd): manager =>
            try
              manager.beforeWarmOpen = _ => latch.await(30, TimeUnit.SECONDS)
              add(writer, "u", 5)
              publisher.publish()
              val start = System.nanoTime()
              manager.maybeRefreshBlocking()
              val elapsed = (System.nanoTime() - start).nanos
              (elapsed, numDocs(manager), manager.lastWarm.get.timedOut)
            finally
              latch.countDown()
              manager.lastWarm.foreach(w => scala.concurrent.Await.ready(w.finished, 30.seconds))
    yield
      val (elapsed, docs, timedOut) = res
      elapsed should be < 3.seconds
      docs should be (10)
      timedOut should be (true)

  atest("segmentInfos unwraps a FilterDirectoryReader and refuses others"):
    for
      index <- newIndex()
      res <- blockingly:
        withWriter(index): (_, writer, _, rd) =>
          add(writer, "c", 3)
          writer.commit()
          val plain = DirectoryReader.open(rd)
          val wrapped = new FilterDirectoryReader(DirectoryReader.open(rd), new FilterDirectoryReader.SubReaderWrapper:
            override def wrap(reader: LeafReader): LeafReader = reader):
            override protected def doWrapDirectoryReader(in: DirectoryReader): DirectoryReader = in
            override def getReaderCacheHelper: IndexReader.CacheHelper = in.getReaderCacheHelper
          val twice = new FilterDirectoryReader(wrapped, new FilterDirectoryReader.SubReaderWrapper:
            override def wrap(reader: LeafReader): LeafReader = reader):
            override protected def doWrapDirectoryReader(in: DirectoryReader): DirectoryReader = in
            override def getReaderCacheHelper: IndexReader.CacheHelper = in.getReaderCacheHelper
          try
            val other = new NotStandardDirectoryReader(rd)
            val refused = intercept[IllegalArgumentException](AspenNrtReaderManager.segmentInfos(other))
            (AspenNrtReaderManager.segmentInfos(plain).totalMaxDoc(),
              AspenNrtReaderManager.segmentInfos(twice).totalMaxDoc(), refused.getMessage.nonEmpty)
          finally
            twice.close()
            plain.close()
    yield res should be ((3, 3, true))

  atest("one instance serving readers takes write.lock after a crashed writer's lease expires, readers still readable"):
    for
      index <- newIndex()
      res <- blockingly:
        val a = open(index, fast)
        val b = open(index, fast.copy(lockWait = 20.seconds))
        try
          val wa = new IndexWriter(a, config())
          try
            val publisher = new AspenNrtPublisher(wa, a)
            add(wa, "c", 5)
            wa.commit()
            add(wa, "u", 3)
            publisher.publish()
            val manager = new AspenNrtReaderManager(b)
            val plain = DirectoryReader.open(b)
            try
              val before = (numDocs(manager), plain.numDocs())
              a.stopLeaseRenewal()
              val wb = new IndexWriter(b, config())
              try
                val during = (numDocs(manager), plain.numDocs())
                add(wb, "n", 2)
                wb.commit()
                manager.maybeRefreshBlocking()
                (before, during, numDocs(manager))
              finally wb.close()
            finally
              plain.close()
              manager.close()
              scala.util.Try(publisher.close())
          finally scala.util.Try(wa.rollback())
        finally
          a.close()
          b.close()
    yield res should be (((8, 5), (8, 5), 7))
