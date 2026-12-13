package io.github.aspen_ddp.lucene

import io.github.aspen_ddp.aspen.client.InvalidObject
import io.github.aspen_ddp.aspen.common.objects.ObjectPointer
import io.github.aspen_ddp.lucene.impl.{Blocking, FileEntry, FileTable, Keys, PendingEntry}
import org.apache.lucene.document.{Document, Field, StringField, TextField}
import org.apache.lucene.index.{DirectoryReader, IndexWriter, IndexWriterConfig, LogDocMergePolicy, SerialMergeScheduler, Term,
  TieredMergePolicy}
import org.apache.lucene.search.{IndexSearcher, MatchAllDocsQuery, TermQuery}
import org.apache.lucene.store.{AlreadyClosedException, IOContext, LockObtainFailedException}
import org.scalatest.concurrent.Eventually.*
import org.scalatest.time.{Millis, Seconds, Span}

import java.io.IOException
import java.util.UUID
import scala.collection.mutable
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters.*
import scala.util.Try

/** Whole-system scenarios: real `IndexWriter`s and `DirectoryReader`s over several `AspenDirectory` instances (each
  * with its own lease) on one Aspen system, and the failures the design must survive
  */
class EndToEndSuite extends LuceneAspenSuite:
  /** Leases that stay live for the whole test; reclaim passes only when a test runs one */
  private val opts = DirectoryOptions(leaseRenewInterval = 200.millis, leaseExpiry = 30.seconds,
    reclaimInterval = 1.hour, reclaimGrace = Duration.Zero, ioTimeout = 20.seconds, writeBufferSize = 1024, blockSize = 512, holder = "e2e")
  /** Leases that expire soon after renewal stops, for the takeover scenarios */
  private val fast = opts.copy(leaseRenewInterval = 100.millis, leaseExpiry = 1500.millis)
  private given PatienceConfig = PatienceConfig(timeout = Span(30, Seconds), interval = Span(50, Millis))

  private def open(index: AspenIndex, o: DirectoryOptions): AspenDirectory =
    AspenDirectory.open(index, o)(using executionContext)

  private def doc(id: String, kind: String): Document =
    val d = new Document()
    d.add(new StringField("id", id, Field.Store.YES))
    d.add(new StringField("kind", kind, Field.Store.NO))
    d

  private def config(): IndexWriterConfig =
    new IndexWriterConfig().setMergeScheduler(new SerialMergeScheduler())

  private def count(r: DirectoryReader, kind: String): Int =
    new IndexSearcher(r).count(new TermQuery(new Term("kind", kind)))

  private def storedIds(r: DirectoryReader): Set[String] =
    val s = new IndexSearcher(r)
    val stored = s.storedFields()
    s.search(MatchAllDocsQuery.INSTANCE, 1000).scoreDocs.map(sd => stored.document(sd.doc).get("id")).toSet

  /** Runs `body` with the managed reader acquired */
  private def withReader[T](manager: AspenNrtReaderManager)(body: DirectoryReader => T): T =
    val r = manager.acquire()
    try body(r)
    finally manager.release(r)

  private def await[T](f: Future[T]): T = Blocking.await(f, 30.seconds, "test step")

  private def lookup(index: AspenIndex, name: String): FileEntry =
    await(new FileTable(index, opts)(using executionContext).lookup(name, client.withReadTimeout(10.seconds))).get

  private def chunkPointers(index: AspenIndex, e: FileEntry): Vector[ObjectPointer] =
    await(new FileTable(index, opts)(using executionContext).chunkPointers(e, client.withReadTimeout(10.seconds)))

  private def gone(p: ObjectPointer): Boolean =
    await(client.readMetadata(p).transform(r => scala.util.Success(r.failed.toOption.exists:
      case i: InvalidObject => i.provesDeletion
      case _ => false))(using executionContext))

  private def pendingIds(index: AspenIndex): Set[UUID] =
    val found = mutable.Set.empty[UUID]
    await(index.pending.foreach: (_, _, vs) =>
      found.synchronized(found += PendingEntry.fromArray(vs.value.bytes).entry.fileId)
      Future.unit
    .map(_ => found.synchronized(found.toSet))(using executionContext))

  private def chunkKeys(index: AspenIndex, fileId: UUID): Int =
    val (lo, hi) = Keys.chunkRange(fileId)
    var n = 0
    await(index.chunks.foreachInRange(lo, hi, (_, _, _) => { synchronized(n += 1); Future.unit })
      .map(_ => synchronized(n))(using executionContext))

  /** Opens an `IndexWriter` on `dir`, retrying while another instance holds `write.lock`. Returns it and the number of
    * attempts refused
    */
  private def takeOver(dir: AspenDirectory, within: FiniteDuration): (IndexWriter, Int) =
    val deadline = within.fromNow
    var refused = 0
    var writer: Option[IndexWriter] = None
    while writer.isEmpty do
      try writer = Some(new IndexWriter(dir, config()))
      catch
        case e: LockObtainFailedException =>
          if deadline.isOverdue() then throw e
          refused += 1
          Thread.sleep(100)
    (writer.get, refused)

  atest("one writer, three readers refreshing while the writer commits 20 times"):
    val commits = 20
    val perCommit = 5
    val total = commits * perCommit
    // A short reclaim interval, so files of old commits are freed while the readers refresh
    val writerOpts = opts.copy(reclaimInterval = 200.millis)
    def reader(dir: AspenDirectory): Vector[(Int, Int)] =
      var deadline = 40.seconds.fromNow // reset at each change seen: a reader fails only if it stalls
      while !DirectoryReader.indexExists(dir) do
        if deadline.isOverdue() then fail("no commit appeared")
        Thread.sleep(10)
      var r = DirectoryReader.open(dir)
      val seen = mutable.ArrayBuffer(count(r, "doc") -> r.numDocs())
      while seen.last._1 < total do
        if deadline.isOverdue() then fail(s"reader saw only ${seen.last}")
        val next = DirectoryReader.openIfChanged(r)
        if next == null then Thread.sleep(10)
        else
          r.close()
          r = next
          seen += count(r, "doc") -> r.numDocs()
          deadline = 40.seconds.fromNow
      r.close()
      seen.toVector

    for
      index <- newIndex()
      seen <- blockingly:
        val w = open(index, writerOpts)
        val readers = (1 to 3).map(_ => open(index, opts))
        try
          val reading = readers.map(d => blockingly(reader(d)))
          val writer = new IndexWriter(w, config())
          try
            for c <- 0 until commits do
              (0 until perCommit).foreach(i => writer.addDocument(doc(s"$c-$i", "doc")))
              writer.commit()
          finally writer.close()
          Blocking.await(Future.sequence(reading)(using implicitly, ExecutionContext.global), 5.minutes, "readers") // a backstop: each reader fails on its own once it stalls
        finally
          readers.foreach(_.close())
          w.close()
    yield
      seen.foreach: counts =>
        counts.foreach((searched, numDocs) => searched should be (numDocs))
        val docCounts = counts.map(_._1)
        docCounts should be (docCounts.sorted)
        docCounts.last should be (total)
      succeed

  atest("one mirror writer, three mirror readers refreshing while the writer commits 20 times"):
    val commits = 20
    val perCommit = 5
    val total = commits * perCommit
    // Mirror directories run on the global context: their opens block until downloads on that context complete
    val global = ExecutionContext.global
    // The readers hold no remote files, so the writer's reclaimer frees the files of old commits under them
    val writerOpts = opts.copy(reclaimInterval = 200.millis, mirror = Some(MirrorOptions(os.temp.dir())))
    def openMirror(index: AspenIndex): AspenDirectory =
      AspenDirectory.open(index, opts.copy(mirror = Some(MirrorOptions(os.temp.dir()))))(using global)
    // The writer stops at half its commits until reader 0 has restarted on them
    val restartedAtHalf = new java.util.concurrent.CountDownLatch(1)
    /** Refreshes until it sees every document. `restart`: once it has seen half, it closes its directory and opens
      * another on the same mirror path, which must find that commit local and catch up from there. Returns the counts
      * seen and, if it restarted, the files the new directory downloaded at open
      */
    def reader(first: AspenDirectory, restart: Boolean): (Vector[(Int, Int)], Option[Long]) =
      val root = first.options.mirror.get.path
      var dir = first
      try
        var deadline = 40.seconds.fromNow // reset at each change seen: a reader fails only if it stalls
        while !DirectoryReader.indexExists(dir) do
          if deadline.isOverdue() then fail("no commit appeared")
          Thread.sleep(10)
        var r = DirectoryReader.open(dir)
        val seen = mutable.ArrayBuffer(count(r, "doc") -> r.numDocs())
        var restarted: Option[Long] = None
        while seen.last._1 < total do
          if deadline.isOverdue() then fail(s"reader saw only ${seen.last}")
          if restart && restarted.isEmpty && seen.last._1 >= total / 2 then
            r.close()
            dir.close()
            dir = AspenDirectory.open(dir.index, opts.copy(mirror = Some(MirrorOptions(root))))(using global)
            restarted = Some(dir.localMirror.get.downloadsStarted)
            restartedAtHalf.countDown()
            r = DirectoryReader.open(dir)
            seen += count(r, "doc") -> r.numDocs()
            deadline = 40.seconds.fromNow
          else
            val next = DirectoryReader.openIfChanged(r)
            if next == null then Thread.sleep(10)
            else
              r.close()
              r = next
              seen += count(r, "doc") -> r.numDocs()
              deadline = 40.seconds.fromNow
        r.close()
        (seen.toVector, restarted)
      finally dir.close()

    for
      index <- newIndex()
      (seen, writerCount) <- blockingly:
        val w = AspenDirectory.open(index, writerOpts)(using global)
        val readers = (1 to 3).map(_ => openMirror(index))
        try
          val reading = readers.zipWithIndex.map((d, i) => blockingly(reader(d, restart = i == 0)))
          val writer = new IndexWriter(w, config())
          try
            for c <- 0 until commits do
              (0 until perCommit).foreach(i => writer.addDocument(doc(s"$c-$i", "doc")))
              writer.commit()
              if c == commits / 2 - 1 && !restartedAtHalf.await(30, java.util.concurrent.TimeUnit.SECONDS) then
                fail("reader 0 did not restart")
          finally writer.close()
          val seen = Blocking.await(Future.sequence(reading)(using implicitly, global), 5.minutes, "readers") // a backstop: each reader fails on its own once it stalls
          val latest = DirectoryReader.open(w)
          (seen, try count(latest, "doc") finally latest.close())
        finally
          readers.foreach(d => Try(d.close()))
          w.close()
    yield
      writerCount should be (total)
      // Restarted on the half-way commit, which was all local already: nothing to download
      seen.map(_._2) should be (Vector(Some(0L), None, None))
      seen.foreach: (counts, _) =>
        counts.foreach((searched, numDocs) => searched should be (numDocs))
        val docCounts = counts.map(_._1)
        docCounts should be (docCounts.sorted)
        docCounts.last should be (writerCount)
      succeed

  atest("long-lived reader survives merges and reclamation"):
    // A tiny cache, so the reader's searches read the chunks from Aspen rather than from blocks it cached early
    val readerOpts = opts.copy(blockCache = new BlockCache(2048))
    val firstIds = (0 until 10).map(i => s"first-$i").toSet
    for
      index <- newIndex()
      res <- blockingly:
        val w = open(index, opts)
        val rd = open(index, readerOpts)
        try
          val mp = new LogDocMergePolicy()
          mp.setMergeFactor(2)
          mp.setMinMergeDocs(1)
          val writer = new IndexWriter(w, config().setMergePolicy(mp))
          try
            firstIds.foreach(id => writer.addDocument(doc(id, "first")))
            writer.commit()
            val reader = DirectoryReader.open(rd)
            val firstFiles = reader.getIndexCommit.getFileNames.asScala.toSet
            val entries = firstFiles.map(n => lookup(index, n))
            val chunks = entries.toVector.flatMap(e => chunkPointers(index, e))
            def check(): Unit =
              count(reader, "first") should be (10)
              count(reader, "later") should be (0)
              storedIds(reader) should be (firstIds)
            check()
            for c <- 1 to 20 do
              (0 until 10).foreach(i => writer.addDocument(doc(s"later-$c-$i", "later")))
              writer.commit()
              w.reclaimNow()
              check()
            val leftOfFirst = firstFiles.intersect(w.listAll().toSet)
            val pinned = w.reclaimNow()
            val pendingWhileOpen = pendingIds(index)
            val heldBack = entries.filter(e => pendingWhileOpen.contains(e.fileId))
            val heldBackAlive = heldBack.forall(e => !gone(e.readers))
            check()
            reader.close()
            val afterClose = w.reclaimNow()
            val pendingAfter = pendingIds(index)
            val readersFreed = entries.forall(e => gone(e.readers))
            val chunksFreed = chunks.forall(gone)
            val keysLeft = entries.toSeq.map(e => chunkKeys(index, e.fileId)).sum
            val latest = DirectoryReader.open(w)
            val finalCount = try latest.numDocs() finally latest.close()
            (leftOfFirst, pinned.filesPinned > 0, heldBack.nonEmpty, heldBackAlive, chunks.nonEmpty,
              afterClose.filesPinned, pendingAfter, readersFreed, chunksFreed, keysLeft, finalCount)
          finally writer.close()
        finally
          rd.close()
          w.close()
    yield res should be ((Set.empty, true, true, true, true, 0, Set.empty, true, true, 0, 210))

  atest("stolen lock aborts the old writer's commit"):
    for
      index <- newIndex()
      res <- blockingly:
        val a = open(index, fast)
        val b = open(index, fast)
        try
          val wa = new IndexWriter(a, config())
          (0 until 3).foreach(i => wa.addDocument(doc(s"a1-$i", "a1")))
          wa.commit()
          // A has uncommitted work when its lease stops renewing (a pause or a partition)
          (0 until 2).foreach(i => wa.addDocument(doc(s"a2-$i", "a2")))
          a.stopLeaseRenewal()
          // B takes over only once A's lease has expired
          val (wb, refused) = takeOver(b, 20.seconds)
          try
            wb.addDocument(doc("b-0", "b"))
            wb.setLiveCommitData(Map("writer" -> "B").asJava.entrySet())
            wb.commit()
            // The fence itself, not only Lucene's lock check, stops the transactions of A while it holds the lock
            val direct = Try(a.createOutput("_stale.fdt", IOContext.DEFAULT)).failed.toOption
            wa.setLiveCommitData(Map("writer" -> "A").asJava.entrySet())
            val commitFailure = Try(wa.commit()).failed.toOption
            val retryFailure = Try(wa.commit()).failed.toOption
            val segments = b.listAll().filter(_.startsWith("segments")).toSeq
            val pendingSegments = b.listAll().filter(_.startsWith("pending_segments")).toSeq
            val reader = DirectoryReader.open(b)
            try
              val commit = reader.getIndexCommit
              (refused > 0, commitFailure.map(_.isInstanceOf[IOException]),
                retryFailure.map(e => e.isInstanceOf[IOException] || e.isInstanceOf[AlreadyClosedException]),
                direct.map(_.isInstanceOf[WriterFenced]), segments, pendingSegments,
                commit.getSegmentsFileName, commit.getUserData.asScala.toMap,
                count(reader, "a1"), count(reader, "a2"), count(reader, "b"))
            finally reader.close()
          finally
            wb.close()
            Try(wa.rollback())
        finally
          a.close()
          b.close()
    yield res should be ((true, Some(true), Some(true), Some(true), Seq("segments_2"), Nil,
      "segments_2", Map("writer" -> "B"), 3, 0, 1))

  atest("crash mid-write leaves no permanent garbage"):
    val orphan = "_9.fdt"
    for
      index <- newIndex()
      res <- blockingly:
        // The crashed writer: committed once, then was writing a file, with an input open on it, when it died
        val crashed = open(index, fast)
        val wc = new IndexWriter(crashed, config())
        (0 until 3).foreach(i => wc.addDocument(doc(s"c-$i", "c")))
        wc.commit()
        val out = crashed.createOutput(orphan, IOContext.DEFAULT)
        out.writeBytes(Array.fill[Byte](10000)(7), 0, 10000)
        val in = crashed.openInput(orphan, IOContext.DEFAULT)
        in.readByte()
        // Resolved before the crash, so the takeover's wait for the lease to expire starts only after them
        val entry = lookup(index, orphan)
        val chunks = chunkPointers(index, entry)
        val next = open(index, fast)
        crashed.stopLeaseRenewal() // the output, the input, the writer and the directory are dropped unclosed
        try
          // The new writer takes over once the crashed lease expired; its IndexFileDeleter deletes the orphan
          val (w, refused) = takeOver(next, 20.seconds)
          try
            val orphanListed = next.listAll().contains(orphan)
            w.addDocument(doc("n-0", "n"))
            w.commit()
            val report = next.reclaimNow()
            val reader = DirectoryReader.open(next)
            val docs = try reader.numDocs() finally reader.close()
            (refused > 0, orphanListed, report.filesPinned, pendingIds(index), gone(entry.readers),
              chunks.size, chunks.forall(gone), chunkKeys(index, entry.fileId), docs)
          finally w.close()
        finally next.close()
    // 10000 bytes through a 1024-byte buffer: 9216 flushed, in chunks of 4096, 4096 and 1024
    yield res should be ((true, false, 0, Set.empty, true, 3, true, 0, 4))

  atest("a writer publishing every 200 ms with merges, two remote and two mirror NRT readers"):
    val global = ExecutionContext.global
    // The writer frees deleted files every 200 ms, once they are a second old: readers that fall behind meet gone files
    val writerOpts = opts.copy(reclaimInterval = 200.millis, reclaimGrace = 1.second)
    def openReader(index: AspenIndex, mirrored: Boolean): AspenDirectory =
      val o = if mirrored then opts.copy(mirror = Some(MirrorOptions(os.temp.dir()))) else opts
      // Mirror directories run on the global context: their opens block until downloads on that context complete
      AspenDirectory.open(index, o)(using global)
    // Merges at every few flushes
    def mergePolicy(): TieredMergePolicy =
      val mp = new TieredMergePolicy()
      mp.setSegmentsPerTier(2)
      mp.setMaxMergeAtOnce(2)
      mp
    @volatile var finalCount = -1
    /** Refreshes until the writer is done and it shows the final count; returns the counts it saw */
    def reader(dir: AspenDirectory): Vector[(Int, Int)] =
      val manager = new AspenNrtReaderManager(dir)
      try
        var deadline = 40.seconds.fromNow // reset at each change seen: a reader fails only if it stalls
        def observe(): (Int, Int) =
          val r = manager.acquire()
          try count(r, "doc") -> r.numDocs()
          finally manager.release(r)
        val seen = mutable.ArrayBuffer(observe())
        while finalCount < 0 || seen.last._1 != finalCount do
          if deadline.isOverdue() then fail(s"reader saw only ${seen.last}, of $finalCount")
          if manager.maybeRefresh() then
            val now = observe()
            if now != seen.last then
              seen += now
              deadline = 40.seconds.fromNow
          Thread.sleep(10)
        seen.toVector
      finally manager.close()

    for
      index <- newIndex()
      (seen, written, writerShows, writerSegments, commits, publishes, committed) <- blockingly:
        val w = open(index, writerOpts)
        val readers = Vector(false, false, true, true).map(openReader(index, _))
        try
          val writer = new IndexWriter(w, config().setMergePolicy(mergePolicy()))
          try
            val publisher = new AspenNrtPublisher(writer, w)
            try
              // The publisher's first point is published: the readers start on it
              val reading = readers.map(d => blockingly(reader(d)))
              var written = 0
              var commits = 0
              var publishes = 0
              var committed = 0
              val start = Deadline.now
              val end = start + 5.seconds
              var nextPublish = 200.millis.fromNow
              var nextCommit = start + 2.seconds
              def addBatch(): Unit =
                (0 until 5).foreach: i =>
                  writer.addDocument(doc(s"$written-$i", "doc"))
                written += 5
              while end.hasTimeLeft() do
                addBatch()
                if nextCommit.isOverdue() then
                  writer.commit()
                  commits += 1
                  committed = written
                  nextCommit = start + 2.seconds * (commits + 1)
                if nextPublish.isOverdue() then
                  publisher.publish()
                  publishes += 1
                  nextPublish = 200.millis.fromNow
                Thread.sleep(20)
              // A last batch, never committed, so readers can only end on it through a checkpoint
              addBatch()
              publisher.publish()
              val (writerShows, writerSegments) =
                val r = publisher.acquire()
                try (r.numDocs(), r.leaves().size())
                finally publisher.release(r)
              finalCount = written
              val seen = Blocking.await(Future.sequence(reading)(using implicitly, global), 5.minutes, "readers") // a backstop: each reader fails on its own once it stalls
              (seen, written, writerShows, writerSegments, commits, publishes, committed)
            finally publisher.close()
          finally writer.close()
        finally
          readers.foreach(d => Try(d.close()))
          w.close()
    yield
      writerShows should be (written)
      commits should be >= 2
      publishes should be > commits
      // Every publish and commit flushed a segment: merges keep their number down
      writerSegments should be < publishes
      // The final count was never committed: readers ending on it saw a checkpoint
      written should be > committed
      seen.foreach: counts =>
        counts.foreach((searched, numDocs) => searched should be (numDocs))
        val docCounts = counts.map(_._1)
        docCounts should be (docCounts.sorted)
        docCounts.last should be (written)
      succeed

  atest("segment-name reuse after a takeover never shows another file's bytes"):
    def ids(prefix: String, range: Range): Set[String] = range.map(i => s"$prefix$i").toSet
    /** The file ids of the checkpoint's files of segment `_1` */
    def segmentOne(dir: AspenDirectory): Map[String, UUID] =
      dir.readCheckpoint().get.files.collect { case (n, e) if n.startsWith("_1.") => n -> e.fileId }.toMap
    for
      index <- newIndex()
      res <- blockingly:
        val a = open(index, opts)
        val b = open(index, opts)
        val rd = open(index, opts)
        try
          val wa = new IndexWriter(a, config())
          try
            val pa = new AspenNrtPublisher(wa, a)
            ids("a", 0 until 5).foreach(id => wa.addDocument(doc(id, "a")))
            wa.commit()
            ids("a", 5 until 10).foreach(id => wa.addDocument(doc(id, "a")))
            pa.publish() // flushes the uncommitted segment _1
            val ofA = segmentOne(rd)
            val manager = new AspenNrtReaderManager(rd)
            try
              val old = manager.acquire()
              try
                val oldIds = storedIds(old)
                // A abandons its uncommitted segment: rolling back deletes _1's files and releases write.lock. (After
                // a crash instead, the next writer's IndexFileDeleter would see A's _1 files and name past them)
                pa.close()
                wa.rollback()
                val (wb, _) = takeOver(b, 20.seconds)
                try
                  val pb = new AspenNrtPublisher(wb, b)
                  try
                    ids("b", 0 until 5).foreach(id => wb.addDocument(doc(id, "b")))
                    pb.publish() // flushes B's own segment, named _1 again
                    val ofB = segmentOne(rd)
                    // A's _1 files are deleted; the old reader's open inputs keep them from being freed
                    val report = b.reclaimNow()
                    val oldAfter = storedIds(old)
                    val refreshed = manager.maybeRefresh()
                    val newIds = withReader(manager)(storedIds)
                    (oldIds, ofA.nonEmpty && ofA.keySet == ofB.keySet, ofA.forall((n, id) => ofB(n) != id),
                      report.filesPinned > 0, oldAfter, refreshed, newIds)
                  finally pb.close()
                finally wb.close()
              finally manager.release(old)
            finally manager.close()
          finally Try(wa.rollback())
        finally
          rd.close()
          a.close()
          b.close()
    yield res should be ((ids("a", 0 until 10), true, true, true, ids("a", 0 until 10), true,
      ids("a", 0 until 5) ++ ids("b", 0 until 5)))

  atest("acknowledged operations survive a writer crash and are replayed by the next writer"):
    val utf8 = java.nio.charset.StandardCharsets.UTF_8
    for
      index <- newIndex()
      res <- blockingly:
        // Writer A logs each operation, and applies it only once the log acknowledged it
        val a = open(index, fast)
        val wa = new IndexWriter(a, config())
        val logA = new AspenLog(a, "ops", "h1")
        for i <- 0 until 200 do
          await(logA.append(s"add $i".getBytes(utf8)))
          wa.addDocument(doc(i.toString, "doc"))
          if i == 99 then
            wa.setLiveCommitData(Map(AspenLog.commitData("ops", logA.end)).asJava.entrySet())
            wa.commit()
        val b = open(index, fast)
        a.stopLeaseRenewal() // A crashes: its writer, log and directory are dropped, nothing closed
        try
          // B takes over once A's lease expired, and replays the log from the position its last commit recorded
          val (wb, refused) = takeOver(b, 20.seconds)
          try
            val from = AspenLog.committedPosition(wb.getLiveCommitData.asScala.map(e => e.getKey -> e.getValue).toMap
              .asJava, "ops").get
            val committed =
              val r = DirectoryReader.open(wb)
              try storedIds(r) finally r.close()
            val logB = new AspenLog(b, "ops", "h1")
            val applied = mutable.ArrayBuffer.empty[Int]
            val cursor = logB.read(from)
            try
              cursor.foreach: (_, record) =>
                val id = new String(record, utf8).stripPrefix("add ").toInt
                if !committed.contains(id.toString) then
                  wb.addDocument(doc(id.toString, "doc"))
                  applied += id
            finally cursor.close()
            wb.setLiveCommitData(Map(AspenLog.commitData("ops", logB.end)).asJava.entrySet())
            wb.commit()
            val r = DirectoryReader.open(b)
            val (docs, ids) = try (r.numDocs(), storedIds(r)) finally r.close()
            (refused > 0, committed.size, applied.toVector, docs, ids == (0 until 200).map(_.toString).toSet)
          finally wb.close()
        finally b.close()
    yield res should be ((true, 100, (100 until 200).toVector, 200, true))

  atest("concurrent indexing threads lose no acknowledged operation across a mid-way commit and a writer crash"):
    val utf8 = java.nio.charset.StandardCharsets.UTF_8
    val threads = 4
    for
      index <- newIndex()
      res <- blockingly:
        val a = open(index, fast)
        val wa = new IndexWriter(a, config())
        val logA = new AspenLog(a, "ops", "h1")
        // The documented recipe: each indexing thread holds the read side across its append and its apply, the
        // committer takes the write side to read the log's end, so every record before that end has been applied
        val applying = new java.util.concurrent.locks.ReentrantReadWriteLock()
        val acked = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()
        val attempted = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()
        val ackCount = new java.util.concurrent.atomic.AtomicInteger(0)
        val pool = java.util.concurrent.Executors.newFixedThreadPool(threads)
        // Set once B was opened: a thread's append may fail only after that
        @volatile var crashed = false
        val failures = new java.util.concurrent.ConcurrentLinkedQueue[(String, Boolean, Throwable)]()
        val indexers = (0 until threads).map: t =>
          pool.submit((() =>
            var i = 0
            var stopped = false
            try
              while !stopped && i < 2000 do
                val id = s"$t-$i"
                applying.readLock().lock()
                try
                  attempted.add(id)
                  val appended = Try(Blocking.await(logA.append(s"add $id".getBytes(utf8)), 30.seconds, "append"))
                  appended match
                    case scala.util.Success(_) =>
                      wa.updateDocument(new Term("id", id), doc(id, "doc"))
                      acked.add(id)
                      ackCount.incrementAndGet()
                    case scala.util.Failure(e) =>
                      failures.add((id, crashed, e))
                      stopped = true // fenced once B took over
                finally applying.readLock().unlock()
                i += 1
                Thread.sleep(2)
            catch case e: Throwable => failures.add((s"$t-$i", crashed, e))
          ): java.util.concurrent.Callable[Unit])
        /** Waits until `count` operations were acknowledged; fails at once, with the first failure, if the threads stop
          * before (or any thread failed before the crash), and after a deadline
          */
        def awaitAcks(count: Int): Unit =
          val deadline = 60.seconds.fromNow
          while ackCount.get < count && !indexers.forall(_.isDone) && failures.isEmpty && deadline.hasTimeLeft() do
            Thread.sleep(5)
          Option(failures.peek()).foreach: (id, _, e) =>
            throw new AssertionError(s"Operation $id failed before the crash: $e", e)
          if ackCount.get < count then
            throw new AssertionError(s"Only ${ackCount.get} of $count operations acknowledged " +
              s"(threads done: ${indexers.count(_.isDone)})")
        try
          awaitAcks(100)
          // A commit mid-way, while the threads keep indexing
          applying.writeLock().lock()
          val position =
            try logA.end
            finally applying.writeLock().unlock()
          wa.setLiveCommitData(Map(AspenLog.commitData("ops", position)).asJava.entrySet())
          wa.commit()
          awaitAcks(250)
          val b = open(index, fast)
          crashed = true
          a.stopLeaseRenewal() // A crashes while its threads index: nothing closed, its appends fail once B takes over
          try
            val (wb, _) = takeOver(b, 20.seconds)
            try
              indexers.foreach(_.get(60, java.util.concurrent.TimeUnit.SECONDS))
              failures.asScala.find(!_._2).foreach: (id, _, e) =>
                throw new AssertionError(s"Operation $id failed before the crash: $e", e)
              val from = AspenLog.committedPosition(wb.getLiveCommitData.asScala.map(e => e.getKey -> e.getValue).toMap
                .asJava, "ops").get
              val logB = new AspenLog(b, "ops", "h1")
              val cursor = logB.read(from)
              // Replay tolerates operations already in the index: updateDocument by id
              try
                cursor.foreach: (_, record) =>
                  val id = new String(record, utf8).stripPrefix("add ")
                  wb.updateDocument(new Term("id", id), doc(id, "doc"))
              finally cursor.close()
              wb.commit()
              val r = DirectoryReader.open(b)
              try
                val s = new IndexSearcher(r)
                val stored = s.storedFields()
                val ids = s.search(MatchAllDocsQuery.INSTANCE, r.maxDoc() max 1).scoreDocs
                  .map(sd => stored.document(sd.doc).get("id")).toVector
                val ackedNow = acked.asScala.toSet
                (ackedNow.size >= 250, ackedNow.subsetOf(ids.toSet), ids.toSet.subsetOf(attempted.asScala.toSet),
                  ids.size == ids.toSet.size)
              finally r.close()
            finally wb.close()
          finally b.close()
        finally pool.shutdownNow()
    yield res should be ((true, true, true, true))

  atest("a remote reader restarted on its disk cache path reads its working set from disk"):
    val memoryBytes = 64 * 1024
    val vocabulary = (0 until 500).map(i => s"w$i")
    val queries = vocabulary.take(40).map(word => new TermQuery(new Term("body", word)))
    def search(r: DirectoryReader): Vector[(Int, Vector[String])] =
      val s = new IndexSearcher(r)
      val stored = s.storedFields()
      queries.toVector.map: q =>
        (s.count(q), s.search(q, 10).scoreDocs.toVector.map(sd => stored.document(sd.doc).get("id")))
    /** Blocks loaded from Aspen: memory misses not served by the disk tier */
    def aspenLoads(c: BlockCache): Long = c.stats.misses - c.diskStats.hits
    val path = os.temp.dir()
    for
      index <- newIndex()
      res <- blockingly:
        val w = open(index, opts)
        try
          val writer = new IndexWriter(w, config())
          try
            val rnd = new scala.util.Random(42)
            for i <- 0 until 3000 do
              val d = doc(s"doc-$i", "doc")
              d.add(new TextField("body", Seq.fill(20)(vocabulary(rnd.nextInt(vocabulary.size))).mkString(" "),
                Field.Store.YES))
              writer.addDocument(d)
            writer.commit()
          finally writer.close()
          val indexBytes = w.listAll().map(w.fileLength).sum

          def run(cache: BlockCache, settle: Boolean): Vector[(Int, Vector[String])] =
            val rd = open(index, opts.copy(blockCache = cache))
            try
              val r = DirectoryReader.open(rd)
              try
                val found = search(r)
                if settle then
                  // Disk writes are in the background: wait until they stop
                  eventually:
                    val before = cache.diskStats.bytes
                    Thread.sleep(200)
                    before should be > 0L
                    cache.diskStats.bytes should be (before)
                found
              finally r.close()
            finally rd.close()

          val first = BlockCache(memoryBytes, Some(DiskCacheOptions(path, 64L << 20)), slotSize = 512)
          val (before, loadsBefore) =
            try (run(first, settle = true), aspenLoads(first))
            finally first.close()
          val second = BlockCache(memoryBytes, Some(DiskCacheOptions(path, 64L << 20)), slotSize = 512)
          try
            val after = run(second, settle = false)
            (indexBytes > 4L * memoryBytes, before.exists(_._1 > 0), after == before, second.diskStats.hits > 0,
              aspenLoads(second) < loadsBefore)
          finally second.close()
        finally w.close()
    yield res should be ((true, true, true, true, true))
