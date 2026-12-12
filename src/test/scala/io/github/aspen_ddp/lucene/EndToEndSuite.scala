package io.github.aspen_ddp.lucene

import io.github.aspen_ddp.aspen.client.InvalidObject
import io.github.aspen_ddp.aspen.common.objects.ObjectPointer
import io.github.aspen_ddp.lucene.impl.{Blocking, FileEntry, FileTable, Keys, PendingEntry}
import org.apache.lucene.document.{Document, Field, StringField}
import org.apache.lucene.index.{DirectoryReader, IndexWriter, IndexWriterConfig, LogDocMergePolicy, SerialMergeScheduler, Term}
import org.apache.lucene.search.{IndexSearcher, MatchAllDocsQuery, TermQuery}
import org.apache.lucene.store.{AlreadyClosedException, IOContext, LockObtainFailedException}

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
      val deadline = 40.seconds.fromNow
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
          Blocking.await(Future.sequence(reading)(using implicitly, ExecutionContext.global), 50.seconds, "readers")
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
        val deadline = 40.seconds.fromNow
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
          else
            val next = DirectoryReader.openIfChanged(r)
            if next == null then Thread.sleep(10)
            else
              r.close()
              r = next
              seen += count(r, "doc") -> r.numDocs()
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
          val seen = Blocking.await(Future.sequence(reading)(using implicitly, global), 50.seconds, "readers")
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
