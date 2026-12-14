package io.github.aspen_ddp.lucene

import org.apache.lucene.document.{Document, Field, StringField}
import org.apache.lucene.index.{DirectoryReader, IndexWriter, IndexWriterConfig, Term}
import org.apache.lucene.search.{IndexSearcher, TermQuery}
import org.apache.lucene.store.{AlreadyClosedException, IOContext, LockObtainFailedException}

import io.github.aspen_ddp.lucene.impl.{Blocking, FileState, FileTable, NrtCheckpoint}

import scala.concurrent.duration.*

class AspenDirectorySuite extends LuceneAspenSuite:
  private val opts = DirectoryOptions(ioTimeout = 20.seconds, reclaimGrace = Duration.Zero, holder = "test")

  private def doc(id: Int, kind: String): Document =
    val d = new Document()
    d.add(new StringField("id", id.toString, Field.Store.YES))
    d.add(new StringField("kind", kind, Field.Store.NO))
    d

  private def count(r: DirectoryReader, kind: String): Int =
    new IndexSearcher(r).count(new TermQuery(new Term("kind", kind)))

  atest("IndexWriter adds, commits; DirectoryReader searches"):
    for
      index <- newIndex()
      n <- blockingly:
        val dir = AspenDirectory.open(index, opts)(using executionContext)
        try
          val w = new IndexWriter(dir, new IndexWriterConfig())
          (0 until 100).foreach(i => w.addDocument(doc(i, if i % 4 == 0 then "a" else "b")))
          w.commit()
          w.close()
          val r = DirectoryReader.open(dir)
          try (count(r, "a"), count(r, "b"), r.numDocs())
          finally r.close()
        finally dir.close()
    yield n should be ((25, 75, 100))

  atest("a second directory instance sees the commit after openIfChanged"):
    for
      index <- newIndex()
      res <- blockingly:
        val d1 = AspenDirectory.open(index, opts)(using executionContext)
        val d2 = AspenDirectory.open(index, opts)(using executionContext)
        try
          val w = new IndexWriter(d1, new IndexWriterConfig())
          w.addDocument(doc(1, "a"))
          w.commit()
          val r = DirectoryReader.open(d2)
          val before = r.numDocs()
          w.addDocument(doc(2, "a"))
          w.commit()
          val r2 = DirectoryReader.openIfChanged(r)
          val after = r2.numDocs()
          r.close(); r2.close(); w.close()
          (before, after)
        finally
          d1.close(); d2.close()
    yield res should be ((1, 2))

  atest("listAll is sorted and excludes deleted files"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = AspenDirectory.open(index, opts)(using executionContext)
        try
          Seq("c", "a", "b").foreach: n =>
            val o = dir.createOutput(n, IOContext.DEFAULT)
            o.getName should be (n) // Lucene deletes temp files by their output's name
            o.close()
          dir.deleteFile("b")
          (dir.listAll().toSeq, dir.fileLength("a"))
        finally dir.close()
    yield res should be ((Seq("a", "c"), 0L))

  atest("lookupEntries returns Complete entries and fails NoSuchFileException for a missing name"):
    for
      index <- newIndex()
      _ <- blockingly:
        val dir = AspenDirectory.open(index, opts)(using executionContext)
        try
          Seq("a", "b").foreach(n => dir.createOutput(n, IOContext.DEFAULT).close())
          val entries = dir.lookupEntries(Seq("a", "b"))
          entries.keySet should be (Set("a", "b"))
          entries.values.foreach(_.state should be (FileState.Complete))
          intercept[java.nio.file.NoSuchFileException](dir.lookupEntries(Seq("a", "missing"))).getMessage should be ("missing")
        finally dir.close()
    yield succeed

  atest("openEntry reads a deleted file by its entry until it is reclaimed"):
    for
      index <- newIndex()
      _ <- blockingly:
        val dir = AspenDirectory.open(index, opts)(using executionContext)
        try
          val out = dir.createOutput("a", IOContext.DEFAULT)
          out.writeBytes(Array[Byte](5, 6, 7), 0, 3)
          out.close()
          val entry = dir.lookupEntries(Seq("a"))("a")
          dir.deleteFile("a")
          val in = dir.openEntry("a", entry, IOContext.DEFAULT)
          try
            in.length() should be (3L)
            (in.readByte(), in.readByte(), in.readByte()) should be ((5.toByte, 6.toByte, 7.toByte))
          finally in.close()
        finally dir.close()
    yield succeed

  atest("newestCommitGeneration is -1 on an empty index and N after a commit"):
    for
      index <- newIndex()
      _ <- blockingly:
        val dir = AspenDirectory.open(index, opts)(using executionContext)
        try
          dir.newestCommitGeneration() should be (-1L)
          dir.shownCommitGeneration should be (None)
          val w = new IndexWriter(dir, new IndexWriterConfig())
          w.addDocument(doc(1, "a"))
          w.commit()
          dir.newestCommitGeneration() should be (1L)
          w.addDocument(doc(2, "a"))
          w.commit()
          dir.newestCommitGeneration() should be (2L)
          w.close()
        finally dir.close()
    yield succeed

  atest("publishCheckpoint without write.lock fails IllegalStateException"):
    for
      index <- newIndex()
      _ <- blockingly:
        val dir = AspenDirectory.open(index, opts)(using executionContext)
        try
          intercept[IllegalStateException](dir.writerEpoch)
          intercept[IllegalStateException](dir.publishCheckpoint(NrtCheckpoint(1L, 1L, 0L, 0L, Array[Byte](1), Vector.empty)))
          dir.readCheckpoint() should be (None)
        finally dir.close()
    yield succeed

  atest("use after close throws AlreadyClosedException"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = AspenDirectory.open(index, opts)(using executionContext)
        dir.close()
        dir.close()
        intercept[AlreadyClosedException](dir.listAll())
        intercept[AlreadyClosedException](dir.obtainLock("write.lock"))
        dir.toString
    yield res should include (index.name)

  atest("obtainLock(write.lock) twice from two instances fails LockObtainFailedException"):
    for
      index <- newIndex()
      _ <- blockingly:
        val d1 = AspenDirectory.open(index, opts)(using executionContext)
        val d2 = AspenDirectory.open(index, opts)(using executionContext)
        try
          val l = d1.obtainLock("write.lock")
          intercept[LockObtainFailedException](d2.obtainLock("write.lock"))
          l.close()
          d2.obtainLock("write.lock").close()
        finally
          d1.close(); d2.close()
    yield succeed

  private val lockOpts = opts.copy(leaseRenewInterval = 50.millis, leaseExpiry = 500.millis)

  atest("obtainLock with lockWait takes write.lock once a crashed holder's lease expires"):
    for
      index <- newIndex()
      _ <- blockingly:
        val a = AspenDirectory.open(index, lockOpts)(using executionContext)
        val b = AspenDirectory.open(index, lockOpts.copy(lockWait = 2.seconds))(using executionContext)
        try
          a.obtainLock("write.lock")
          a.stopLeaseRenewal()
          val start = System.nanoTime()
          b.obtainLock("write.lock").close()
          val elapsed = (System.nanoTime() - start).nanos
          elapsed should be >= 400.millis
        finally
          a.close(); b.close()
    yield succeed

  atest("obtainLock with lockWait fails after lockWait while the holder renews"):
    for
      index <- newIndex()
      _ <- blockingly:
        val a = AspenDirectory.open(index, lockOpts)(using executionContext)
        val b = AspenDirectory.open(index, lockOpts.copy(lockWait = 300.millis))(using executionContext)
        try
          val l = a.obtainLock("write.lock")
          val start = System.nanoTime()
          intercept[LockObtainFailedException](b.obtainLock("write.lock"))
          val elapsed = (System.nanoTime() - start).nanos
          elapsed should be >= 300.millis
          elapsed should be < 3.seconds
          l.close()
        finally
          a.close(); b.close()
    yield succeed

  atest("obtainLock with zero lockWait still fails at once"):
    for
      index <- newIndex()
      _ <- blockingly:
        val a = AspenDirectory.open(index, lockOpts)(using executionContext)
        val b = AspenDirectory.open(index, lockOpts)(using executionContext)
        try
          val l = a.obtainLock("write.lock")
          val start = System.nanoTime()
          intercept[LockObtainFailedException](b.obtainLock("write.lock"))
          ((System.nanoTime() - start).nanos) should be < lockOpts.leaseExpiry
          l.close()
        finally
          a.close(); b.close()
    yield succeed

  atest("obtainLock with lockWait does not wait on a lock this directory holds"):
    for
      index <- newIndex()
      _ <- blockingly:
        val a = AspenDirectory.open(index, lockOpts.copy(lockWait = 5.seconds))(using executionContext)
        try
          val l = a.obtainLock("write.lock")
          val start = System.nanoTime()
          intercept[LockObtainFailedException](a.obtainLock("write.lock"))
          ((System.nanoTime() - start).nanos) should be < 2.seconds
          l.close()
        finally a.close()
    yield succeed

  private def causes(e: Throwable): List[Throwable] =
    Iterator.iterate(e)(_.getCause).takeWhile(_ != null).take(20).toList

  private def isFenced(f: => Any): Boolean =
    scala.util.Try(f).failed.toOption.exists(causes(_).exists(_.isInstanceOf[WriterFenced]))

  atest("a higher lock token takes write.lock from a live writer at once, and the old writer is fenced"):
    for
      index <- newIndex()
      res <- blockingly:
        val a = AspenDirectory.open(index, lockOpts)(using executionContext)
        val b = AspenDirectory.open(index, lockOpts.copy(lockWait = 10.seconds))(using executionContext)
        a.setLockToken(1)
        b.setLockToken(2)
        try
          // Keeps the lock the writer takes, to check its ensureValid
          var writerLock: Option[org.apache.lucene.store.Lock] = None
          val viaA = new org.apache.lucene.store.FilterDirectory(a):
            override def obtainLock(name: String): org.apache.lucene.store.Lock =
              val l = super.obtainLock(name)
              writerLock = Some(l)
              l
          val writer = new IndexWriter(viaA, new IndexWriterConfig())
          try
            writer.addDocument(doc(1, "a"))
            writer.commit()
            val log = new AspenLog(a, "tlog", "h")
            val publisher = new AspenNrtPublisher(writer, a)
            try
              // Added before the takeover: Lucene validates the lock as soon as a document opens a new file
              writer.addDocument(doc(2, "a"))
              val start = System.nanoTime()
              val taken = b.obtainLock("write.lock")
              val elapsed = (System.nanoTime() - start).nanos
              try
                elapsed should be < 5.seconds
                // The commit goes last: a fenced commit closes the writer and releases its lock
                (isFenced(writerLock.get.ensureValid()),
                 isFenced(Blocking.await(log.append(Array[Byte](1)), 20.seconds, "append")),
                 isFenced(publisher.maybeRefreshBlocking()),
                 isFenced(writer.commit()))
              finally taken.close()
            finally scala.util.Try(publisher.close())
          finally scala.util.Try(writer.rollback())
        finally
          a.close(); b.close()
    yield res should be ((true, true, true, true))

  atest("a lower lock token is refused at once despite lockWait"):
    for
      index <- newIndex()
      _ <- blockingly:
        val a = AspenDirectory.open(index, lockOpts)(using executionContext)
        val b = AspenDirectory.open(index, lockOpts.copy(lockWait = 10.seconds))(using executionContext)
        a.setLockToken(2)
        b.setLockToken(1)
        try
          val l = a.obtainLock("write.lock")
          val start = System.nanoTime()
          intercept[LockSuperseded](b.obtainLock("write.lock"))
          ((System.nanoTime() - start).nanos) should be < 5.seconds
          l.close()
        finally
          a.close(); b.close()
    yield succeed

  atest("a token raised between locks is used by the next obtainLock"):
    for
      index <- newIndex()
      _ <- blockingly:
        val a = AspenDirectory.open(index, lockOpts)(using executionContext)
        val b = AspenDirectory.open(index, lockOpts.copy(lockWait = 10.seconds))(using executionContext)
        a.setLockToken(1)
        b.setLockToken(1)
        try
          b.obtainLock("write.lock").close()
          val held = a.obtainLock("write.lock")
          try
            Thread.sleep(2 * lockOpts.leaseRenewInterval.toMillis)
            b.setLockToken(2)
            val start = System.nanoTime()
            b.obtainLock("write.lock").close()
            ((System.nanoTime() - start).nanos) should be < 5.seconds
          finally scala.util.Try(held.close())
        finally
          a.close(); b.close()
    yield succeed

  atest("setLockToken refuses a negative or decreasing token"):
    for
      index <- newIndex()
      _ <- blockingly:
        val d = AspenDirectory.open(index, opts)(using executionContext)
        try
          d.lockToken should be (0L)
          intercept[IllegalArgumentException](d.setLockToken(-1))
          d.setLockToken(3)
          intercept[IllegalArgumentException](d.setLockToken(2))
          d.setLockToken(3)
          d.lockToken should be (3L)
        finally d.close()
    yield succeed

  atest("after a takeover by token, files the old writer's readers hold are not reclaimed while its lease lives"):
    for
      index <- newIndex()
      res <- blockingly:
        // a has a cache of its own, with no room, so its reads reach the Aspen chunks the reclaimer would free
        val a = AspenDirectory.open(index, opts.copy(blockCache = new BlockCache(0)))(using executionContext)
        val b = AspenDirectory.open(index, opts.copy(reclaimInterval = 1.hour))(using executionContext)
        a.setLockToken(1)
        b.setLockToken(2)
        val w = new IndexWriter(a, new IndexWriterConfig())
        try
          (0 until 20).foreach(i => w.addDocument(doc(i, "a")))
          w.commit()
          val reader = DirectoryReader.open(a)
          try
            // `a` still holds write.lock; b's writer takes it by token, which leaves a's lease and so its reader's
            // files
            val wb = new IndexWriter(b, new IndexWriterConfig())
            val (held, readable) =
              try
                wb.deleteAll()
                wb.commit()
                // A pass known to run after the commit
                val report = b.reclaimNow()
                val stored = reader.storedFields()
                (report, (0 until reader.maxDoc()).map(i => stored.document(i).get("id")).toSet.size)
              finally scala.util.Try(wb.rollback())
            // Control: the same pass frees the files it pinned once a's lease is gone
            reader.close()
            scala.util.Try(w.rollback())
            a.close()
            val b2 = AspenDirectory.open(index, opts)(using executionContext)
            b2.setLockToken(2)
            val lock = b2.obtainLock("write.lock")
            val freed = try b2.reclaimNow() finally lock.close()
            b2.close()
            (held.filesPinned > 0, readable, freed.filesFreed >= held.filesPinned, freed.filesPinned)
          finally scala.util.Try(reader.close())
        finally
          scala.util.Try(w.rollback())
          a.close(); b.close()
    yield res should be ((true, 20, true, 0))

  atest("a second obtainLock(write.lock) on the same instance fails LockObtainFailedException"):
    for
      index <- newIndex()
      _ <- blockingly:
        val d = AspenDirectory.open(index, opts)(using executionContext)
        try
          val l = d.obtainLock("write.lock")
          intercept[LockObtainFailedException](d.obtainLock("write.lock"))
          l.close()
        finally d.close()
    yield succeed

  atest("closing the lock, then the directory, closes the lock once and leaves a later owner alone"):
    for
      index <- newIndex()
      _ <- blockingly:
        val d1 = AspenDirectory.open(index, opts)(using executionContext)
        val d2 = AspenDirectory.open(index, opts)(using executionContext)
        try
          d1.obtainLock("write.lock").close()
          val l2 = d2.obtainLock("write.lock")
          d1.close()
          l2.ensureValid()
          l2.close()
          // In one directory: closing an old lock again must not free the name from the newer lock of it
          val first = d2.obtainLock("write.lock")
          first.close()
          val second = d2.obtainLock("write.lock")
          first.close()
          intercept[LockObtainFailedException](d2.obtainLock("write.lock"))
          second.ensureValid()
          second.close()
        finally
          d1.close(); d2.close()
    yield succeed

  atest("holding write.lock reclaims deleted files: once on obtain, then every reclaimInterval, until the lock closes"):
    val o = opts.copy(reclaimInterval = 200.millis)
    val reader = client.withReadTimeout(5.seconds)
    def readersOf(dir: AspenDirectory, name: String) =
      Blocking.await(new FileTable(dir.index, o)(using executionContext).lookup(name, reader), 10.seconds, "lookup").get.readers
    def freedWithin(p: io.github.aspen_ddp.aspen.common.objects.ObjectPointer, d: FiniteDuration): Boolean =
      val deadline = d.fromNow
      def gone = try { Blocking.await(reader.readMetadata(p), 10.seconds, "read"); false }
                 catch case e: java.io.IOException => e.getCause match
                   case i: io.github.aspen_ddp.aspen.client.InvalidObject => i.provesDeletion
                   case _ => throw e
      var g = gone
      while !g && !deadline.isOverdue() do
        Thread.sleep(50)
        g = gone
      g
    for
      index <- newIndex()
      res <- blockingly:
        // Only the pass made on obtain can free "before" within the test: the next one is an hour later
        val first = AspenDirectory.open(index, o.copy(reclaimInterval = 1.hour))(using executionContext)
        val onObtain =
          try
            first.createOutput("before", IOContext.DEFAULT).close()
            val before = readersOf(first, "before")
            first.deleteFile("before")
            val lock = first.obtainLock("write.lock")
            try freedWithin(before, 5.seconds)
            finally lock.close()
          finally first.close()
        val dir = AspenDirectory.open(index, o)(using executionContext)
        try
          Seq("during", "after").foreach(n => dir.createOutput(n, IOContext.DEFAULT).close())
          val readers = Seq("during", "after").map(n => n -> readersOf(dir, n)).toMap
          val lock = dir.obtainLock("write.lock")
          dir.deleteFile("during")
          val periodic = freedWithin(readers("during"), 5.seconds)
          lock.close()
          Thread.sleep(300)
          dir.deleteFile("after")
          val afterClose = freedWithin(readers("after"), 1.second)
          (onObtain, periodic, afterClose)
        finally dir.close()
    yield res should be ((true, true, false))

  atest("an output created under write.lock cannot complete its file once the lock is closed"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = AspenDirectory.open(index, opts)(using executionContext)
        try
          val lock = dir.obtainLock("write.lock")
          val out = dir.createOutput("x", IOContext.DEFAULT)
          out.writeInt(7)
          lock.close()
          val e = intercept[java.io.IOException](out.close())
          val entry = Blocking.await(new FileTable(index, opts)(using executionContext).lookup("x", client),
            10.seconds, "lookup").get
          (e.getClass.getSimpleName, entry.state)
        finally dir.close()
    yield res should be (("WriterFenced", FileState.Writing))

  atest("a lock whose release failed is obtained again by the same directory, and the old lock is invalid"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = AspenDirectory.open(index, opts)(using executionContext)
        try
          Seq("write.lock", "other.lock").map: name =>
            val old = dir.obtainLock(name)
            dir.beforeLockRelease = () => throw new java.io.IOException("injected release failure")
            try intercept[java.io.IOException](old.close())
            finally dir.beforeLockRelease = () => ()
            val again = dir.obtainLock(name)
            val stale = intercept[Exception](old.ensureValid())
            again.ensureValid()
            intercept[LockObtainFailedException](dir.obtainLock(name))
            again.close()
            stale.isInstanceOf[AlreadyClosedException]
        finally dir.close()
    yield res should be (Seq(true, true))

  atest("createTempOutput takes the next name when one is taken"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = AspenDirectory.open(index, opts)(using executionContext)
        try
          def tempName(n: Long) = org.apache.lucene.index.IndexFileNames.segmentFileName("p",
            "s_" + java.lang.Long.toString(n, Character.MAX_RADIX), "tmp")
          dir.createOutput(tempName(5), IOContext.DEFAULT).close()
          dir.tempCounter.set(5)
          val out = dir.createTempOutput("p", "s", IOContext.DEFAULT)
          out.close()
          (out.getName, tempName(6))
        finally dir.close()
    yield res._1 should be (res._2)

  atest("fileLength and deleteFile of a missing file throw NoSuchFileException"):
    for
      index <- newIndex()
      messages <- blockingly:
        val dir = AspenDirectory.open(index, opts)(using executionContext)
        try
          Seq(intercept[java.nio.file.NoSuchFileException](dir.fileLength("nope")),
            intercept[java.nio.file.NoSuchFileException](dir.deleteFile("nope"))).map(_.getMessage)
        finally dir.close()
    yield messages should be (Seq("nope", "nope"))

  atest("rename moves a file; a missing source and an existing destination fail"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = AspenDirectory.open(index, opts)(using executionContext)
        try
          val out = dir.createOutput("a", IOContext.DEFAULT)
          out.writeInt(42)
          out.close()
          dir.createOutput("taken", IOContext.DEFAULT).close()
          dir.rename("a", "b")
          val in = dir.openInput("b", IOContext.DEFAULT)
          val value = try in.readInt() finally in.close()
          intercept[java.nio.file.NoSuchFileException](dir.rename("a", "c"))
          intercept[java.nio.file.FileAlreadyExistsException](dir.rename("b", "taken"))
          (dir.listAll().toSeq, value)
        finally dir.close()
    yield res should be ((Seq("b", "taken"), 42))

  atest("a close racing obtainLock releases the lock, and obtainLock throws AlreadyClosedException"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = AspenDirectory.open(index, opts)(using executionContext)
        val other = AspenDirectory.open(index, opts)(using executionContext)
        try
          // The directory closes after the fence was taken and before the lock was recorded, so close() misses it
          dir.afterLockObtained = () => dir.close()
          intercept[AlreadyClosedException](dir.obtainLock("write.lock"))
          // Released: another directory takes it at once, without waiting for the lease to expire
          other.obtainLock("write.lock").close()
          true
        finally
          dir.close(); other.close()
    yield res should be (true)

