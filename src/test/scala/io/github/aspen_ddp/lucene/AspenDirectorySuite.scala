package io.github.aspen_ddp.lucene

import org.apache.lucene.document.{Document, Field, StringField}
import org.apache.lucene.index.{DirectoryReader, IndexWriter, IndexWriterConfig, Term}
import org.apache.lucene.search.{IndexSearcher, TermQuery}
import org.apache.lucene.store.{AlreadyClosedException, IOContext, LockObtainFailedException}

import io.github.aspen_ddp.lucene.impl.{Blocking, FileState, FileTable}

import scala.concurrent.duration.*

class AspenDirectorySuite extends LuceneAspenSuite:
  private val opts = DirectoryOptions(ioTimeout = 20.seconds, holder = "test")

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
