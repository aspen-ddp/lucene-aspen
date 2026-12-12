package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.DataObjectPointer
import io.github.aspen_ddp.lucene.{AspenIndex, DirectoryOptions, LuceneAspenSuite, WriterFenced}

import java.nio.file.{FileAlreadyExistsException, NoSuchFileException}
import scala.concurrent.Future
import scala.concurrent.duration.*

class FileTableSuite extends LuceneAspenSuite:
  private val opts = DirectoryOptions(ioTimeout = 10.seconds, holder = "test")

  private def table(index: AspenIndex): FileTable = new FileTable(index, opts)

  private def newChunk(index: AspenIndex): Future[DataObjectPointer] =
    for
      alloc <- index.contentAllocator
      ptr <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test fixture: a replayed allocation is an unreferenced object in a throwaway system")
        alloc.allocateDataObject(DataBuffer(Array[Byte](1, 2, 3)))
    yield ptr

  private def addChunk(index: AspenIndex, t: FileTable, name: String, length: Long): Future[DataObjectPointer] =
    for
      e <- t.lookup(name, client).map(_.get)
      chunk <- newChunk(index)
      _ <- client.transact: tx =>
        given Transaction = tx
        t.prepareAddChunk(name, e.copy(length = length), chunk, None)
    yield chunk

  atest("create then lookup returns a Writing entry; an existing name fails"):
    for
      index <- newIndex()
      t = table(index)
      e <- t.create("a.cfs", None)
      found <- t.lookup("a.cfs", client)
      missing <- t.lookup("b.cfs", client)
      dup <- t.create("a.cfs", None).failed
    yield
      found should be (Some(e))
      missing should be (None)
      e.state should be (FileState.Writing)
      e.length should be (0L)
      e.chunkCount should be (0)
      e.chunkSize should be (index.config.chunkSize)
      dup.isInstanceOf[FileAlreadyExistsException] should be (true)

  atest("created entries each have their own readers object"):
    for
      index <- newIndex()
      t = table(index)
      a <- t.create("a", None)
      b <- t.create("b", None)
      _ <- client.read(a.readers)
    yield
      a.readers should not be b.readers
      a.fileId should not be b.fileId

  atest("three chunks are returned in order, and a count mismatch fails"):
    for
      index <- newIndex()
      t = table(index)
      e <- t.create("a", None)
      c0 <- addChunk(index, t, "a", 10)
      c1 <- addChunk(index, t, "a", 20)
      c2 <- addChunk(index, t, "a", 30)
      cur <- t.lookup("a", client).map(_.get)
      ptrs <- t.chunkPointers(cur, client)
      bad <- t.chunkPointers(cur.copy(chunkCount = 4), client).failed
    yield
      cur.chunkCount should be (3)
      cur.length should be (30L)
      cur.fileId should be (e.fileId)
      ptrs should be (Vector(c0, c1, c2))
      bad.isInstanceOf[java.io.IOException] should be (true)

  atest("a stale entry in prepareAddChunk aborts the caller's transaction"):
    for
      index <- newIndex()
      t = table(index)
      e <- t.create("a", None)
      _ <- addChunk(index, t, "a", 10)
      chunk <- newChunk(index)
      failed <- client.transact: tx =>
        given Transaction = tx
        t.prepareAddChunk("a", e, chunk, None)
      .failed
    yield failed.isInstanceOf[java.io.IOException] should be (true)

  atest("complete sets the state and length"):
    for
      index <- newIndex()
      t = table(index)
      a <- t.create("a", None)
      _ <- addChunk(index, t, "a", 10)
      _ <- t.complete("a", a.fileId, 10, None)
      _ <- t.complete("a", a.fileId, 10, None)
      e <- t.lookup("a", client).map(_.get)
      missing <- t.complete("zz", a.fileId, 1, None).failed
      other <- t.complete("a", java.util.UUID.randomUUID(), 10, None).failed
    yield
      other.isInstanceOf[NoSuchFileException] should be (true)
      e.state should be (FileState.Complete)
      e.length should be (10L)
      missing.isInstanceOf[NoSuchFileException] should be (true)

  atest("list returns all entries"):
    for
      index <- newIndex()
      t = table(index)
      a <- t.create("a", None)
      b <- t.create("b", None)
      c <- t.create("c", None)
      all <- t.list()
    yield all.toMap should be (Map("a" -> a, "b" -> b, "c" -> c))

  atest("rename moves the entry keeping its id; onto an existing name or from a missing one fails"):
    for
      index <- newIndex()
      t = table(index)
      a <- t.create("a", None)
      _ <- t.create("b", None)
      _ <- t.rename("a", "z", None)
      moved <- t.lookup("z", client)
      gone <- t.lookup("a", client)
      onto <- t.rename("z", "b", None).failed
      none <- t.rename("nope", "q", None).failed
    yield
      moved should be (Some(a))
      gone should be (None)
      onto.isInstanceOf[FileAlreadyExistsException] should be (true)
      none.isInstanceOf[NoSuchFileException] should be (true)

  atest("delete moves the entry into the pending tree as Pending; a missing name fails"):
    for
      index <- newIndex()
      t = table(index)
      a <- t.create("a", None)
      deletedId <- t.delete("a", None)
      gone <- t.lookup("a", client)
      pend = scala.collection.mutable.ArrayBuffer.empty[PendingEntry]
      _ <- index.pending.foreach: (_, _, vs) =>
        pend += PendingEntry.fromArray(vs.value.bytes)
        Future.unit
      none <- t.delete("a", None).failed
    yield
      deletedId should be (a.fileId)
      gone should be (None)
      pend.toList should be (List(PendingEntry(a, ReclaimPhase.Pending)))
      none.isInstanceOf[NoSuchFileException] should be (true)

  atest("a fenced holder cannot mutate"):
    for
      index <- newIndex()
      t = table(index)
      lm = new LeaseManager(index, opts)
      _ <- lm.start()
      h <- Fence.obtain(index, "write.lock", lm, opts)
      a <- t.create("a", Some(h))
      lm2 = new LeaseManager(index, opts)
      _ <- lm2.start()
      _ <- new AspenLock(h, index, lm, opts) match
        case l => blockingly(l.close())
      _ <- Fence.obtain(index, "write.lock", lm2, opts)
      start = System.nanoTime()
      failed <- new FileTable(index, opts.copy(ioTimeout = 60.seconds)).create("b", Some(h)).failed
      elapsed = (System.nanoTime() - start).nanos
      failedDelete <- t.delete("a", Some(h)).failed
      failedRename <- t.rename("a", "c", Some(h)).failed
      failedComplete <- t.complete("a", a.fileId, 1, Some(h)).failed
      b <- t.lookup("b", client)
      _ <- lm.stop()
      _ <- lm2.stop()
    yield
      failed.isInstanceOf[WriterFenced] should be (true)
      failedDelete.isInstanceOf[WriterFenced] should be (true)
      failedRename.isInstanceOf[WriterFenced] should be (true)
      failedComplete.isInstanceOf[WriterFenced] should be (true)
      (elapsed < 10.seconds) should be (true)
      b should be (None)

  atest("a holder whose fence was freed (a forced index delete) is fenced at once"):
    for
      index <- newIndex()
      lm = new LeaseManager(index, opts)
      _ <- lm.start()
      h <- Fence.obtain(index, "write.lock", lm, opts)
      meta <- client.readMetadata(h.pointer)
      _ <- client.transact: tx =>
        tx.setRefcount(h.pointer, meta.refcount, meta.refcount.update(0))
        Future.unit
      start = System.nanoTime()
      failed <- new FileTable(index, opts.copy(ioTimeout = 60.seconds)).create("b", Some(h)).failed
      elapsed = (System.nanoTime() - start).nanos
      _ <- lm.stop()
    yield
      failed.isInstanceOf[WriterFenced] should be (true)
      (elapsed < 10.seconds) should be (true)

  // ---- Commits of unknown outcome: each operation recognises its own committed attempt ----

  private def tclient = net.client.asInstanceOf[io.github.aspen_ddp.aspen.TestNetwork.TClient]

  /** Runs `f` with its first transaction committing but reported unknown, and `between` run once before the retry */
  private def reportedUnknown[T](between: () => Future[Unit] = () => Future.unit)(f: => Future[T]): Future[T] =
    val done = new java.util.concurrent.atomic.AtomicBoolean(false)
    tclient.beforeRetry = _ => if done.compareAndSet(false, true) then between() else Future.unit
    net.reportCommitAsUnknown(_ => true)
    f.transform: r =>
      tclient.beforeRetry = _ => Future.unit
      r

  atest("create, rename, complete and delete each recognise their own commit reported unknown"):
    for
      index <- newIndex()
      t = table(index)
      a <- reportedUnknown()(t.create("a", None))
      found <- t.lookup("a", client)
      _ <- reportedUnknown()(t.rename("a", "b", None))
      moved <- t.lookup("b", client)
      _ <- reportedUnknown()(t.complete("b", a.fileId, 0, None))
      completed <- t.lookup("b", client)
      deletedId <- reportedUnknown()(t.delete("b", None))
      deleted <- t.lookup("b", client)
    yield
      net.pendingUnknownCommits should be (0)
      found should be (Some(a))
      moved should be (Some(a))
      completed.map(_.state) should be (Some(FileState.Complete))
      deletedId should be (a.fileId)
      deleted should be (None)

  atest("a delete reported unknown succeeds even if the file was reclaimed before its retry"):
    for
      index <- newIndex()
      t = table(index)
      lm = new LeaseManager(index, opts)
      _ <- lm.start()
      h <- Fence.obtain(index, "write.lock", lm, opts)
      reclaimer = new Reclaimer(index, h, opts)
      a <- t.create("a", None)
      _ <- t.complete("a", a.fileId, 0, None)
      deletedId <- reportedUnknown(() => reclaimer.runOnce().map(r => assert(r.filesFreed == 1)))(t.delete("a", None))
      gone <- t.lookup("a", client)
      _ <- lm.stop()
    yield
      net.pendingUnknownCommits should be (0)
      deletedId should be (a.fileId)
      gone should be (None)

