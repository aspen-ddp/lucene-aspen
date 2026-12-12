package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.aspen.client.InvalidObject
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.objects.{Insert, ObjectPointer}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import io.github.aspen_ddp.lucene.{AspenIndex, BlockCache, DirectoryOptions, LeaseLost, LuceneAspenSuite, WriterFenced}
import org.apache.lucene.store.IOContext

import java.io.IOException
import java.nio.file.NoSuchFileException
import java.util.UUID
import scala.concurrent.{Await, Future, Promise}
import scala.concurrent.duration.*
import scala.util.Random

class ReclaimerSuite extends LuceneAspenSuite:
  private val opts = DirectoryOptions(leaseRenewInterval = 100.millis, leaseExpiry = 1.second, ioTimeout = 10.seconds,
    writeBufferSize = 1024, blockSize = 512, reclaimGrace = Duration.Zero, holder = "test")

  private def randomBytes(n: Int): Array[Byte] =
    val b = new Array[Byte](n)
    new Random(n).nextBytes(b)
    b

  private case class Setup(index: AspenIndex, table: FileTable, writer: LeaseManager, fence: FenceHolder,
                           reclaimer: Reclaimer):
    def stop(): Future[Unit] = writer.stop()

  /** An index whose writer instance holds `write.lock`, and a reclaimer under its fence */
  private def setup(o: DirectoryOptions = opts): Future[Setup] =
    for
      index <- newIndex()
      writer = new LeaseManager(index, o)
      _ <- writer.start()
      fence <- Fence.obtain(index, "write.lock", writer, o)
    yield Setup(index, new FileTable(index, o), writer, fence, new Reclaimer(index, fence, o))

  /** Writes `n` bytes (chunk 4096) as file `name` and returns its entry */
  private def write(s: Setup, name: String, n: Int): Future[FileEntry] =
    val bytes = randomBytes(n)
    for
      e <- s.table.create(name, None)
      _ <- blockingly:
        val out = new AspenIndexOutput(name, e, s.table, s.index, None, opts)(using executionContext)
        out.writeBytes(bytes, 0, bytes.length)
        out.close()
      entry <- s.table.lookup(name, client).map(_.get)
    yield entry

  private def gone(p: ObjectPointer): Future[Boolean] =
    client.readMetadata(p).transform(r => scala.util.Success(r.failed.toOption.exists:
      case i: InvalidObject => i.provesDeletion
      case _ => false))

  private def pending(index: AspenIndex): Future[List[PendingEntry]] =
    val found = scala.collection.mutable.ListBuffer.empty[PendingEntry]
    index.pending.foreach: (_, _, vs) =>
      found.synchronized(found += PendingEntry.fromArray(vs.value.bytes))
      Future.unit
    .map(_ => found.synchronized(found.toList))

  private def chunkKeys(index: AspenIndex, fileId: UUID): Future[Int] =
    val (lo, hi) = Keys.chunkRange(fileId)
    var n = 0
    index.chunks.foreachInRange(lo, hi, (_, _, _) => { synchronized(n += 1); Future.unit }).map(_ => synchronized(n))

  private def open(s: Setup, lm: LeaseManager, name: String, o: DirectoryOptions = opts): Future[AspenIndexInput] =
    blockingly(AspenIndexInput.open(name, s.index, s.table, lm, o.copy(blockCache = new BlockCache(1L << 24)),
      IOContext.DEFAULT)(using executionContext))

  private def started(index: AspenIndex, o: DirectoryOptions): Future[LeaseManager] =
    val lm = new LeaseManager(index, o)
    lm.start().map(_ => lm)

  /** A reader instance that never renews: its lease expires after `leaseExpiry` and it then counts itself lost */
  private def unrenewed(index: AspenIndex): Future[LeaseManager] =
    started(index, opts).map: lm =>
      lm.stopRenewing()
      lm

  atest("staleRegistration: no lease, expired lease and below-floor keys are stale; a live open key is not"):
    val now = HLCTimestamp.now
    val live = UUID.randomUUID()
    val expired = UUID.randomUUID()
    val leases = Map(
      live -> LeaseState(live, "h", now, openFloor = 5, leaseExpiry = 30.seconds),
      expired -> LeaseState(expired, "h", HLCTimestamp(now.asLong - (60000L << 16)), openFloor = 0, leaseExpiry = 30.seconds))
    def stale(id: UUID, seq: Long) = Reclaimer.staleRegistration(Keys.readerKey(id, seq), leases, now)
    val results = List(stale(UUID.randomUUID(), 7), stale(expired, 3), stale(live, 4), stale(live, 5), stale(live, 9))
    Future.successful(results should be (List(true, true, true, false, false)))

  atest("a pending file younger than reclaimGrace is not freed; once older it is"):
    for
      s <- setup(opts.copy(reclaimGrace = 2.seconds))
      entry <- write(s, "f", 10000)
      chunks <- s.table.chunkPointers(entry, client)
      _ <- s.table.delete("f", None)
      deletedAt = System.nanoTime()
      young <- s.reclaimer.runOnce()
      youngPending <- pending(s.index)
      youngGone <- Future.sequence(chunks.map(gone))
      _ <- Future(Thread.sleep(math.max(0L, 2200L - (System.nanoTime() - deletedAt) / 1000000L)))
      old <- s.reclaimer.runOnce()
      oldGone <- Future.sequence(chunks.map(gone))
      left <- pending(s.index)
      _ <- s.stop()
    yield
      young.filesFreed should be (0)
      youngPending.map(_.phase) should be (List(ReclaimPhase.Pending))
      youngGone.exists(identity) should be (false)
      old.filesFreed should be (1)
      oldGone.forall(identity) should be (true)
      left should be (Nil)

  atest("an entry already Freeing is continued regardless of reclaimGrace"):
    for
      s <- setup()
      entry <- write(s, "f", 150 * 4096)
      chunks <- s.table.chunkPointers(entry, client)
      _ <- s.table.delete("f", None)
      partial <- s.reclaimer.runOnce(batchLimit = 1)
      midway <- pending(s.index)
      graceful = new Reclaimer(s.index, s.fence, opts.copy(reclaimGrace = 1.hour))
      report <- graceful.runOnce()
      chunksGone <- Future.sequence(chunks.map(gone))
      left <- pending(s.index)
      _ <- s.stop()
    yield
      partial.filesFreed should be (0)
      midway.map(_.phase) should be (List(ReclaimPhase.Freeing))
      report.filesFreed should be (1)
      chunksGone.forall(identity) should be (true)
      left should be (Nil)

  atest("a deleted file with no readers is freed"):
    for
      s <- setup()
      entry <- write(s, "f", 10000)
      chunks <- s.table.chunkPointers(entry, client)
      _ <- s.table.delete("f", None)
      report <- s.reclaimer.runOnce()
      readersGone <- gone(entry.readers)
      chunksGone <- Future.sequence(chunks.map(gone))
      left <- pending(s.index)
      keys <- chunkKeys(s.index, entry.fileId)
      _ <- s.stop()
    yield
      report should be (ReclaimReport(filesFreed = 1, filesPinned = 0, leasesRemoved = 0))
      chunks.length should be (3)
      readersGone should be (true)
      chunksGone.forall(identity) should be (true)
      left should be (Nil)
      keys should be (0)

  atest("an input open in another instance pins the file until it closes, then it is freed"):
    for
      s <- setup()
      entry <- write(s, "f", 10000)
      reader <- started(s.index, opts)
      in <- open(s, reader, "f")
      _ <- s.table.delete("f", None)
      pinned <- s.reclaimer.runOnce()
      stillThere <- gone(entry.readers)
      byte <- blockingly { in.seek(9000); in.readByte() }
      _ <- blockingly(in.close())
      freed <- s.reclaimer.runOnce()
      readersGone <- gone(entry.readers)
      _ <- reader.stop()
      _ <- s.stop()
    yield
      pinned should be (ReclaimReport(filesFreed = 0, filesPinned = 1, leasesRemoved = 0))
      stillThere should be (false)
      byte should be (randomBytes(10000)(9000))
      freed should be (ReclaimReport(filesFreed = 1, filesPinned = 0, leasesRemoved = 0))
      readersGone should be (true)

  atest("a registration or an open racing the free either pins the file or fails NoSuchFileException"):
    for
      s <- setup()
      reader <- started(s.index, opts)
      outcomes <- (1 to 50).foldLeft(Future.successful(List.empty[String])): (acc, i) =>
        acc.flatMap: done =>
          val name = s"f$i"
          for
            entry <- write(s, name, 5000)
            chunks <- s.table.chunkPointers(entry, client)
            // Odd rounds open an input, which looks the entry up before the delete and registers during the pass, so
            // AspenIndexInput's mapping of a freed readers object is exercised too
            lookedUp = Promise[Unit]()
            go = Promise[Unit]()
            opening = Option.when(i % 2 == 1)(blockingly(AspenIndexInput.open(name, s.index, s.table, reader,
              opts.copy(blockCache = new BlockCache(1L << 24)), IOContext.DEFAULT, afterLookup = () =>
                lookedUp.success(())
                Await.ready(go.future, 30.seconds))(using executionContext)))
            _ <- if opening.isDefined then lookedUp.future else Future.unit
            _ <- s.table.delete(name, None)
            run = s.reclaimer.runOnce()
            // Started at staggered points of the pass, so that some land before the free and some after it
            reg = blockingly(Thread.sleep((i % 10) * 2L)).flatMap: _ =>
              opening match
                case None => reader.register(entry).map(r => () => reader.unregister(r))
                case Some(in) =>
                  go.success(())
                  in.map(input => () => blockingly(input.close()))
            .map(Right(_)).recover { case e: NoSuchFileException => Left(e) }
            r <- reg
            _ <- run
            readersGone <- gone(entry.readers)
            chunksGone <- Future.sequence(chunks.map(gone))
            outcome <- r match
              case Right(release) =>
                // Registered: the file must still be there, readable, until the registration goes
                if readersGone || chunksGone.exists(identity) then Future.successful("freed while registered")
                else
                  for
                    _ <- release()
                    _ <- s.reclaimer.runOnce()
                    after <- gone(entry.readers)
                  yield if after then "pinned" else "not freed after close"
              case Left(_) =>
                Future.successful(if readersGone then "refused" else "refused but not freed")
          yield outcome :: done
      _ <- reader.stop()
      _ <- s.stop()
    yield
      info(outcomes.groupBy(identity).view.mapValues(_.size).toMap.toString)
      outcomes.length should be (50)
      outcomes.filterNot(o => o == "pinned" || o == "refused") should be (Nil)

  atest("an expired lease's registrations do not pin and the lease is removed"):
    for
      s <- setup()
      entry <- write(s, "f", 10000)
      reader <- unrenewed(s.index)
      _ <- open(s, reader, "f") // left open: the expired lease must not keep it
      _ <- s.table.delete("f", None)
      _ <- blockingly(Thread.sleep(1500))
      report <- s.reclaimer.runOnce()
      readersGone <- gone(entry.readers)
      leases <- LeaseManager.readAll(s.index, client)
      _ <- reader.stop()
      _ <- s.stop()
    yield
      report should be (ReclaimReport(filesFreed = 1, filesPinned = 0, leasesRemoved = 1))
      readersGone should be (true)
      leases.keySet should be (Set(s.writer.instanceId))

  atest("a lease renewed between the pass's read and its removal is kept and the pass succeeds"):
    for
      s <- setup()
      reader <- started(s.index, opts)
      _ = reader.pauseRenewal()
      _ <- blockingly(Thread.sleep(1500))
      // The pass has read the lease as expired; the renewal lands before its delete at the revision read
      report <- s.reclaimer.runOnce(Int.MaxValue, beforeLeaseRemoval = () => reader.renewNow())
      leases <- LeaseManager.readAll(s.index, client)
      _ <- reader.stop()
      _ <- s.stop()
    yield
      report should be (ReclaimReport(filesFreed = 0, filesPinned = 0, leasesRemoved = 0))
      leases.keySet should be (Set(s.writer.instanceId, reader.instanceId))

  atest("a replayed registration below the open floor does not pin"):
    for
      s <- setup()
      other <- write(s, "other", 100)
      entry <- write(s, "f", 10000)
      reader <- started(s.index, opts)
      r <- reader.register(other)
      _ <- reader.unregister(r)
      _ <- reader.renewNow()
      floor <- LeaseManager.readAll(s.index, client).map(_(reader.instanceId).openFloor)
      // The replay of the closed registration lands in another file's readers object
      _ <- client.transact: tx =>
        tx.replaySafe("test fixture: inserts a closed registration as a replay would")
        val key = Keys.readerKey(reader.instanceId, r.seq)
        tx.update(entry.readers, None, None, List(KeyValueUpdate.DoesNotExist(key)), List(Insert(key, Array.emptyByteArray)))
        Future.unit
      _ <- s.table.delete("f", None)
      report <- s.reclaimer.runOnce()
      readersGone <- gone(entry.readers)
      _ <- reader.stop()
      _ <- s.stop()
    yield
      floor should be (r.seq + 1)
      report should be (ReclaimReport(filesFreed = 1, filesPinned = 0, leasesRemoved = 0))
      readersGone should be (true)

  atest("a reader reading a reclaimed chunk after losing its lease gets LeaseLost"):
    for
      s <- setup()
      _ <- write(s, "f", 10000)
      reader <- unrenewed(s.index)
      in <- open(s, reader, "f")
      first <- blockingly { in.seek(10); in.readByte() }
      _ <- s.table.delete("f", None)
      _ <- blockingly(Thread.sleep(1500))
      report <- s.reclaimer.runOnce()
      failure <- blockingly:
        try { in.seek(9000); in.readByte(); None } catch case e: IOException => Some(e)
      _ <- blockingly(in.close())
      _ <- reader.stop()
      _ <- s.stop()
    yield
      first should be (randomBytes(10000)(10))
      report.filesFreed should be (1)
      failure.get shouldBe a [LeaseLost]

  atest("a crash in Freeing resumes: a 150-chunk file is freed completely"):
    for
      s <- setup()
      entry <- write(s, "f", 150 * 4096)
      chunks <- s.table.chunkPointers(entry, client)
      _ <- s.table.delete("f", None)
      partial <- s.reclaimer.runOnce(batchLimit = 1)
      midway <- pending(s.index)
      leftAfterOne <- chunkKeys(s.index, entry.fileId)
      report <- s.reclaimer.runOnce()
      chunksGone <- Future.sequence(chunks.map(gone))
      left <- pending(s.index)
      keys <- chunkKeys(s.index, entry.fileId)
      _ <- s.stop()
    yield
      chunks.length should be (150)
      partial.filesFreed should be (0)
      midway.map(_.phase) should be (List(ReclaimPhase.Freeing))
      leftAfterOne should be (150 - opts.reclaimBatch)
      report should be (ReclaimReport(filesFreed = 1, filesPinned = 0, leasesRemoved = 0))
      chunksGone.forall(identity) should be (true)
      left should be (Nil)
      keys should be (0)

  atest("a pass of a writer that was taken over fails WriterFenced"):
    for
      s <- setup()
      entry <- write(s, "f", 5000)
      _ <- s.table.delete("f", None)
      _ <- blockingly(new AspenLock(s.fence, s.index, s.writer, opts).close())
      other <- started(s.index, opts)
      _ <- Fence.obtain(s.index, "write.lock", other, opts)
      failure <- s.reclaimer.runOnce().failed
      readersGone <- gone(entry.readers)
      _ <- other.stop()
      _ <- s.stop()
    yield
      failure shouldBe a [WriterFenced]
      readersGone should be (false)

  atest("start runs a pass every reclaimInterval until stop"):
    def freedWithin(p: ObjectPointer, d: FiniteDuration): Future[Boolean] =
      val deadline = d.fromNow
      def poll(): Future[Boolean] =
        gone(p).flatMap: g =>
          if g || deadline.isOverdue() then Future.successful(g)
          else blockingly(Thread.sleep(50)).flatMap(_ => poll())
      poll()
    for
      s <- setup(opts.copy(reclaimInterval = 100.millis))
      first <- write(s, "a", 5000)
      second <- write(s, "b", 5000)
      _ = s.reclaimer.start()
      _ = s.reclaimer.start() // a second start does nothing
      _ <- s.table.delete("a", None)
      firstFreed <- freedWithin(first.readers, 5.seconds)
      _ = s.reclaimer.stop()
      _ = s.reclaimer.stop()
      _ <- blockingly(Thread.sleep(300)) // a pass in flight at stop may still finish
      _ <- s.table.delete("b", None)
      secondFreed <- freedWithin(second.readers, 1.second)
      _ <- s.stop()
    yield
      firstFreed should be (true)
      secondFreed should be (false)

  atest("a registration of an instance whose lease began after the pass read the leases pins the file"):
    @volatile var registered: Option[(LeaseManager, Registration)] = None
    for
      s <- setup()
      entry <- write(s, "f", 5000)
      _ <- s.table.delete("f", None)
      // The new instance's lease and registration both commit after the pass read the leases
      report <- s.reclaimer.runOnce(Int.MaxValue, afterLeases = () =>
        for
          lm <- started(s.index, opts)
          r <- lm.register(entry)
        yield registered = Some(lm -> r))
      readersGone <- gone(entry.readers)
      (lm, r) = registered.get
      _ <- lm.unregister(r)
      freed <- s.reclaimer.runOnce()
      _ <- lm.stop()
      _ <- s.stop()
    yield
      report should be (ReclaimReport(filesFreed = 0, filesPinned = 1, leasesRemoved = 0))
      readersGone should be (false)
      freed.filesFreed should be (1)

  atest("a reader that is not lost by its own clock reads a chunk freed under its removed lease as LeaseLost"):
    // The reader's monotonic clock stands still, so it never counts itself lost; its lease still expires by HLC
    for
      s <- setup()
      _ <- write(s, "f", 10000)
      reader = new LeaseManager(s.index, opts, () => 0L)
      _ <- reader.start()
      _ = reader.pauseRenewal()
      in <- open(s, reader, "f")
      _ <- s.table.delete("f", None)
      _ <- blockingly(Thread.sleep(1500))
      // The reader renews once the file is freed: its lease is gone by then, so the renewal bumps its generation
      report <- s.reclaimer.runOnce(Int.MaxValue, afterFiles = () => reader.renewNow())
      lost = reader.isLost
      failure <- blockingly:
        try { in.seek(9000); in.readByte(); None } catch case e: IOException => Some(e)
      _ <- blockingly(in.close())
      _ <- reader.stop()
      _ <- s.stop()
    yield
      report.filesFreed should be (1)
      lost should be (false)
      reader.generation should be (1L)
      failure.get shouldBe a [LeaseLost]

  atest("a lease is judged by its holder's own expiry: a long one outlives a judge's short expiry"):
    val long = opts.copy(leaseExpiry = 1.hour)
    for
      s <- setup()
      _ <- write(s, "f", 100)
      // Renews never and never counts itself lost: only its stored expiry keeps it
      reader = new LeaseManager(s.index, long, () => 0L)
      _ <- reader.start()
      _ = reader.stopRenewing()
      in <- open(s, reader, "f", long)
      _ <- Fence.obtain(s.index, "other.lock", reader, long)
      _ <- s.table.delete("f", None)
      _ <- Future(Thread.sleep(1300))(using scala.concurrent.ExecutionContext.global)
      report <- s.reclaimer.runOnce()
      leases <- LeaseManager.readAll(s.index, client)
      taker <- started(s.index, opts)
      takeover <- Fence.obtain(s.index, "other.lock", taker, opts).failed
      _ <- taker.stop()
      _ <- s.stop()
      deletion <- io.github.aspen_ddp.lucene.AspenIndex.delete(client, testName, options = opts).failed
      _ <- blockingly(in.close())
      _ <- reader.stop()
    yield
      report should be (ReclaimReport(0, 1, 0))
      leases.contains(reader.instanceId) should be (true)
      takeover shouldBe a [org.apache.lucene.store.LockObtainFailedException]
      deletion shouldBe a [io.github.aspen_ddp.lucene.IndexInUse]

  atest("the periodic passes stop once a pass finds the writer fenced"):
    for
      s <- setup()
      _ <- write(s, "f", 100)
      _ <- s.table.delete("f", None)
      // Releasing moves the fence: the reclaimer's holder is stale
      _ <- blockingly(new AspenLock(s.fence, s.index, s.writer, opts).close())
      _ = s.reclaimer.start()
      stopped <- blockingly:
        val deadline = 5.seconds.fromNow
        while !s.reclaimer.isStopped && !deadline.isOverdue() do Thread.sleep(20)
        s.reclaimer.isStopped
      _ = s.reclaimer.stop()
      _ <- s.stop()
    yield stopped should be (true)

  atest("a file that cannot be reclaimed is counted failed and left for the next pass"):
    for
      s <- setup()
      broken <- write(s, "broken", 100)
      _ <- write(s, "fine", 100)
      _ <- s.table.delete("broken", None)
      _ <- s.table.delete("fine", None)
      // The readers object of a Pending file is gone: only the reclaimer's own free may remove it, so this one is stuck
      st <- client.read(broken.readers)
      _ <- client.transact: tx =>
        tx.setRefcount(broken.readers, st.refcount, st.refcount.update(0))
        Future.unit
      report <- s.reclaimer.runOnce()
      left <- pending(s.index)
      _ <- s.stop()
    yield
      report should be (ReclaimReport(filesFreed = 1, filesPinned = 0, leasesRemoved = 0, filesFailed = 1))
      left.map(_.entry.fileId) should be (List(broken.fileId))

