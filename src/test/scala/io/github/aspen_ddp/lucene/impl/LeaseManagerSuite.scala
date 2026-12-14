package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, Value}
import io.github.aspen_ddp.lucene.{AspenIndex, DirectoryOptions, LuceneAspenSuite}

import java.nio.file.NoSuchFileException
import java.util.UUID
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.Future
import scala.concurrent.duration.*

class LeaseManagerSuite extends LuceneAspenSuite:
  private val opts = DirectoryOptions(leaseRenewInterval = 100.millis, leaseExpiry = 1.second, holder = "test")

  private def entry(readers: KeyValueObjectPointer): FileEntry =
    FileEntry(UUID.randomUUID(), FileState.Complete, 0L, 4096, 0, readers)

  private def newReaders(index: AspenIndex): Future[KeyValueObjectPointer] =
    for
      alloc <- index.metadataAllocator
      ptr <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test fixture: a replayed allocation is an unreferenced object in a throwaway system")
        alloc.allocateKeyValueObject(Map(Key("x") -> Value(Array[Byte](1))))
    yield ptr

  private def readerKeys(ptr: KeyValueObjectPointer): Future[Set[Key]] =
    client.read(ptr).map(_.contents.keySet - Key("x"))

  private def lease(index: AspenIndex, lm: LeaseManager): Future[Option[LeaseState]] =
    LeaseManager.readAll(index, client).map(_.get(lm.instanceId))

  private def free(ptr: KeyValueObjectPointer): Future[Unit] =
    for
      st <- client.read(ptr)
      _ <- client.transact: tx =>
        tx.setRefcount(ptr, st.refcount, st.refcount.update(0))
        Future.unit
    yield ()

  atest("retrying treats InitialNodeAlreadyExists as a collision and retries past it"):
    // Of two racing first inserts into an empty tree, the loser fails InitialNodeAlreadyExists; a retry inserts
    // into the winner's node (a createOutput racing another on a fresh index failed with it before)
    val attempts = new java.util.concurrent.atomic.AtomicInteger(0)
    for
      result <- LeaseManager.retrying(client, 10.seconds): _ =>
        if attempts.incrementAndGet() < 3 then Future.failed(new io.github.aspen_ddp.aspen.client.tkvl.InitialNodeAlreadyExists)
        else Future.successful("inserted")
      other <- LeaseManager.retrying(client, 10.seconds)(_ => Future.failed[String](new IllegalStateException("x"))).failed
    yield
      result should be ("inserted")
      attempts.get should be (3)
      other shouldBe an [IllegalStateException]

  atest("start inserts a lease visible to readAll"):
    for
      index <- newIndex()
      lm = new LeaseManager(index, opts)
      _ <- lm.start()
      all <- LeaseManager.readAll(index, client)
      _ <- lm.stop()
    yield
      all.keySet should be (Set(lm.instanceId))
      all(lm.instanceId).holder should be ("test")
      all(lm.instanceId).openFloor should be (0L)
      all(lm.instanceId).leaseExpiry should be (opts.leaseExpiry)
      LeaseManager.isExpired(all(lm.instanceId), HLCTimestamp.now) should be (false)
      LeaseManager.isExpired(all(lm.instanceId), HLCTimestamp(HLCTimestamp.now.asLong + (3600000L << 16))) should be (true)

  atest("register inserts one key per file however often it is opened; the last unregister deletes it"):
    for
      index <- newIndex()
      lm = new LeaseManager(index, opts)
      _ <- lm.start()
      ptr <- newReaders(index)
      e = entry(ptr)
      r1 <- lm.register(e)
      r2 <- lm.register(e)
      afterOpen <- readerKeys(ptr)
      _ <- lm.unregister(r1)
      afterFirstClose <- readerKeys(ptr)
      _ <- lm.unregister(r2)
      afterLastClose <- readerKeys(ptr)
      _ <- lm.stop()
    yield
      r1.seq should be (r2.seq)
      afterOpen should be (Set(Keys.readerKey(lm.instanceId, r1.seq)))
      afterFirstClose should be (afterOpen)
      afterLastClose should be (Set.empty[Key])

  atest("concurrent registers and unregisters of one file leave it consistent"):
    for
      index <- newIndex()
      lm = new LeaseManager(index, opts)
      _ <- lm.start()
      ptr <- newReaders(index)
      e = entry(ptr)
      regs <- Future.sequence(List.fill(8)(lm.register(e)))
      _ <- Future.sequence(regs.map(lm.unregister))
      closed <- readerKeys(ptr)
      again <- lm.register(e)
      reopened <- readerKeys(ptr)
      _ <- lm.stop()
    yield
      regs.map(_.seq).toSet.size should be (1)
      closed should be (Set.empty[Key])
      reopened should be (Set(Keys.readerKey(lm.instanceId, again.seq)))

  atest("openFloor is the lowest open sequence, or the next sequence when nothing is open"):
    for
      index <- newIndex()
      lm = new LeaseManager(index, opts)
      _ <- lm.start()
      p1 <- newReaders(index)
      p2 <- newReaders(index)
      r1 <- lm.register(entry(p1))
      r2 <- lm.register(entry(p2))
      _ <- lm.renewNow()
      both <- lease(index, lm)
      _ <- lm.unregister(r1)
      _ <- lm.renewNow()
      second <- lease(index, lm)
      _ <- lm.unregister(r2)
      _ <- lm.renewNow()
      none <- lease(index, lm)
      _ <- lm.stop()
    yield
      (r1.seq, r2.seq) should be ((0L, 1L))
      both.get.openFloor should be (0L)
      second.get.openFloor should be (1L)
      none.get.openFloor should be (2L)

  atest("register on a freed readers object fails NoSuchFileException and leaves the open set unchanged"):
    for
      index <- newIndex()
      lm = new LeaseManager(index, opts)
      _ <- lm.start()
      ptr <- newReaders(index)
      _ <- free(ptr)
      failure <- lm.register(entry(ptr)).failed
      _ <- lm.renewNow()
      l <- lease(index, lm)
      _ <- lm.stop()
    yield
      failure shouldBe a [NoSuchFileException]
      l.get.openFloor should be (1L) // the dropped sequence 0 is not open; the next unused one is 1

  atest("lost after leaseExpiry without a successful renewal"):
    val now = new AtomicLong(0L)
    for
      index <- newIndex()
      lm = new LeaseManager(index, opts, () => now.get)
      _ <- lm.start()
      fresh = lm.isLost
      _ = now.addAndGet(2.seconds.toNanos)
      stale = lm.isLost
      _ <- lm.renewNow()
      renewed = lm.isLost
      _ <- lm.stop()
    yield
      (fresh, stale, renewed) should be ((false, true, false))

  atest("re-inserts its lease after it was removed and increments generation"):
    for
      index <- newIndex()
      lm = new LeaseManager(index, opts)
      _ <- lm.start()
      before = lm.generation
      leases = index.leases
      vs <- leases.get(Keys.leaseKey(lm.instanceId))
      _ <- client.transact: tx =>
        given Transaction = tx
        leases.prepareUpdates(Nil, Nil, deletesAtRevision = List(Keys.leaseKey(lm.instanceId) -> vs.get.revision))
      _ <- lm.renewNow()
      back <- lease(index, lm)
      _ <- lm.stop()
    yield
      before should be (0L)
      lm.generation should be (1L)
      back should not be empty

  atest("register whose read cannot complete within ioTimeout fails with an IOException and leaves no open sequence"):
    for
      index <- newIndex()
      lm = new LeaseManager(index, opts.copy(ioTimeout = 200.millis))
      ptr <- newReaders(index)
      started = System.nanoTime()
      failure <- net.withReadSilenced(net.stores.map(_.storeId).toSet)(lm.register(entry(ptr)).failed)
      elapsed = (System.nanoTime() - started).nanos
      keys <- readerKeys(ptr)
    yield
      failure shouldBe a [java.io.IOException]
      failure should not be a [NoSuchFileException]
      elapsed should be < 5.seconds
      keys should be (Set.empty[Key])

  atest("a registration that fails after its insert committed unreported leaves no open sequence; its key is stale"):
    val tclient = net.client.asInstanceOf[io.github.aspen_ddp.aspen.TestNetwork.TClient]
    for
      index <- newIndex()
      lm = new LeaseManager(index, opts.copy(ioTimeout = 200.millis))
      _ <- lm.start()
      _ = lm.pauseRenewal()
      ptr <- newReaders(index)
      // The insert commits but is reported unknown, and its retry begins past ioTimeout, so register fails
      _ = net.reportCommitAsUnknown(_.primaryObject.id == ptr.id)
      _ = tclient.beforeRetry = _ => blockingly(Thread.sleep(300))
      failure <- lm.register(entry(ptr)).failed.andThen(_ => tclient.beforeRetry = _ => Future.unit)
      keys <- readerKeys(ptr)
      _ <- lm.renewNow()
      leases <- LeaseManager.readAll(index, client)
      _ <- lm.stop()
    yield
      net.pendingUnknownCommits should be (0)
      failure shouldBe a [java.io.IOException]
      keys should have size (1)
      // Nothing uses the failed registration: the floor passes its sequence, and the reclaimer removes its key
      leases(lm.instanceId).openFloor should be (1L)
      Reclaimer.staleRegistration(keys.head, leases, HLCTimestamp.now) should be (true)

  atest("stop removes the lease"):
    for
      index <- newIndex()
      lm = new LeaseManager(index, opts)
      _ <- lm.start()
      _ <- lm.stop()
      all <- LeaseManager.readAll(index, client)
    yield
      all should be (Map.empty)

  atest("stop wins over a renewal in flight: the lease is not re-inserted after it was deleted"):
    val gate = scala.concurrent.Promise[Unit]()
    for
      index <- newIndex()
      lm = new LeaseManager(index, opts)
      _ <- lm.start()
      _ = lm.pauseRenewal()
      entered = scala.concurrent.Promise[Unit]()
      _ = lm.beforeRenewalAttempt = () =>
        entered.trySuccess(())
        gate.future
      renewal = lm.renewNow()
      _ <- entered.future
      stopping = lm.stop()
      // Released once stop has deleted the lease (as it did before it waited for renewals), or after a second
      _ <- Future.firstCompletedOf(List(stopping, blockingly(Thread.sleep(1000))))
      _ = gate.success(())
      _ <- stopping
      _ <- renewal.transform(_ => scala.util.Success(()))
      all <- LeaseManager.readAll(index, client)
    yield all should be (Map.empty)

  atest("a manager never started is not lost"):
    newIndex().map: index =>
      new LeaseManager(index, opts).isLost should be (false)

  atest("background renewals advance renewedAt"):
    for
      index <- newIndex()
      lm = new LeaseManager(index, opts)
      _ <- lm.start()
      first <- lease(index, lm)
      _ <- Future(Thread.sleep(600))(using scala.concurrent.ExecutionContext.global)
      later <- lease(index, lm)
      _ <- lm.stop()
    yield
      later.get.renewedAt.asLong should be > first.get.renewedAt.asLong

  atest("renewals of 20 instances do not disturb file table writes"):
    for
      index <- newIndex()
      managers = List.fill(20)(new LeaseManager(index, opts))
      _ <- Future.sequence(managers.map(_.start()))
      files = index.files
      results <- (0 until 50).foldLeft(Future.successful(List.empty[Boolean])): (acc, i) =>
        acc.flatMap: done =>
          var attempts = 0
          client.transact: tx =>
            attempts += 1
            given Transaction = tx
            tx.replaySafe("test load: a replayed insert of a unique key is rejected by DoesNotExist")
            files.prepareUpdates(List(TKVLInsert(Key(f"file-$i%03d"), Value(Array[Byte](1)), requireDoesNotExist = true)), Nil)
          .flatMap(_ => Future(Thread.sleep(20))(using scala.concurrent.ExecutionContext.global))
          .map(_ => (attempts == 1) :: done)
      _ <- Future.sequence(managers.map(_.stop()))
    yield
      results.size should be (50)
      results.forall(identity) should be (true)

  private def awaitAllAdvanced(index: AspenIndex, managers: List[LeaseManager], before: Map[UUID, LeaseState],
                               deadline: Deadline): Future[Map[UUID, LeaseState]] =
    LeaseManager.readAll(index, client).flatMap: now =>
      val done = managers.forall(m => now.get(m.instanceId).exists(_.renewedAt.asLong > before(m.instanceId).renewedAt.asLong))
      if done || deadline.isOverdue() then Future.successful(now)
      else Future(Thread.sleep(50))(using scala.concurrent.ExecutionContext.global).flatMap(_ => awaitAllAdvanced(index, managers, before, deadline))

  atest("leases of many directories renew on one shared thread"):
    val fast = opts.copy(leaseRenewInterval = 50.millis)
    def threads(prefix: String) =
      import scala.jdk.CollectionConverters.*
      Thread.getAllStackTraces.keySet.asScala.count(t => t.isAlive && t.getName.startsWith(prefix))
    for
      index <- newIndex()
      managers = List.fill(50)(new LeaseManager(index, fast))
      _ <- Future.sequence(managers.map(_.start()))
      before <- LeaseManager.readAll(index, client)
      _ <- Future(Thread.sleep(300))(using scala.concurrent.ExecutionContext.global)
      // Under load the renewals of 50 leases can take longer than 300 ms: wait (bounded) until all have advanced
      after <- awaitAllAdvanced(index, managers, before, Deadline.now + 20.seconds)
      perInstance = threads("lease-renewal-")
      shared = threads("lucene-aspen-lease-renewal")
      _ <- Future.sequence(managers.map(_.stop()))
      gone <- LeaseManager.readAll(index, client)
    yield
      managers.foreach: m =>
        after(m.instanceId).renewedAt.asLong should be > before(m.instanceId).renewedAt.asLong
      perInstance should be (0)
      shared should be (1)
      gone.keySet.intersect(managers.map(_.instanceId).toSet) should be (Set.empty)
