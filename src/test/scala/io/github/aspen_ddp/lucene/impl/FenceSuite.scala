package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.aspen.client.{Transaction, TransactionAborted}
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.Value
import io.github.aspen_ddp.lucene.{AspenIndex, DirectoryOptions, LockHeldElsewhere, LockSuperseded, LuceneAspenSuite,
  WriterFenced}
import org.apache.lucene.store.LockObtainFailedException

import scala.concurrent.Future
import scala.concurrent.duration.*

class FenceSuite extends LuceneAspenSuite:
  private val opts = DirectoryOptions(leaseRenewInterval = 100.millis, leaseExpiry = 1.second, holder = "test")

  private def started(index: AspenIndex, o: DirectoryOptions = opts): Future[LeaseManager] =
    val lm = new LeaseManager(index, o)
    lm.start().map(_ => lm)

  private def fence(index: AspenIndex, name: String): Future[FenceState] =
    for
      vs <- index.locks.get(Keys.lockKey(name))
      st <- client.read(io.github.aspen_ddp.aspen.common.objects.DataObjectPointer(vs.get.value.bytes))
    yield FenceState.fromArray(st.data.getByteArray)

  atest("a second obtain of a held lock fails LockObtainFailedException"):
    for
      index <- newIndex()
      a <- started(index)
      b <- started(index)
      _ <- Fence.obtain(index, "write.lock", a, opts)
      e <- Fence.obtain(index, "write.lock", b, opts).failed
      same <- Fence.obtain(index, "write.lock", a, opts).failed
      _ <- a.stop()
      _ <- b.stop()
    yield
      e.isInstanceOf[LockObtainFailedException] should be (true)
      same.isInstanceOf[LockObtainFailedException] should be (true)

  atest("obtain after close succeeds and bumps the epoch"):
    for
      index <- newIndex()
      a <- started(index)
      b <- started(index)
      h1 <- Fence.obtain(index, "write.lock", a, opts)
      e1 <- fence(index, "write.lock")
      _ <- blockingly(new AspenLock(h1, index, a, opts).close())
      released <- fence(index, "write.lock")
      h2 <- Fence.obtain(index, "write.lock", b, opts)
      e2 <- fence(index, "write.lock")
      _ <- a.stop()
      _ <- b.stop()
    yield
      e1 should be (FenceState(1, a.instanceId, released = false))
      released should be (FenceState(1, a.instanceId, released = true))
      e2 should be (FenceState(2, b.instanceId, released = false))
      h2.revision should not be h1.revision

  atest("concurrent first obtains of one lock leave exactly one holder"):
    for
      index <- newIndex()
      a <- started(index)
      b <- started(index)
      results <- Future.sequence(List(Fence.obtain(index, "l", a, opts), Fence.obtain(index, "l", b, opts))
        .map(_.map(Right(_)).recover { case e => Left(e) }))
      _ <- a.stop()
      _ <- b.stop()
    yield
      results.count(_.isRight) should be (1)
      results.collect { case Left(e) => e }.forall(_.isInstanceOf[LockObtainFailedException]) should be (true)

  /** An owner that stops renewing at once yet never counts itself lost (its monotonic clock stands still): its lease
    * expires, and only the fence revision can fence it
    */
  private def stalled(index: AspenIndex): Future[LeaseManager] =
    val lm = new LeaseManager(index, opts, () => 0L)
    lm.start().map: _ =>
      lm.stopRenewing()
      lm

  /** Completes once `lm`'s stored lease is expired by the clock: an obtain begun after it judges the lease expired
    * (its own time is taken later), so no timing margin is needed
    */
  private def untilExpired(index: AspenIndex, lm: LeaseManager): Future[Unit] =
    val deadline = 20.seconds.fromNow
    def poll(): Future[Unit] =
      LeaseManager.readAll(index, client).flatMap: all =>
        val now = io.github.aspen_ddp.aspen.common.HLCTimestamp.now
        if all.get(lm.instanceId).forall(l => LeaseManager.isExpired(l, now)) then Future.unit
        else if deadline.isOverdue() then Future.failed(new AssertionError("the lease never expired"))
        else blockingly(Thread.sleep(50)).flatMap(_ => poll())
    poll()

  atest("takeover after the owner's lease expires; old ensureValid throws WriterFenced"):
    for
      index <- newIndex()
      a <- stalled(index)
      b <- started(index)
      h1 <- Fence.obtain(index, "write.lock", a, opts)
      lockA = new AspenLock(h1, index, a, opts)
      _ <- blockingly(lockA.ensureValid())
      early <- Fence.obtain(index, "write.lock", b, opts).failed
      _ <- untilExpired(index, a)
      h2 <- Fence.obtain(index, "write.lock", b, opts)
      fenced <- blockingly(lockA.ensureValid()).failed
      lockB = new AspenLock(h2, index, b, opts)
      _ <- blockingly(lockB.ensureValid())
      _ <- blockingly(lockA.close())
      afterOldClose <- fence(index, "write.lock")
      _ <- a.stop()
      _ <- b.stop()
    yield
      early.isInstanceOf[LockObtainFailedException] should be (true)
      fenced.isInstanceOf[WriterFenced] should be (true)
      afterOldClose should be (FenceState(2, b.instanceId, released = false))

  atest("takeover when the owner's lease is absent"):
    for
      index <- newIndex()
      a <- started(index)
      b <- started(index)
      _ <- Fence.obtain(index, "write.lock", a, opts)
      _ <- a.stop()
      _ <- Fence.obtain(index, "write.lock", b, opts)
      st <- fence(index, "write.lock")
      _ <- b.stop()
    yield st should be (FenceState(2, b.instanceId, released = false))

  atest("a transaction guarded by a stale FenceHolder aborts"):
    def guarded(index: AspenIndex, h: FenceHolder, name: String): Future[Unit] =
      client.transact: tx =>
        given Transaction = tx
        h.guard(tx)
        index.files.prepareUpdates(List(TKVLInsert(io.github.aspen_ddp.aspen.common.objects.Key(name),
          Value(Array[Byte](1)), requireDoesNotExist = true)), Nil)
    for
      index <- newIndex()
      a <- stalled(index)
      b <- started(index)
      stale <- Fence.obtain(index, "write.lock", a, opts)
      _ <- untilExpired(index, a)
      fresh <- Fence.obtain(index, "write.lock", b, opts)
      e <- guarded(index, stale, "x").failed
      _ <- guarded(index, fresh, "y")
      _ <- a.stop()
      _ <- b.stop()
    yield e.isInstanceOf[TransactionAborted] should be (true)

  atest("independent lock names do not conflict, and close is idempotent"):
    for
      index <- newIndex()
      a <- started(index)
      h1 <- Fence.obtain(index, "write.lock", a, opts)
      _ <- Fence.obtain(index, "other.lock", a, opts)
      l1 = new AspenLock(h1, index, a, opts)
      _ <- blockingly { l1.ensureValid(); l1.close(); l1.close() }
      f1 <- fence(index, "write.lock")
      f2 <- fence(index, "other.lock")
      _ <- a.stop()
    yield
      f1.released should be (true)
      f2 should be (FenceState(1, a.instanceId, released = false))

  atest("concurrent obtains from one LeaseManager give exactly one holder"):
    for
      index <- newIndex()
      a <- started(index)
      results <- Future.sequence(List.fill(4)(Fence.obtain(index, "write.lock", a, opts))
        .map(_.map(Right(_)).recover { case e => Left(e) }))
      st <- fence(index, "write.lock")
      _ <- a.stop()
    yield
      results.count(_.isRight) should be (1)
      results.collect { case Left(e) => e }.forall(_.isInstanceOf[LockObtainFailedException]) should be (true)
      st.released should be (false)

  atest("releaseIfAt releases only a fence at one of the given revisions"):
    for
      index <- newIndex()
      a <- started(index)
      h <- Fence.obtain(index, "write.lock", a, opts)
      ptr = h.pointer
      other = io.github.aspen_ddp.aspen.common.objects.ObjectRevision(io.github.aspen_ddp.aspen.common.transaction.TransactionId(java.util.UUID.randomUUID()))
      _ <- Fence.releaseIfAt(client, ptr, Set(other), opts)
      untouched <- fence(index, "write.lock")
      _ <- Fence.releaseIfAt(client, ptr, Set(other, h.revision), opts)
      released <- fence(index, "write.lock")
      _ <- a.stop()
    yield
      untouched.released should be (false)
      released.released should be (true)

  atest("an instance whose lease is lost cannot obtain a lock"):
    val clock = new java.util.concurrent.atomic.AtomicLong(0L)
    for
      index <- newIndex()
      lm = new LeaseManager(index, opts, () => clock.get)
      _ <- lm.start()
      _ = lm.pauseRenewal()
      _ = clock.set(opts.leaseExpiry.toNanos + 1)
      e <- Fence.obtain(index, "write.lock", lm, opts).failed
      locks <- index.locks.get(Keys.lockKey("write.lock"))
      _ <- lm.stop()
    yield
      e shouldBe a [LockObtainFailedException]
      locks should be (None)

  /** The outcome of `f` and how long it took to complete */
  private def timed[T](f: => Future[T]): Future[(scala.util.Try[T], Long)] =
    val t0 = System.nanoTime()
    f.transform(r => scala.util.Success((r, System.nanoTime() - t0)))

  private def beforeExpiry(nanos: Long): Boolean = nanos < opts.leaseExpiry.toNanos

  atest("a higher token takes a lock held under a live lease at once"):
    def guarded(index: AspenIndex, h: FenceHolder, name: String): Future[Unit] =
      client.transact: tx =>
        given Transaction = tx
        h.guard(tx)
        index.files.prepareUpdates(List(TKVLInsert(io.github.aspen_ddp.aspen.common.objects.Key(name),
          Value(Array[Byte](1)), requireDoesNotExist = true)), Nil)
    for
      index <- newIndex()
      a <- started(index)
      b <- started(index)
      stale <- Fence.obtain(index, "write.lock", a, opts, token = 1)
      (r, nanos) <- timed(Fence.obtain(index, "write.lock", b, opts, token = 2))
      st <- fence(index, "write.lock")
      e <- guarded(index, stale, "x").failed
      _ <- guarded(index, r.get, "y")
      _ <- a.stop()
      _ <- b.stop()
    yield
      beforeExpiry(nanos) should be (true)
      st should be (FenceState(2, b.instanceId, released = false, 2))
      e.isInstanceOf[TransactionAborted] should be (true)

  private def refusedAtOnce(index: AspenIndex, b: LeaseManager, expected: FenceState): Future[org.scalatest.Assertion] =
    for
      (r, nanos) <- timed(Fence.obtain(index, "write.lock", b, opts, token = 1))
      st <- fence(index, "write.lock")
    yield
      r.failed.get shouldBe a [LockSuperseded]
      r.failed.get shouldBe a [LockObtainFailedException]
      beforeExpiry(nanos) should be (true)
      st should be (expected)

  atest("a lower token is refused at once with LockSuperseded: lock held under a live lease"):
    for
      index <- newIndex()
      a <- started(index)
      b <- started(index)
      _ <- Fence.obtain(index, "write.lock", a, opts, token = 2)
      r <- refusedAtOnce(index, b, FenceState(1, a.instanceId, released = false, 2))
      _ <- a.stop()
      _ <- b.stop()
    yield r

  atest("a lower token is refused at once with LockSuperseded: lock released"):
    for
      index <- newIndex()
      a <- started(index)
      b <- started(index)
      h <- Fence.obtain(index, "write.lock", a, opts, token = 2)
      _ <- blockingly(new AspenLock(h, index, a, opts).close())
      r <- refusedAtOnce(index, b, FenceState(1, a.instanceId, released = true, 2))
      _ <- a.stop()
      _ <- b.stop()
    yield r

  atest("a lower token is refused at once with LockSuperseded: owner's lease expired"):
    for
      index <- newIndex()
      a <- stalled(index)
      b <- started(index)
      _ <- Fence.obtain(index, "write.lock", a, opts, token = 2)
      _ <- untilExpired(index, a)
      r <- refusedAtOnce(index, b, FenceState(1, a.instanceId, released = false, 2))
      _ <- a.stop()
      _ <- b.stop()
    yield r

  atest("a lower token is refused even for the owner's reclaimOwn"):
    for
      index <- newIndex()
      a <- started(index)
      _ <- Fence.obtain(index, "write.lock", a, opts, token = 2)
      e <- Fence.obtain(index, "write.lock", a, opts, reclaimOwn = true, token = 1).failed
      st <- fence(index, "write.lock")
      _ <- a.stop()
    yield
      e.isInstanceOf[LockSuperseded] should be (true)
      st should be (FenceState(1, a.instanceId, released = false, 2))

  atest("an equal token follows the lease rules"):
    for
      index <- newIndex()
      a <- stalled(index)
      b <- started(index)
      _ <- Fence.obtain(index, "write.lock", a, opts, token = 3)
      held <- Fence.obtain(index, "write.lock", b, opts, token = 3).failed
      _ <- untilExpired(index, a)
      _ <- Fence.obtain(index, "write.lock", b, opts, token = 3)
      st <- fence(index, "write.lock")
      _ <- a.stop()
      _ <- b.stop()
    yield
      held.isInstanceOf[LockHeldElsewhere] should be (true)
      st should be (FenceState(2, b.instanceId, released = false, 3))

  atest("release keeps the token"):
    for
      index <- newIndex()
      a <- started(index)
      h <- Fence.obtain(index, "write.lock", a, opts, token = 5)
      _ <- Fence.releaseIfAt(client, h.pointer, Set(h.revision), opts)
      viaRelease <- fence(index, "write.lock")
      h2 <- Fence.obtain(index, "write.lock", a, opts, token = 5)
      _ <- blockingly(new AspenLock(h2, index, a, opts).close())
      viaClose <- fence(index, "write.lock")
      _ <- a.stop()
    yield
      viaRelease should be (FenceState(1, a.instanceId, released = true, 5))
      viaClose should be (FenceState(2, a.instanceId, released = true, 5))

  atest("racing takeovers with different tokens leave the higher one holding"):
    def guarded(index: AspenIndex, h: FenceHolder, name: String): Future[Unit] =
      client.transact: tx =>
        given Transaction = tx
        h.guard(tx)
        index.files.prepareUpdates(List(TKVLInsert(io.github.aspen_ddp.aspen.common.objects.Key(name),
          Value(Array[Byte](1)), requireDoesNotExist = true)), Nil)
    for
      index <- newIndex()
      a <- started(index)
      b <- started(index)
      c <- started(index)
      _ <- Fence.obtain(index, "write.lock", a, opts, token = 1)
      fb = Fence.obtain(index, "write.lock", b, opts, token = 2)
      fc = Fence.obtain(index, "write.lock", c, opts, token = 3)
      rb <- fb.transform(scala.util.Success(_))
      rc <- fc.transform(scala.util.Success(_))
      st <- fence(index, "write.lock")
      // If b's takeover went through, c's followed it and fenced b's holder
      fencedB <- rb.fold(_ => Future.successful(None), h => guarded(index, h, "b").failed.map(Some(_)))
      _ <- a.stop()
      _ <- b.stop()
      _ <- c.stop()
    yield
      fencedB.foreach(_.isInstanceOf[TransactionAborted] should be (true))
      rc.isSuccess should be (true)
      rb.isSuccess || rb.failed.get.isInstanceOf[LockSuperseded] should be (true)
      st.token should be (3)
      st.owner should be (c.instanceId)

  atest("a release racing a higher-token takeover never drops the token"):
    for
      index <- newIndex()
      a <- started(index)
      b <- started(index)
      h <- Fence.obtain(index, "write.lock", a, opts, token = 1)
      release = blockingly(new AspenLock(h, index, a, opts).close())
      take = Fence.obtain(index, "write.lock", b, opts, token = 2)
      _ <- release
      _ <- take
      st <- fence(index, "write.lock")
      _ <- a.stop()
      _ <- b.stop()
    yield
      st.owner should be (b.instanceId)
      st.token should be (2)
      st.released should be (false)
