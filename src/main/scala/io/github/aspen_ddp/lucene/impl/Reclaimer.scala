package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.{InvalidObject, KeyValueObjectState, ObjectReader, StopRetrying, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{KeyNotAtRevision, TKVLInsert, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, DataObjectPointer, Delete, Key, ObjectPointer, ObjectRefcount, Value}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import io.github.aspen_ddp.lucene.{AspenIndex, DirectoryOptions, WriterFenced}
import scribe.Logging

import java.io.IOException
import java.nio.ByteBuffer
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.{Executors, ScheduledExecutorService, ScheduledFuture, TimeUnit}
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.FiniteDuration
import scala.util.control.NonFatal
import scala.util.{Failure, Success}

/** What one pass did: files whose pending entry it removed, files a live registration kept, leases it removed, and
  * files whose step failed (logged, and left for the next pass)
  */
final case class ReclaimReport(filesFreed: Int, filesPinned: Int, leasesRemoved: Int, filesFailed: Int = 0)

/** Frees deleted files once no live reader has them open, in the writer's instance. Every transaction is guarded by the
  * writer's fence, so a writer that was taken over stops at once with `WriterFenced`. See "Deletion and reader leases"
  * in docs/Design.md
  */
final class Reclaimer(index: AspenIndex, fence: FenceHolder, options: DirectoryOptions)(using ec: ExecutionContext)
  extends Logging:

  private val client = index.client
  private val table = new FileTable(index, options)
  private val stopped = new AtomicBoolean(false)
  private val started = new AtomicBoolean(false)
  /** The next scheduled pass. Guarded by `this` */
  private var next: Option[ScheduledFuture[?]] = None

  private def settled(): ObjectReader = client.settledReaderBy(options.ioTimeout.fromNow)

  /** For walks of whole trees: every page read is settled and bounded by `ioTimeout` of its own */
  private val walking: ObjectReader = new SettledPerRead(client, options.ioTimeout)

  private def tree(key: Key, reader: ObjectReader): TieredKeyValueList =
    index.tree(key, Some(reader))

  private def writes(key: Key): TieredKeyValueList = tree(key, client.withReadTimeout(options.ioTimeout))

  private def retrying[T](attempt: Int => Future[T]): Future[T] = LeaseManager.retrying(client, options.ioTimeout)(attempt)

  /** One fenced commit attempt: the fence is shared-locked, and an abort caused by a moved fence is `WriterFenced` */
  private def fenced(prepare: Transaction => Future[Unit]): Future[Unit] =
    table.guarded(Some(fence))(client.transact: tx =>
      fence.guard(tx)
      prepare(tx))

  // ---- Periodic passes ----

  /** Runs a pass now, then one `reclaimInterval` after each pass ends, so passes never overlap. A failed pass is
    * logged and the next one runs as usual, except that a pass failing `WriterFenced` stops the passes: the writer
    * lost the lock for good. A second call does nothing; after `stop` it does nothing
    */
  def start(): Unit =
    if started.compareAndSet(false, true) then schedule(0L)

  /** Stops scheduling passes. Idempotent; does not wait for a pass in flight, which fails `WriterFenced` once the lock
    * is released. Nothing depends on it running: a crashed writer's passes stop with it
    */
  def stop(): Unit =
    stopped.set(true)
    synchronized:
      next.foreach(_.cancel(false))
      next = None

  /** True once the periodic passes have stopped: by `stop`, or after a pass found the writer fenced */
  private[lucene] def isStopped: Boolean = stopped.get()

  private def schedule(delayMillis: Long): Unit = synchronized:
    if !stopped.get() then
      next = Some(Reclaimer.timer.schedule((() => pass()): Runnable, delayMillis, TimeUnit.MILLISECONDS))

  private def pass(): Unit =
    if !stopped.get() then
      val run =
        try runOnce()
        catch case NonFatal(e) => Future.failed(e)
      run.onComplete:
        case Success(report) =>
          logger.debug(s"Reclaim pass of ${index.name}: $report")
          schedule(options.reclaimInterval.toMillis)
        case Failure(e) if isFenced(e) =>
          // Every later pass would fail the same way: this writer lost the lock for good
          if !stopped.getAndSet(true) then
            logger.info(s"Reclaimer of ${index.name} stops: the writer lock was taken over or released")
        case Failure(e) =>
          if !stopped.get() then logger.warn(s"Reclaim pass of ${index.name} failed, retrying next interval: $e")
          schedule(options.reclaimInterval.toMillis)

  // ---- One pass ----

  /** One pass: removes expired leases, then works through the pending deletions, oldest first. A file whose step
    * fails is logged and left for the next pass, except that `WriterFenced` ends the pass with that failure.
    * `batchLimit` bounds the chunk batches freed per file (tests stop a file in `Freeing` with it)
    */
  def runOnce(): Future[ReclaimReport] = runOnce(Int.MaxValue)

  /** `beforeLeaseRemoval` runs between reading an expired lease and deleting it, `afterLeases` once the pass has read
    * the leases it judges registrations by, `afterFiles` once every file was taken: tests change the leases there
    */
  private[impl] def runOnce(batchLimit: Int, afterLeases: () => Future[Unit] = () => Future.unit,
                            afterFiles: () => Future[Unit] = () => Future.unit,
                            beforeLeaseRemoval: () => Future[Unit] = () => Future.unit): Future[ReclaimReport] =
    // Taken before the leases are read, so a lease judged expired was expired when it was read
    val now = HLCTimestamp.now
    for
      all <- LeaseManager.readAll(index, walking)
      removed <- removeExpired(all, now, beforeLeaseRemoval)
      leases <- LeaseManager.readAll(index, walking)
      _ <- afterLeases()
      entries <- pendingEntries(now)
      ctx = new Pass(leases, now)
      _ <- entries.foldLeft(Future.unit)((acc, e) => acc.flatMap(_ => reclaimFile(ctx, e._1, e._2, batchLimit)))
      _ <- afterFiles()
    yield ReclaimReport(ctx.freed, ctx.pinned, removed, ctx.failed)

  /** The leases snapshot of one pass and its counts. Passes run their files one at a time */
  private final class Pass(@volatile var leases: Map[UUID, LeaseState], val now: HLCTimestamp):
    @volatile var freed = 0
    @volatile var pinned = 0
    @volatile var failed = 0

  /** The entries this pass takes, oldest first: every `Freeing` one, and the `Pending` ones deleted at least
    * `reclaimGrace` before `now`. Keys sort by deletion HLC, so the first young `Pending` entry ends them
    */
  private def pendingEntries(now: HLCTimestamp): Future[Vector[(Key, PendingEntry)]] =
    val found = ArrayBuffer.empty[(Key, PendingEntry)]
    tree(Keys.PendingTree, walking).foreach: (_, k, vs) =>
      found.synchronized(found += k -> PendingEntry.fromArray(vs.value.bytes))
      Future.unit
    .map: _ =>
      val sorted = found.synchronized(found.toVector).sortWith((a, b) => ByteArrayKeyOrdering.compare(a._1, b._1) < 0)
      val firstYoung = sorted.indexWhere((k, pe) => pe.phase == ReclaimPhase.Pending && Reclaimer.isYoung(k, now, options.reclaimGrace))
      val old = if firstYoung < 0 then sorted else sorted.take(firstYoung)
      // Entries after the first young one are younger still, but a Freeing one is continued whatever its age
      old ++ (if firstYoung < 0 then Vector.empty else sorted.drop(firstYoung).filter(_._2.phase == ReclaimPhase.Freeing))

  private def reclaimFile(ctx: Pass, key: Key, pe: PendingEntry, batchLimit: Int): Future[Unit] =
    val phase = pe.phase match
      case ReclaimPhase.Pending => settlePending(ctx, key, pe.entry)
      case ReclaimPhase.Freeing => Future.successful(Settled.Freeing)
    phase.flatMap:
      case Settled.Pinned =>
        ctx.pinned += 1
        Future.unit
      case Settled.Gone => Future.unit
      case Settled.Freeing =>
        freeChunks(key, pe.entry, batchLimit).map(done => if done then ctx.freed += 1)
    .recover:
      case e if !isFenced(e) =>
        ctx.failed += 1
        logger.warn(s"Reclaiming file ${pe.entry.fileId} of ${index.name} failed, retrying next pass: $e")

  private def isFenced(e: Throwable): Boolean = e match
    case _: WriterFenced => true
    case s: StopRetrying => isFenced(s.reason)
    case _ => false

  // ---- Leases ----

  /** Deletes each lease expired at `now`, at the revision read. Returns how many this call removed. A lease renewed
    * meanwhile is kept. Any other failure fails the pass: registrations are judged against the leases left
    */
  private def removeExpired(all: Map[UUID, LeaseState], now: HLCTimestamp,
                            beforeRemoval: () => Future[Unit]): Future[Int] =
    val expired = all.values.filter(l => LeaseManager.isExpired(l, now)).toList
    expired.foldLeft(Future.successful(0)): (acc, l) =>
      acc.flatMap(n => removeLease(l.instanceId, now, beforeRemoval).map(r => if r then n + 1 else n))

  /** Deletes the lease `id` at the revision read if it is expired at `now`. A renewal between the read and the delete
    * makes the delete fail `KeyNotAtRevision`; the next attempt reads again and finds it renewed (kept) or gone
    */
  private def removeLease(id: UUID, now: HLCTimestamp, beforeRemoval: () => Future[Unit]): Future[Boolean] =
    val key = Keys.leaseKey(id)
    val sent = new AtomicBoolean(false)
    LeaseManager.retryingUntil(client, options.ioTimeout.fromNow, s"after ${options.ioTimeout}",
      _.isInstanceOf[KeyNotAtRevision]): _ =>
      tree(Keys.LeasesTree, settled()).get(key).flatMap:
        case None => Future.successful(sent.get) // gone: by this call's attempt of unknown outcome, or by the owner's stop
        case Some(vs) if !LeaseManager.isExpired(LeaseState.fromArray(vs.value.bytes), now) =>
          Future.successful(false) // renewed since it was read
        case Some(vs) =>
          beforeRemoval().flatMap: _ =>
            sent.set(true)
            fenced: tx =>
              given Transaction = tx
              writes(Keys.LeasesTree).prepareUpdates(Nil, Nil, deletesAtRevision = List(key -> vs.revision))
            .map(_ => true)
            .recoverWith:
              case e: KeyNotAtRevision =>
                // Certainly not committed; the key was seen just now, so no earlier attempt removed it either
                sent.set(false)
                Future.failed(e)

  /** The leases to judge `state`'s registrations by. A key of an instance missing from the snapshot may be a new
    * instance's: the leases are read again, after `state` was read, so its lease (inserted before it registers) shows
    */
  private def leasesFor(ctx: Pass, state: KeyValueObjectState): Future[Map[UUID, LeaseState]] =
    if state.contents.keysIterator.forall(k => ctx.leases.contains(Keys.parseReaderKey(k)._1)) then
      Future.successful(ctx.leases)
    else
      LeaseManager.readAll(index, walking).map: fresh =>
        ctx.leases = fresh
        fresh

  // ---- Phase Pending ----

  private enum Settled:
    case Pinned, Freeing, Gone

  /** Removes the stale registrations of a `Pending` file; if none is left, frees its readers object and moves the
    * entry to `Freeing` in one transaction. Every attempt re-reads, so after an unknown outcome it finds the entry in
    * `Freeing` (the free committed) or the stale keys gone (the removal committed). After removing stale keys it
    * looks again, as after a collision; the whole is bounded by `ioTimeout`, after which the file waits for the next
    * pass
    */
  private def settlePending(ctx: Pass, key: Key, entry: FileEntry): Future[Settled] =
    LeaseManager.retryingUntil(client, options.ioTimeout.fromNow, s"settling pending file ${entry.fileId}",
      _ == Reclaimer.LookAgain): _ =>
      pendingStep(ctx, key, entry).map(_.getOrElse(throw Reclaimer.LookAgain))

  /** One look at the file: `None` after removing stale keys, else what it settled at */
  private def pendingStep(ctx: Pass, key: Key, entry: FileEntry): Future[Option[Settled]] =
    val reader = settled()
    tree(Keys.PendingTree, reader).get(key).flatMap:
      case None => Future.successful(Some(Settled.Gone))
      case Some(pvs) if PendingEntry.fromArray(pvs.value.bytes).phase == ReclaimPhase.Freeing =>
        Future.successful(Some(Settled.Freeing))
      case Some(pvs) =>
        reader.read(entry.readers).transformWith:
          case Failure(i: InvalidObject) if i.provesDeletion =>
            // Only the free deletes it, and the free moves the entry to Freeing in the same transaction
            Future.failed(StopRetrying(new IOException(
              s"The readers object of pending file ${entry.fileId} is gone while its entry is still Pending")))
          case Failure(e) => Future.failed(e)
          case Success(state) =>
            leasesFor(ctx, state).flatMap: leases =>
              val stale = state.contents.filter((k, _) => Reclaimer.staleRegistration(k, leases, ctx.now))
              if stale.nonEmpty then
                removeRegistrations(entry, stale).map(_ => None)
              else if state.contents.nonEmpty then
                Future.successful(Some(Settled.Pinned))
              else
                free(key, pvs, entry, state).map(_ => Some(Settled.Freeing))

  /** Deletes `stale` keys, each at the revision read: a key changed meanwhile aborts it, and the retry re-reads */
  private def removeRegistrations(entry: FileEntry, stale: Map[Key, ValueState]): Future[Unit] =
    fenced: tx =>
      tx.update(entry.readers, None, None,
        stale.iterator.map((k, vs) => KeyValueUpdate.KeyRevision(k, vs.revision)).toList,
        stale.keysIterator.map(Delete(_)).toList)
      Future.unit

  /** Frees the empty readers object under a lock on its empty content, so a registration that got in first aborts
    * it, and moves the pending entry to `Freeing`. The refcount change is the pin
    */
  private def free(key: Key, pvs: ValueState, entry: FileEntry, state: KeyValueObjectState): Future[Unit] =
    fenced: tx =>
      given Transaction = tx
      tx.update(entry.readers, None, Some(KeyValueUpdate.FullContentLock(Nil)), Nil, Nil)
      tx.setRefcount(entry.readers, state.refcount, state.refcount.update(0))
      writes(Keys.PendingTree).prepareUpdates(
        List(TKVLInsert(key, Value(PendingEntry(entry, ReclaimPhase.Freeing).toArray), requiredRevision = Some(pvs.revision))), Nil)

  // ---- Phase Freeing ----

  /** Frees the file's chunks, `reclaimBatch` per transaction, at most `batchLimit` batches. True when the batch that
    * freed the last chunks deleted the pending entry
    */
  private def freeChunks(key: Key, entry: FileEntry, batchLimit: Int): Future[Boolean] =
    if batchLimit <= 0 then
      Future.successful(false)
    else
      freeBatch(key, entry).flatMap: done =>
        if done then Future.successful(true)
        else freeChunks(key, entry, batchLimit - 1)

  /** Frees up to `reclaimBatch` of the chunks left and deletes their chunk keys; with the last ones it deletes the
    * pending entry. Every attempt re-reads the chunk keys, so one of unknown outcome that committed is not repeated.
    * True when the pending entry is gone
    */
  private def freeBatch(key: Key, entry: FileEntry): Future[Boolean] =
    retrying: _ =>
      val reader = settled()
      tree(Keys.PendingTree, reader).get(key).flatMap:
        case None => Future.successful(true)
        case Some(pvs) =>
          remainingChunks(entry.fileId).flatMap: chunks =>
            val batch = chunks.take(options.reclaimBatch)
            val last = chunks.length <= options.reclaimBatch
            Future.sequence(batch.map((_, vs) => Reclaimer.refcountOf(DataObjectPointer(vs.value.bytes), reader))).flatMap: refcounts =>
              fenced: tx =>
                given Transaction = tx
                batch.zip(refcounts).foreach:
                  case ((_, vs), Some(rc)) => tx.setRefcount(DataObjectPointer(vs.value.bytes), rc, rc.update(0))
                  case (_, None) => () // already freed: only its key is left to delete
                if refcounts.exists(_.isDefined) then tx.deferAllocationRelease()
                val chunkDeletes =
                  if batch.isEmpty then Future.unit
                  else writes(Keys.ChunksTree).prepareUpdates(Nil, Nil,
                    deletesAtRevision = batch.map((k, vs) => k -> vs.revision).toList)
                chunkDeletes.flatMap: _ =>
                  if last then
                    writes(Keys.PendingTree).prepareUpdates(Nil, Nil, deletesAtRevision = List(key -> pvs.revision))
                  else Future.unit
              .map(_ => last)

  private def remainingChunks(fileId: UUID): Future[Vector[(Key, ValueState)]] =
    val (lo, hi) = Keys.chunkRange(fileId)
    val found = ArrayBuffer.empty[(Key, ValueState)]
    tree(Keys.ChunksTree, walking).foreachInRange(lo, hi, (_, k, vs) =>
      found.synchronized(found += k -> vs)
      Future.unit
    ).map(_ => found.synchronized(found.toVector).sortWith((a, b) => ByteArrayKeyOrdering.compare(a._1, b._1) < 0))

object Reclaimer:
  /** A `Pending` file's stale registrations were removed: look at it again */
  private object LookAgain extends Exception("stale registrations removed") with scala.util.control.NoStackTrace

  /** The name of the timer thread below, which outlives every directory (crash-only: nothing stops it) */
  val ThreadName = "lucene-aspen-reclaimer"

  /** Fires the passes of every reclaimer of the process; the passes themselves run on their execution context */
  private lazy val timer: ScheduledExecutorService = Executors.newSingleThreadScheduledExecutor: r =>
    val t = new Thread(r, ThreadName)
    t.setDaemon(true)
    t

  /** True iff the pending entry `key` was deleted less than `grace` before `now` */
  private[impl] def isYoung(key: Key, now: HLCTimestamp, grace: FiniteDuration): Boolean =
    val deletedAt = HLCTimestamp(ByteBuffer.wrap(key.bytes).getLong)
    (now - deletedAt) < grace

  /** The object's refcount, or `None` if it was freed already */
  private[impl] def refcountOf(p: ObjectPointer, reader: ObjectReader)(using ExecutionContext): Future[Option[ObjectRefcount]] =
    reader.readMetadata(p).map(m => Some(m.refcount)).recover:
      case i: InvalidObject if i.provesDeletion => None

  /** True iff the registration `key` cannot be a live open: its instance has no lease, its lease is expired at `now`
    * (by the lease's own expiry), or its sequence is below the lease's open floor
    */
  def staleRegistration(key: Key, leases: Map[UUID, LeaseState], now: HLCTimestamp): Boolean =
    val (id, seq) = Keys.parseReaderKey(key)
    leases.get(id) match
      case None => true
      case Some(l) => LeaseManager.isExpired(l, now) || seq < l.openFloor
