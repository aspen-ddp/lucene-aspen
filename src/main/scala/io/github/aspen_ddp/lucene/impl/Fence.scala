package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.client.{AspenClient, StopRetrying, Transaction}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, KeyAlreadyExists, ObjectRevision, Value}
import io.github.aspen_ddp.lucene.{AspenIndex, DirectoryOptions, LockHeldElsewhere, LockSuperseded, WriterFenced}
import org.apache.lucene.store.{AlreadyClosedException, Lock, LockObtainFailedException}

import scribe.Logging

import java.util.concurrent.ConcurrentHashMap
import scala.jdk.CollectionConverters.*
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.{ExecutionContext, Future}

/** A held lock: the fence object, the revision the holder's takeover left it at, and the epoch it wrote */
final case class FenceHolder(pointer: DataObjectPointer, revision: ObjectRevision, epoch: Long):
  /** Makes `tx` commit only while the fence is still at the holder's revision: a holder that was taken over aborts */
  def guard(tx: Transaction): Unit = tx.sharedLockRevision(pointer, revision)

/** Writer locks, each a fence object as in amoeba-disk: a takeover overwrites it with the next epoch, so every
  * transaction of the previous holder that shared-locks the fence revision it took aborts. See "Writing and
  * committing" in docs/Design.md
  */
object Fence extends Logging:
  /** Takes the lock `lockName` of `index`, creating its fence and locks-tree entry on first use. The fence's stored
    * token orders takeovers three ways. A fence whose token is above `token` is never taken: the call fails
    * `LockSuperseded`, whether the fence is released or not, whatever its owner's lease, and with `reclaimOwn`. A
    * fence whose token is below `token` is taken at once, with no lease read. A fence at an equal token is allowed
    * when it is `released`, the owner's lease is absent or expired (by its own stored expiry), or `reclaimOwn` is set
    * and the owner is this instance; otherwise fails `LockObtainFailedException`. Token 0, the default, orders
    * nothing: every takeover is then an equal-token one. The takeover stores `token`, and releasing keeps it. The
    * caller sets `reclaimOwn` only when it holds no live lock of that name, so a fence this instance left
    * unreleased (a failed release) is not wedged until the process stops. Every takeover bumps the epoch, so a stale
    * holder of the old revision is fenced. Every read is settled and the whole call is bounded by `options.ioTimeout`.
    * An instance whose lease is lost (`isLost`: the reclaimer may have removed it) fails `LockObtainFailedException`
    * at once: a fence it owned would be free for anyone to take
    */
  def obtain(index: AspenIndex, lockName: String, leases: LeaseManager, options: DirectoryOptions,
             reclaimOwn: Boolean = false, token: Long = 0)(using ExecutionContext): Future[FenceHolder] =
    val client = index.client
    val deadline = options.ioTimeout.fromNow
    val settled = client.settledReaderBy(deadline)
    // Settled, so the entry a racing first use inserted shows once its insert has made ours fail KeyAlreadyExists
    val locks = index.tree(Keys.LocksTree, Some(settled))
    val key = Keys.lockKey(lockName)

    // The revision each takeover sent by this call leaves the fence at if it commits. A fence at one of them is this
    // call's own takeover, which committed after reporting an unknown outcome
    val sent = ConcurrentHashMap.newKeySet[ObjectRevision]()

    def locate(): Future[DataObjectPointer] =
      LeaseManager.retryingUntil(client, deadline, s"after ${options.ioTimeout}", _ == LookAgain): _ =>
        locks.get(key).flatMap:
          case Some(vs) => Future.successful(DataObjectPointer(vs.value.bytes))
          case None =>
            // A racing first use makes the insert abort; the retry then reads the winner's entry
            index.metadataAllocator.flatMap: alloc =>
              client.transact: tx =>
                given Transaction = tx
                tx.replaySafe("a replay after the entry exists aborts on its requireDoesNotExist; locks are never removed")
                alloc.allocateDataObject(DataBuffer(FenceState.Initial.toArray)).flatMap: ptr =>
                  locks.prepareUpdates(List(TKVLInsert(key, Value(ptr.toArray), requireDoesNotExist = true)), Nil)
                    .map(_ => ptr)
              .recoverWith:
                // The entry became visible between the read above and the insert's own read of the node: read again
                case _: KeyAlreadyExists => Future.failed(LookAgain)

    def takeover(ptr: DataObjectPointer): Future[FenceHolder] =
      LeaseManager.retrying(client, options.ioTimeout): _ =>
        settled.read(ptr).flatMap: state =>
          val current = FenceState.fromArray(state.data.getByteArray)
          if sent.contains(state.revision) then
            Future.successful(FenceHolder(ptr, state.revision, current.epoch))
          else if current.token > token then
            Future.failed(StopRetrying(new LockSuperseded(
              s"Lock $lockName of index ${index.name} was taken with token ${current.token}, above $token")))
          else
            (if token > current.token then Future.successful(true) else canTake(current)).flatMap: allowed =>
              if !allowed then
                Future.failed(StopRetrying(new LockHeldElsewhere(
                  s"Lock $lockName of index ${index.name} is held by ${current.owner} (epoch ${current.epoch})")))
              else
                client.transact: tx =>
                  val next = FenceState(current.epoch + 1, leases.instanceId, released = false, token)
                  tx.overwrite(ptr, state.revision, DataBuffer(next.toArray))
                  sent.add(tx.revision)
                  Future.successful(FenceHolder(ptr, tx.revision, next.epoch))

    def canTake(current: FenceState): Future[Boolean] =
      if current.released || (reclaimOwn && current.owner == leases.instanceId) then
        Future.successful(true)
      else
        // Taken before the leases are read, so a lease judged expired was expired when it was read
        val now = io.github.aspen_ddp.aspen.common.HLCTimestamp.now
        LeaseManager.readAll(index, settled).map: all =>
          all.get(current.owner).forall(l => LeaseManager.isExpired(l, now))

    if leases.isLost then
      Future.failed(new LockObtainFailedException(
        s"Lock $lockName of index ${index.name}: this instance's lease is lost, so it cannot hold a lock"))
    else
      locate().flatMap: ptr =>
        takeover(ptr).recoverWith:
          case e =>
            // A takeover that was sent may have committed: release it, or the fence stays owned by this instance, at a
            // revision no holder knows, and nobody else can take it until this process stops
            val revisions = sent.asScala.toSet
            if revisions.isEmpty then Future.failed(e)
            else releaseIfAt(client, ptr, revisions, options).transformWith(_ => Future.failed(e))

  /** The lock entry exists though the read before the insert did not find it: read it again */
  private object LookAgain extends Exception("lock entry inserted meanwhile") with scala.util.control.NoStackTrace

  /** Marks the fence released if it is at one of `revisions`; a fence at any other revision is left alone. Failures are
    * logged, not thrown: a fence left unreleased costs other instances a wait for the lease to expire, while this
    * instance may take it again at once (`reclaimOwn`)
    */
  private[impl] def releaseIfAt(client: AspenClient, ptr: DataObjectPointer, revisions: Set[ObjectRevision],
                                options: DirectoryOptions)(using ExecutionContext): Future[Unit] =
    val settled = client.settledReaderBy(options.ioTimeout.fromNow)
    LeaseManager.retrying(client, options.ioTimeout): _ =>
      settled.read(ptr).flatMap: state =>
        if !revisions.contains(state.revision) then
          Future.unit
        else
          val current = FenceState.fromArray(state.data.getByteArray)
          client.transact: tx =>
            tx.overwrite(ptr, state.revision, DataBuffer(current.copy(released = true).toArray))
            Future.unit
    .recover:
      case e => logger.warn(s"Could not release a fence after a failed takeover, it expires with the lease: $e")

/** The Lucene lock over a held fence. `ensureValid` is how a writer finds out that it was fenced; `close` releases */
final class AspenLock(holder: FenceHolder, index: AspenIndex, leases: LeaseManager, options: DirectoryOptions,
                      beforeRelease: () => Unit = () => ())
                     (using ExecutionContext) extends Lock:
  private val closed = new AtomicBoolean(false)
  private val client = index.client

  /** Throws `WriterFenced` once the fence moved on or this instance's lease may have been reclaimed, `IOException`
    * when that cannot be told within `ioTimeout`
    */
  override def ensureValid(): Unit =
    if closed.get() then throw new AlreadyClosedException("Lock instance already released")
    if leases.isLost then throw new WriterFenced("The instance's lease is lost, so the writer lock may have been taken over")
    val state = Blocking.await(client.settledReaderBy(options.ioTimeout.fromNow).read(holder.pointer),
      options.ioTimeout + options.ioTimeout, "reading the writer lock's fence")
    if state.revision != holder.revision then
      throw new WriterFenced(s"The writer lock was taken over by another writer (epoch ${FenceState.fromArray(state.data.getByteArray).epoch})")

  /** Marks the fence released if it is still as this holder left it, so the next writer need not wait out the lease. A
    * fence that moved on already (taken over) is left alone. A second close does nothing
    */
  override def close(): Unit =
    if closed.compareAndSet(false, true) then
      beforeRelease()
      Blocking.await(release(), options.ioTimeout + options.ioTimeout, "releasing the writer lock")

  private def release(): Future[Unit] =
    val settled = client.settledReaderBy(options.ioTimeout.fromNow)
    LeaseManager.retrying(client, options.ioTimeout): _ =>
      // After an aborted or unknown attempt the read says whether the fence moved: by this release or by a takeover
      settled.read(holder.pointer).flatMap: state =>
        if state.revision != holder.revision then
          Future.unit
        else
          val current = FenceState.fromArray(state.data.getByteArray)
          client.transact: tx =>
            tx.overwrite(holder.pointer, holder.revision, DataBuffer(current.copy(released = true).toArray))
            Future.unit
