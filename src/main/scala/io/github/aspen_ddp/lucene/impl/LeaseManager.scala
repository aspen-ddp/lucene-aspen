package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.aspen.client.tkvl.{TKVLInsert, TieredKeyValueList}
import io.github.aspen_ddp.aspen.client.{AspenClient, InvalidObject, ObjectReader, StopRetrying, Transaction, TransactionAborted}
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.objects.{Delete, Insert, KeyValueObjectPointer, Value}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, SharedKeyGuard}
import io.github.aspen_ddp.lucene.{AspenIndex, DirectoryOptions, NoSuchIndex}
import scribe.Logging

import java.nio.file.NoSuchFileException
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.{Executors, ScheduledExecutorService, TimeUnit}
import scala.collection.mutable
import scala.jdk.CollectionConverters.*
import scala.concurrent.duration.{Deadline, FiniteDuration}
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

/** One open of a file, held until `unregister`. `generation` is the lease generation it was made under */
final case class Registration(fileId: UUID, readers: KeyValueObjectPointer, seq: Long, generation: Long)

/** The lease of one directory instance, and its registrations in files' readers objects. See "Deletion and reader
  * leases" in docs/Design.md.
  *
  * Invariant: a sequence number is in `open` before its key insert is sent and leaves it only after its key delete
  * has committed (or the insert is known never to have committed), and every renewal computes the open floor from
  * `open` under `lock`. So the floor never rises above a key that may exist.
  */
final class LeaseManager(index: AspenIndex, options: DirectoryOptions, monotonicNanos: () => Long = System.nanoTime)
                        (using ec: ExecutionContext) extends Logging:

  val instanceId: UUID = UUID.randomUUID()

  private val client = index.client
  /** Every read waits at most `ioTimeout` */
  private val reader: ObjectReader = client.withReadTimeout(options.ioTimeout)
  private val leases: TieredKeyValueList =
    index.tree(Keys.LeasesTree, Some(reader))
  private val leaseKey = Keys.leaseKey(instanceId)

  /** Guards every field below it */
  private val lock = new Object
  private val open = mutable.TreeSet.empty[Long]
  private var nextSeq = 0L
  private val perFile = mutable.Map.empty[UUID, FileRegistration]
  /** Tail of each file id's queue of register/unregister operations, which run one at a time per file */
  private val queues = mutable.Map.empty[UUID, Future[Unit]]

  /** Guarded by `lock`, so a registration reads it consistently with the re-insert that bumps it */
  private var generationValue = 0L
  /** Set when a renewal found the lease key gone; the next successful renewal then bumps the generation. Under `lock` */
  private var bumpDue = false
  /** Starts at construction, so a manager not yet started is not lost (it holds no lease, and nothing depends on it) */
  @volatile private var lastRenewalStartNanos = monotonicNanos()
  @volatile private var stopped = false
  private val renewing = new AtomicBoolean(false)
  /** Serialises renewals, so a renewal's floor cannot be overtaken by an older one */
  private var renewalTail: Future[Unit] = Future.unit
  private var scheduler: Option[ScheduledExecutorService] = None

  private case class FileRegistration(seq: Long, count: Int, generation: Long)

  private val registrationCommitsSent = new java.util.concurrent.atomic.AtomicLong
  /** Registration commits sent so far, retries included: lets tests see that registrations did not collide */
  private[impl] def registrationCommits: Long = registrationCommitsSent.get

  /** Tests: runs between a lease insert's read of the index state and its transaction */
  @volatile private[lucene] var beforeLeaseInsert: () => Future[Unit] = () => Future.unit

  /** Tests: runs at the start of each renewal attempt, after its check that the manager is not stopped */
  @volatile private[impl] var beforeRenewalAttempt: () => Future[Unit] = () => Future.unit

  def generation: Long = lock.synchronized(generationValue)

  /** True when no renewal began successfully within `leaseExpiry`: the reclaimer may have removed the lease */
  def isLost: Boolean = monotonicNanos() - lastRenewalStartNanos > options.leaseExpiry.toNanos

  /** Inserts the lease key, then renews it every `leaseRenewInterval` on a daemon thread. The insert counts as a
    * renewal, so `stop` waits for it
    */
  def start(): Future[Unit] =
    val started = monotonicNanos()
    val inserted = lock.synchronized:
      val r = renewalTail.transformWith(_ => insertLease())
      renewalTail = r.transform(_ => Success(()))
      r
    inserted.map: _ =>
      lastRenewalStartNanos = started
      lock.synchronized:
        if !stopped then
          val s = Executors.newSingleThreadScheduledExecutor: r =>
            val t = new Thread(r, s"lease-renewal-$instanceId")
            t.setDaemon(true)
            t
          scheduler = Some(s)
          val ms = options.leaseRenewInterval.toMillis
          s.scheduleWithFixedDelay(() => scheduledRenewal(), ms, ms, TimeUnit.MILLISECONDS)

  private def scheduledRenewal(): Unit =
    // A renewal still in flight (slow cluster) is not queued behind: its successor is the next tick
    if !stopped && renewing.compareAndSet(false, true) then
      try
        renewNow().onComplete: r =>
          renewing.set(false)
          r.failed.foreach(e => logger.warn(s"Lease renewal of $instanceId failed, retrying next interval: $e"))
      catch
        case e: Throwable =>
          renewing.set(false)
          logger.warn(s"Lease renewal of $instanceId failed, retrying next interval: $e")

  /** Stops renewing and deletes the lease key, once every renewal already begun has finished: a renewal begun after
    * the stop does nothing, so none can re-insert the key after the delete. Best effort: the lease expires on its own
    * if the delete fails
    */
  def stop(): Future[Unit] =
    stopRenewing()
    val inFlight = lock.synchronized(renewalTail)
    val deleteLease = inFlight.flatMap: _ =>
      retrying(): _ =>
        leases.get(leaseKey).flatMap:
          case None => Future.unit
          case Some(vs) =>
            client.transact: tx =>
              given Transaction = tx
              leases.prepareUpdates(Nil, Nil, deletesAtRevision = List(leaseKey -> vs.revision))
    deleteLease.recover:
      case e => logger.warn(s"Lease of $instanceId was not removed on stop, it will expire: $e")

  /** Stops renewing without deleting the lease or any registration, as a crash does, so the lease expires. `stop`
    * begins with it; tests call it alone
    */
  private[lucene] def stopRenewing(): Unit =
    stopped = true
    lock.synchronized:
      scheduler.foreach(_.shutdownNow())
      scheduler = None

  /** Tests: stops the scheduled renewals but still allows `renewNow`, for a reader whose renewal is merely late */
  private[lucene] def pauseRenewal(): Unit =
    lock.synchronized:
      scheduler.foreach(_.shutdownNow())
      scheduler = None

  // ---- Leases ----

  private def leaseValue(): Value =
    val floor = lock.synchronized(open.headOption.getOrElse(nextSeq))
    Value(LeaseState(instanceId, options.holder, HLCTimestamp.now, floor, options.leaseExpiry).toArray)

  private def insertLease(): Future[Unit] =
    retrying(): _ =>
      leases.get(leaseKey).flatMap:
        case Some(_) => Future.unit // an earlier attempt of unknown outcome committed
        case None => insertLeaseKey(leases)

  /** Inserts the lease key while the index is `Active`; fails `NoSuchIndex` once it is `Deleting` or freed. The insert
    * guards the `state` key at the revision read, which the change to `Deleting` writes: an insert racing that change
    * aborts, and the retry reads `Deleting`. One that commits first is seen by the delete's check after its change
    */
  private def insertLeaseKey(leases: TieredKeyValueList): Future[Unit] =
    reader.read(index.root).recoverWith:
      case i: InvalidObject if i.provesDeletion => Future.failed(StopRetrying(new NoSuchIndex(index.name)))
    .flatMap: root =>
      val state = root.contents(Keys.RootState)
      if IndexState.fromArray(state.value.bytes) == IndexState.Deleting then
        Future.failed(StopRetrying(new NoSuchIndex(index.name)))
      else
        beforeLeaseInsert().flatMap: _ =>
          client.transact: tx =>
            given Transaction = tx
            // A lease insert replayed after `stop` leaves a lease that nothing renews, which expires
            tx.replaySafe("a lease replayed after stop is never renewed and expires")
            tx.guardKeys(index.root, None, List(SharedKeyGuard.Item.Present(Keys.RootState, state.revision)))
            leases.prepareUpdates(List(TKVLInsert(leaseKey, leaseValue(), requireDoesNotExist = true)), Nil)

  /** Renews the lease key now. A renewal that follows another waits for it */
  def renewNow(): Future[Unit] =
    val run = lock.synchronized:
      val r = renewalTail.transformWith(_ => renew())
      renewalTail = r.transform(_ => Success(()))
      r
    run

  private def renew(): Future[Unit] =
    val started = monotonicNanos()
    retrying(): _ =>
      if stopped then throw StopRetrying(new IllegalStateException("stopped"))
      beforeRenewalAttempt().flatMap(_ => leases.get(leaseKey)).flatMap:
        case Some(vs) =>
          client.transact: tx =>
            given Transaction = tx
            // The key's revision is the pin; the floor is read after it, so it covers every sequence taken so far
            leases.prepareUpdates(List(TKVLInsert(leaseKey, leaseValue(), requiredRevision = Some(vs.revision))), Nil)
        case None =>
          // The reclaimer removed the lease as expired: registrations of earlier generations are tainted
          lock.synchronized { bumpDue = true }
          insertLeaseKey(leases)
    .map: _ =>
      // A successful renewal with the flag set means the re-inserted lease exists (this call's insert committed, or an
      // earlier one did). Only now may a registration be made under the new generation
      lock.synchronized:
        if bumpDue then
          bumpDue = false
          generationValue += 1
      lastRenewalStartNanos = started

  // ---- Registrations ----

  def register(entry: FileEntry): Future[Registration] =
    serialised(entry.fileId):
      val existing = lock.synchronized:
        perFile.get(entry.fileId).map: r =>
          perFile(entry.fileId) = r.copy(count = r.count + 1)
          r
      existing match
        case Some(r) => Future.successful(Registration(entry.fileId, entry.readers, r.seq, r.generation))
        case None =>
          val (seq, gen) = lock.synchronized:
            val s = nextSeq
            nextSeq += 1
            open += s // before the insert is sent
            (s, generationValue)
          insertKey(entry.readers, seq, entry.fileId).transform:
            case Success(_) =>
              lock.synchronized(perFile(entry.fileId) = FileRegistration(seq, 1, gen))
              Success(Registration(entry.fileId, entry.readers, seq, gen))
            case Failure(e) => Failure(asIOException(e))

  /** Inserts `readerKey(instanceId, seq)`. On failure the sequence leaves the open set only if its key cannot exist */
  private def insertKey(readers: KeyValueObjectPointer, seq: Long, fileId: UUID): Future[Unit] =
    val key = Keys.readerKey(instanceId, seq)
    // How each commit that was sent ended, when it failed. Failed reads sent nothing and are not recorded
    val sendFailures = new java.util.concurrent.ConcurrentLinkedQueue[Throwable]
    retrying(): _ =>
      reader.read(readers).flatMap: state =>
        if state.contents.contains(key) then
          Future.unit // an earlier attempt of unknown outcome committed
        else
          registrationCommitsSent.incrementAndGet()
          client.transact: tx =>
            tx.replaySafe("a registration replayed after its close is below the instance's open floor, and the reclaimer removes it")
            tx.update(readers, None, None, List(KeyValueUpdate.DoesNotExist(key)), List(Insert(key, Array.emptyByteArray)))
            Future.unit
          .transform:
            case Failure(e) =>
              sendFailures.add(e)
              Failure(e)
            case ok => ok
    .recoverWith:
      case e =>
        val mayHaveCommitted = LeaseManager.mayHaveCommitted(sendFailures.asScala.toList)
        val gone = freed(e, readers, fileId)
        if gone.isDefined || !mayHaveCommitted then
          lock.synchronized(open -= seq)
        else
          // The key may exist: keep the sequence open, so the floor stays below it
          logger.warn(s"Registration $seq of $instanceId in $fileId failed with its outcome unknown: $e")
        Future.failed(gone.getOrElse(e))

  private def freed(e: Throwable, readers: KeyValueObjectPointer, fileId: UUID): Option[Throwable] = e match
    case i: InvalidObject if i.provesDeletion => Some(new NoSuchFileException(fileId.toString, null, "file was deleted"))
    case s: StopRetrying => freed(s.reason, readers, fileId)
    case _ => None

  def unregister(r: Registration): Future[Unit] =
    serialised(r.fileId):
      val last = lock.synchronized:
        perFile.get(r.fileId) match
          case Some(f) if f.count > 1 =>
            perFile(r.fileId) = f.copy(count = f.count - 1)
            false
          case Some(_) =>
            perFile -= r.fileId
            true
          case None => false
      if !last then
        Future.unit
      else
        deleteKey(r.readers, r.seq).map: _ =>
          lock.synchronized { open -= r.seq; () } // only after the delete committed
        .recoverWith:
          case e =>
            // The key may still exist: the sequence stays open, so the floor stays below it
            logger.warn(s"Unregistration of ${r.seq} of $instanceId in ${r.fileId} failed, it stays held: $e")
            Future.failed(asIOException(e))

  private def deleteKey(readers: KeyValueObjectPointer, seq: Long): Future[Unit] =
    val key = Keys.readerKey(instanceId, seq)
    retrying(): _ =>
      reader.read(readers).flatMap: state =>
        state.contents.get(key) match
          case None => Future.unit
          case Some(vs) =>
            client.transact: tx =>
              tx.update(readers, None, None, List(KeyValueUpdate.KeyRevision(key, vs.revision)), List(Delete(key)))
              Future.unit
    .recoverWith:
      case e: InvalidObject if e.provesDeletion => Future.unit // the readers object is gone, and the key with it

  /** Runs `body` after every earlier operation on `fileId` has finished */
  private def serialised[T](fileId: UUID)(body: => Future[T]): Future[T] =
    val result = lock.synchronized:
      val tail = queues.getOrElse(fileId, Future.unit)
      val r = tail.transformWith(_ => body)
      val next = r.transform(_ => Success(()))
      queues(fileId) = next
      next.onComplete: _ =>
        lock.synchronized:
          if queues.get(fileId).contains(next) then queues -= fileId
      r
    result

  private def asIOException(e: Throwable): Throwable = e match
    case io: java.io.IOException => io
    case other => new java.io.IOException(s"Lease operation failed: $other", other)

  private def retrying[T]()(attempt: Int => Future[T]): Future[T] =
    LeaseManager.retrying(client, options.ioTimeout)(attempt)

object LeaseManager:
  /** Retries commits that collided or whose outcome is unknown, until `ioTimeout` has passed since the call (checked
    * before each attempt, each of which is itself bounded: reads by the read timeout, commits by Aspen's transaction
    * horizon). Any other failure, or the timeout, ends it with that failure, so no abandoned call keeps retrying.
    * An attempt ends the retrying early by throwing or failing with `StopRetrying`
    */
  private[lucene] def retrying[T](client: AspenClient, ioTimeout: FiniteDuration)
                               (attempt: Int => Future[T])(using ExecutionContext): Future[T] =
    retryingUntil(client, ioTimeout.fromNow, s"after $ioTimeout")(attempt)

  /** `retrying` until `deadline` rather than for `ioTimeout`, so that several retried steps share one bound. A failure
    * for which `alsoRetry` holds is retried as a collision is. `bound` describes the deadline in the timeout's message
    */
  private[impl] def retryingUntil[T](client: AspenClient, deadline: Deadline, bound: String,
                                     alsoRetry: Throwable => Boolean = _ => false)
                                    (attempt: Int => Future[T])(using ExecutionContext): Future[T] =
    var n = 0
    client.retryStrategy.retryUntilSuccessful((e: Throwable) =>
      if alsoRetry(e) then Future.unit else StopRetrying.unlessCollision(e)
    ):
      n += 1
      if n > 1 && deadline.isOverdue() then
        throw StopRetrying(new java.io.IOException(s"Timed out $bound"))
      attempt(n)
    .recoverWith:
      case e: StopRetrying => Future.failed(e.reason)

  /** Whether a registration insert may exist, given how each of its sent commits failed: only a definite abort says it
    * does not. An unknown outcome, or any other failure of a commit that was sent, may have committed. A deadline that
    * stops further attempts adds no outcome, so it never turns a possible commit into an impossible one
    */
  private[impl] def mayHaveCommitted(sendFailures: Seq[Throwable]): Boolean =
    sendFailures.exists(!_.isInstanceOf[TransactionAborted])

  /** Every lease of the index by instance id */
  def readAll(index: AspenIndex, reader: ObjectReader)(using ExecutionContext): Future[Map[UUID, LeaseState]] =
    val tree = index.tree(Keys.LeasesTree, Some(reader))
    val found = mutable.Map.empty[UUID, LeaseState]
    tree.foreach: (_, _, vs) =>
      val l = LeaseState.fromArray(vs.value.bytes)
      found.synchronized(found(l.instanceId) = l)
      Future.unit
    .map(_ => found.synchronized(found.toMap))

  /** True when the lease was last renewed more than its holder's own `leaseExpiry` before `now`. The judge's options
    * never enter into it, so instances with different expiries judge each other's leases alike
    */
  def isExpired(l: LeaseState, now: HLCTimestamp): Boolean = (now - l.renewedAt) > l.leaseExpiry
