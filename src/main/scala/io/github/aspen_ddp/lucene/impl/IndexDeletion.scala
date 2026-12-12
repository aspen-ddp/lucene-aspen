package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.registries.NamespacedUUIDRegistry
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, TieredKeyValueList}
import io.github.aspen_ddp.aspen.client.{AspenClient, InvalidObject, KeyValueObjectState, ObjectReader, StopRetrying,
  Transaction}
import io.github.aspen_ddp.aspen.common.{HLCTimestamp, Radicle}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Insert, Key, KeyValueObjectPointer, ObjectPointer,
  ObjectRevision}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import io.github.aspen_ddp.lucene.{AspenIndex, DirectoryOptions, IndexInUse, NoSuchIndex}

import java.io.IOException
import java.util.UUID
import scala.concurrent.duration.Deadline
import scala.util.{Failure, Success}
import java.util.concurrent.ConcurrentHashMap
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.{ExecutionContext, Future}

/** `AspenIndex.delete`. See "Closing and deleting an index" in docs/Design.md */
private[lucene] object IndexDeletion:

  /** The steps of a deletion, in order. `run` can stop after any of them, as a crash would */
  enum Phase:
    case Marked, Fences, Files, Trees, Done

  /** Every tree of the index root */
  private val TreeKeys = List(Keys.FilesTree, Keys.ChunksTree, Keys.PendingTree, Keys.LeasesTree, Keys.LocksTree)

  /** Deletes the index `name`, stopping after `until`. Test hooks: `afterCheck` runs between the lease check and the
    * mark (tests open a directory there), `afterRootRead` once the root's state was read, `beforeConfirm` before each
    * confirmation is sent.
    *
    * Another call may complete the deletion while this one runs, freeing what this one reads. A read that Aspen proves
    * freed makes this call start over once, for the index it first resolved: if the name is gone, or now names another
    * index (created after the other call removed the name), that index is gone and this call succeeds without touching
    * the new one; otherwise it finds what the other left (the name alone, which it removes) and succeeds, as a resume
    * does. The restart shares the first attempt's deadline for the change to `Deleting`
    */
  def run(client: AspenClient, name: String, force: Boolean, options: DirectoryOptions, until: Phase = Phase.Done,
          afterCheck: () => Future[Unit] = () => Future.unit, afterRootRead: () => Future[Unit] = () => Future.unit,
          beforeConfirm: () => Future[Unit] = () => Future.unit)(using ExecutionContext): Future[Unit] =
    val deletion = new Run(client, name, options, beforeConfirm)
    // The index the first attempt resolved the name to: a restart deletes only that one
    @volatile var resolved: Option[UUID] = None

    def steps(): Future[Unit] =
      client.getRegisteredId(AspenIndex.RegistryNamespace, name).transformWith:
        case Failure(_: NoSuchElementException) =>
          if resolved.isDefined then Future.unit else Future.failed(new NoSuchIndex(name))
        case Failure(e) => Future.failed(e)
        case Success(uuid) if resolved.exists(_ != uuid) => Future.unit // the name now names a new index
        case Success(uuid) =>
          resolved = Some(uuid)
          stepsFor(uuid)

    def stepsFor(uuid: UUID): Future[Unit] =
      for
        root <- client.getRegisteredKeyValueObject(uuid).map(Some(_)).recover:
          case _: NoSuchElementException => None // only the name is left: a crash between two of its removals
        state <- root.fold(Future.successful(None))(deletion.readRoot)
        _ <- afterRootRead()
        _ <- state match
          case None => if until == Phase.Done then deletion.finish(uuid, root) else Future.unit // the root was freed
          case Some(s) =>
            val index = new AspenIndex(client, name, uuid, s.pointer,
              IndexConfigRecord.fromArray(s.contents(Keys.RootConfig).value.bytes))
            deletion.markDeleting(index, s, force, afterCheck).flatMap(_ => deletion.free(index, uuid, until))
      yield ()
    steps().recoverWith:
      case e if provesFreed(e) =>
        // Freed under this call: by another call completing the deletion of the index it resolved
        steps()
    .recoverWith:
      case e: IOException => Future.failed(e)
      case e => Future.failed(new IOException(s"Deleting index $name failed: $e", e))

  /** True when `e`, or a cause of it, is Aspen proving that an object was freed */
  private def provesFreed(e: Throwable): Boolean = e match
    case null => false
    case i: InvalidObject => i.provesDeletion
    case s: StopRetrying => provesFreed(s.reason)
    case other => (other.getCause ne other) && provesFreed(other.getCause)

  private[lucene] final class Run(client: AspenClient, name: String, options: DirectoryOptions,
                                   beforeConfirm: () => Future[Unit] = () => Future.unit)(using ExecutionContext):

    private def settled(): ObjectReader = client.settledReaderBy(options.ioTimeout.fromNow)

    /** The change to `Deleting`, with its lease checks and every confirmation, mark and resume it cycles through, is
      * bounded by one `ioTimeout` from its start, shared by the restart `run` may make. A revert, which only undoes this
      * call's mark, has its own
      */
    private var markingBy: Option[Deadline] = None

    private def markingDeadline: Deadline = synchronized:
      if markingBy.isEmpty then markingBy = Some(options.ioTimeout.fromNow)
      markingBy.get

    private def markingReader(): ObjectReader = client.settledReaderBy(markingDeadline)

    private def marking[T](attempt: Int => Future[T]): Future[T] =
      LeaseManager.retryingUntil(client, markingDeadline, s"changing the state of index $name to Deleting")(attempt)

    private def retrying[T](attempt: Int => Future[T]): Future[T] = LeaseManager.retrying(client, options.ioTimeout)(attempt)

    /** The root's state, or `None` if it was freed */
    def readRoot(root: KeyValueObjectPointer): Future[Option[KeyValueObjectState]] =
      settled().read(root).map(Some(_)).recover:
        case i: InvalidObject if i.provesDeletion => None

    // ---- The change to Deleting ----

    /** Brings the index to a `Deleting` state this call may free. The rule (see "Closing and deleting an index" in
      * docs/Design.md): a call frees only after it wrote `Deleting` itself, either as the mark (`Active` to `Deleting`)
      * or as a confirmation (`Deleting` rewritten under the revision it observed). A non-forced call writes either only
      * after a settled lease read, begun after it observed the state, found no unexpired lease. Only the marker reverts,
      * and only at its mark's revision, so a confirmation and a revert exclude each other.
      *
      * Every lease insert guards the `state` key at the revision it read as `Active`: an insert after the mark aborts,
      * and one before it is seen by the check that follows it. The check before the mark only spares opens the mark in
      * the usual case of an index in use
      */
    def markDeleting(index: AspenIndex, root: KeyValueObjectState, force: Boolean,
                     afterCheck: () => Future[Unit]): Future[Unit] =
      IndexState.fromArray(root.contents(Keys.RootState).value.bytes) match
        case IndexState.Deleting => resume(index, force)
        case IndexState.Active =>
          for
            _ <- if force then Future.unit else refuseIfInUse(index)
            _ <- afterCheck()
            changed <- changeState(index)
            _ <- changed match
              case None => resume(index, force) // another call marked it
              case Some(_) if force => Future.unit
              case Some(mark) =>
                // The marker may skip confirming: only it can revert its mark
                refuseIfInUse(index).recoverWith:
                  case e: IndexInUse =>
                    // A directory came up between the check and the mark: it keeps the index. If a confirmation won
                    // instead, the confirming call frees it, and this call fails IndexInUse; unless the confirming
                    // call freed the root before this revert (or this check) read it: then this call starts over
                    // (see `run`), finds the index gone and succeeds
                    revert(index, mark).flatMap(_ => Future.failed(e))
          yield ()

    private def refuseIfInUse(index: AspenIndex): Future[Unit] =
      // Taken before the leases are read, so a lease judged expired was expired when it was read
      val now = HLCTimestamp.now
      LeaseManager.readAll(index, markingReader()).flatMap: leases =>
        val live = leases.values.count(l => !LeaseManager.isExpired(l, now))
        if live > 0 then Future.failed(new IndexInUse(name, live)) else Future.unit

    /** Writes `Deleting` under the revision read. The `state` key's revision after the change if this call made it,
      * `None` if another call did. A commit of unknown outcome is recognised by the key being at its revision
      */
    private[lucene] def changeState(index: AspenIndex): Future[Option[ObjectRevision]] =
      val sent = ConcurrentHashMap.newKeySet[ObjectRevision]()
      marking: _ =>
        markingReader().read(index.root).flatMap: root =>
          val vs = root.contents(Keys.RootState)
          if sent.contains(vs.revision) then
            Future.successful(Some(vs.revision))
          else if IndexState.fromArray(vs.value.bytes) == IndexState.Deleting then
            Future.successful(None)
          else
            client.transact: tx =>
              sent.add(tx.revision)
              tx.update(index.root, None, None, List(KeyValueUpdate.KeyRevision(Keys.RootState, vs.revision)),
                List(Insert(Keys.RootState, IndexState.Deleting.toArray)))
              Future.successful(Some(tx.revision))

    /** Confirms an index found `Deleting`: unless `force`, reads the leases after the state and fails `IndexInUse`
      * (leaving it `Deleting`: a resume never reverts) if one is unexpired; then rewrites `Deleting` under the revision
      * observed. A revert that wins makes it abort, and the retry finds `Active` and takes the marking path again. A
      * commit of unknown outcome is recognised by the key being at one of this call's revisions
      */
    private def resume(index: AspenIndex, force: Boolean): Future[Unit] =
      val sent = ConcurrentHashMap.newKeySet[ObjectRevision]()
      marking: _ =>
        markingReader().read(index.root).flatMap: root =>
          val vs = root.contents(Keys.RootState)
          if sent.contains(vs.revision) then
            Future.successful(None)
          else if IndexState.fromArray(vs.value.bytes) == IndexState.Active then
            Future.successful(Some(root)) // reverted
          else
            (if force then Future.unit else refuseIfInUse(index)).flatMap(_ => beforeConfirm()).flatMap: _ =>
              client.transact: tx =>
                sent.add(tx.revision)
                tx.update(index.root, None, None, List(KeyValueUpdate.KeyRevision(Keys.RootState, vs.revision)),
                  List(Insert(Keys.RootState, IndexState.Deleting.toArray)))
                Future.successful(None)
      .flatMap:
        case None => Future.unit
        case Some(active) => markDeleting(index, active, force, () => Future.unit)

    /** Writes `Active` back if the `state` key is still at `mark`, the revision this call's mark left it at. True if
      * this call reverted it (an attempt of unknown outcome is recognised by the key being at one of its revisions).
      * False if the key had moved on: a confirmation won, or an attempt of unknown outcome did revert it and another
      * call has marked the index since, before the re-read. Either way this call no longer holds a mark, and fails
      * `IndexInUse`
      */
    private[lucene] def revert(index: AspenIndex, mark: ObjectRevision): Future[Boolean] =
      val sent = ConcurrentHashMap.newKeySet[ObjectRevision]()
      retrying: _ =>
        settled().read(index.root).flatMap: root =>
          val rev = root.contents(Keys.RootState).revision
          if sent.contains(rev) then
            Future.successful(true)
          else if rev != mark then
            Future.successful(false)
          else
            client.transact: tx =>
              sent.add(tx.revision)
              tx.update(index.root, None, None, List(KeyValueUpdate.KeyRevision(Keys.RootState, mark)),
                List(Insert(Keys.RootState, IndexState.Active.toArray)))
              Future.successful(true)

    // ---- Freeing ----

    /** Frees the fences, then the files' objects, then the trees, then the root with the index's registrations. Each
      * step re-reads what is left, so after a crash or failure `delete` resumes from the `Deleting` state
      */
    def free(index: AspenIndex, uuid: UUID, until: Phase): Future[Unit] =
      def step(phase: Phase)(body: => Future[Unit]): Future[Unit] =
        if phase.ordinal <= until.ordinal then body else Future.unit
      for
        _ <- step(Phase.Fences)(freeFences(index))
        _ <- step(Phase.Files)(freeFiles(index))
        _ <- step(Phase.Trees)(freeTrees(index))
        _ <- step(Phase.Done)(finish(uuid, Some(index.root)))
      yield ()

    /** First, so a writer left open by a forced delete can commit nothing more: every metadata transaction of a
      * writer shares a lock on its fence, which fails once the fence is freed, and a freed fence cannot be obtained
      */
    private def freeFences(index: AspenIndex): Future[Unit] =
      values(index, Keys.LocksTree).flatMap(vs => freeAll(vs.map(v => DataObjectPointer(v.value.bytes))))

    /** Every chunk, then every readers object (of the files, and of the pending deletions not yet `Freeing`) and the
      * NRT checkpoint object, if one was published, then every segment of every log, if the root has `logs`
      */
    private def freeFiles(index: AspenIndex): Future[Unit] =
      for
        chunks <- values(index, Keys.ChunksTree)
        _ <- freeAll(chunks.map(vs => DataObjectPointer(vs.value.bytes)))
        files <- values(index, Keys.FilesTree)
        pending <- values(index, Keys.PendingTree)
        root <- settled().read(index.root)
        readers = files.map(vs => FileEntry.fromArray(vs.value.bytes).readers) ++
          pending.map(vs => PendingEntry.fromArray(vs.value.bytes))
            .collect { case pe if pe.phase == ReclaimPhase.Pending => pe.entry.readers }
        checkpoint = root.contents.get(Keys.RootNrt).map(vs => DataObjectPointer(vs.value.bytes))
        _ <- freeAll(readers ++ checkpoint)
        segments <- if root.contents.contains(Keys.RootLogs) then logSegments(index) else Future.successful(Vector.empty)
        _ <- freeAll(segments)
      yield ()

    /** The pointer of every segment of every log: the `logs` tree's segment keys (its state keys hold no pointer) */
    private def logSegments(index: AspenIndex): Future[Vector[ObjectPointer]] =
      val found = ArrayBuffer.empty[ObjectPointer]
      index.tree(Keys.RootLogs, Some(settled())).foreach: (_, k, vs) =>
        if Keys.isLogSegmentKey(k) then
          found.synchronized(found += DataObjectPointer(vs.value.bytes))
        Future.unit
      .map(_ => found.synchronized(found.toVector))

    /** Deletes every tree's entries and nodes, then clears its root (Aspen's `deleteTree`, which resumes a tree left
      * half deleted): the five every index has, then `logs` if the root has it. The objects the entries name were freed
      * already
      */
    private def freeTrees(index: AspenIndex): Future[Unit] =
      settled().read(index.root).flatMap: root =>
        val keys = if root.contents.contains(Keys.RootLogs) then TreeKeys :+ Keys.RootLogs else TreeKeys
        keys.foldLeft(Future.unit): (acc, key) =>
          acc.flatMap(_ => retrying(_ => index.tree(key).deleteTree(None)))

    private def values(index: AspenIndex, key: Key): Future[Vector[ValueState]] =
      val found = ArrayBuffer.empty[ValueState]
      index.tree(key, Some(settled())).foreach: (_, _, vs) =>
        found.synchronized(found += vs)
        Future.unit
      .map(_ => found.synchronized(found.toVector))

    /** Frees the objects `reclaimBatch` per transaction. Each attempt reads the refcounts again, so an object freed by
      * an earlier attempt of unknown outcome, or by another delete, is skipped
      */
    private def freeAll(pointers: Vector[ObjectPointer]): Future[Unit] =
      val distinct = pointers.distinctBy(_.id) // one update per object per transaction
      distinct.grouped(options.reclaimBatch).foldLeft(Future.unit): (acc, batch) =>
        acc.flatMap: _ =>
          retrying: _ =>
            val reader = settled()
            Future.sequence(batch.map(p => Reclaimer.refcountOf(p, reader).map(p -> _))).flatMap: found =>
              val live = found.collect { case (p, Some(rc)) => (p, rc) }
              if live.isEmpty then
                Future.unit
              else
                client.transact: tx =>
                  // The refcount changes are the pin
                  live.foreach((p, rc) => tx.setRefcount(p, rc, rc.update(0)))
                  tx.deferAllocationRelease()
                  Future.unit

    // ---- Root and registrations ----

    /** Frees the root (if still there) and removes the index's object registration and its name, in one transaction,
      * so the name is the last thing to go and a crash leaves either all three or none. The name is removed only while
      * it names this index (its revision as read)
      */
    def finish(uuid: UUID, root: Option[KeyValueObjectPointer]): Future[Unit] =
      val objects = new TieredKeyValueList(client, new KVObjectRootManager(client, Radicle.ObjectRegistryKey, Radicle.pointer))
      val names = new TieredKeyValueList(client, new KVObjectRootManager(client, Radicle.NamespacedRegistryKey, Radicle.pointer))
      val objectKey = Key(uuid)
      val nameKey = NamespacedUUIDRegistry.makeKey(AspenIndex.RegistryNamespace, name)

      def deleteAsRead(t: TieredKeyValueList, key: Key, vs: Option[ValueState])(using Transaction): Future[Boolean] =
        vs.fold(Future.successful(false))(v => t.deleteIfPresent(key, None, List(KeyValueUpdate.KeyRevision(key, v.revision))))

      retryingOrVanished:
        for
          rc <- root.fold(Future.successful(None))(Reclaimer.refcountOf(_, settled()))
          obj <- objects.get(objectKey)
          nm <- names.get(nameKey).map(_.filter(v => NamespacedUUIDRegistry.decodeUUID(v.value) == uuid))
          _ <- if rc.isEmpty && obj.isEmpty && nm.isEmpty then Future.unit else
            client.transact: tx =>
              given Transaction = tx
              // The refcount change, and each key delete at its revision, is a pin
              rc.foreach(r => tx.setRefcount(root.get, r, r.update(0)))
              for
                a <- deleteAsRead(objects, objectKey, obj)
                b <- deleteAsRead(names, nameKey, nm)
              yield
                // A key gone since it was read stages nothing: with nothing else staged, look again
                if rc.isEmpty && !a && !b then throw Vanished
        yield ()

    /** `retrying` that also tries again after `Vanished`, within the same `ioTimeout` */
    private def retryingOrVanished(attempt: => Future[Unit]): Future[Unit] =
      LeaseManager.retryingUntil(client, options.ioTimeout.fromNow, s"after ${options.ioTimeout}", _ == Vanished)(_ => attempt)

  /** A registration removed by someone else between its read and the delete: nothing was staged */
  private object Vanished extends Exception("registration vanished") with scala.util.control.NoStackTrace
