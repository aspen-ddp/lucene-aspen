package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.registries.NamespacedUUIDRegistry
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, TieredKeyValueList}
import io.github.aspen_ddp.aspen.client.{AspenClient, InvalidObject, KeyValueObjectState, ObjectReader, StopRetrying,
  Transaction}
import io.github.aspen_ddp.aspen.common.{HLCTimestamp, Radicle}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Insert, Key, KeyValueObjectPointer, ObjectPointer,
  ObjectRefcount, ObjectRevision}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import io.github.aspen_ddp.lucene.{AspenIndex, DirectoryOptions, IndexInUse, NoSuchIndex}

import java.io.IOException
import java.util.UUID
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

  /** Deletes the index `name`, stopping after `until`. `afterCheck` runs between the lease check and the change to
    * `Deleting` (tests open a directory there)
    */
  def run(client: AspenClient, name: String, force: Boolean, options: DirectoryOptions, until: Phase = Phase.Done,
          afterCheck: () => Future[Unit] = () => Future.unit)(using ExecutionContext): Future[Unit] =
    val deletion = new Run(client, name, options)
    val steps =
      for
        uuid <- client.getRegisteredId(AspenIndex.RegistryNamespace, name).recoverWith:
          case _: NoSuchElementException => Future.failed(new NoSuchIndex(name))
        root <- client.getRegisteredKeyValueObject(uuid).map(Some(_)).recover:
          case _: NoSuchElementException => None // only the name is left: a crash between two of its removals
        state <- root.fold(Future.successful(None))(deletion.readRoot)
        _ <- state match
          case None => if until == Phase.Done then deletion.finish(uuid, root) else Future.unit // the root was freed
          case Some(s) =>
            val index = new AspenIndex(client, name, s.pointer,
              IndexConfigRecord.fromArray(s.contents(Keys.RootConfig).value.bytes))
            deletion.markDeleting(index, s, force, afterCheck).flatMap(_ => deletion.free(index, uuid, until))
      yield ()
    steps.recoverWith:
      case e: IOException => Future.failed(e)
      case e => Future.failed(new IOException(s"Deleting index $name failed: $e", e))

  private[lucene] final class Run(client: AspenClient, name: String, options: DirectoryOptions)(using ExecutionContext):

    private def settled(): ObjectReader = client.settledReaderBy(options.ioTimeout.fromNow)

    private def retrying[T](attempt: Int => Future[T]): Future[T] = LeaseManager.retrying(client, options.ioTimeout)(attempt)

    private def tree(index: AspenIndex, key: Key, reader: Option[ObjectReader]): TieredKeyValueList =
      new TieredKeyValueList(client, new KVObjectRootManager(client, key, index.root, readWith = reader))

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
                    // instead, the confirming call frees it, and this call still fails
                    revert(index, mark).flatMap(_ => Future.failed(e))
          yield ()

    private def refuseIfInUse(index: AspenIndex): Future[Unit] =
      // Taken before the leases are read, so a lease judged expired was expired when it was read
      val now = HLCTimestamp.now
      LeaseManager.readAll(index, settled()).flatMap: leases =>
        val live = leases.values.count(l => !LeaseManager.isExpired(l, now, options.leaseExpiry))
        if live > 0 then Future.failed(new IndexInUse(name, live)) else Future.unit

    /** Writes `Deleting` under the revision read. The `state` key's revision after the change if this call made it,
      * `None` if another call did. A commit of unknown outcome is recognised by the key being at its revision
      */
    private[lucene] def changeState(index: AspenIndex): Future[Option[ObjectRevision]] =
      val sent = ConcurrentHashMap.newKeySet[ObjectRevision]()
      retrying: _ =>
        settled().read(index.root).flatMap: root =>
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
      retrying: _ =>
        settled().read(index.root).flatMap: root =>
          val vs = root.contents(Keys.RootState)
          if sent.contains(vs.revision) then
            Future.successful(None)
          else if IndexState.fromArray(vs.value.bytes) == IndexState.Active then
            Future.successful(Some(root)) // reverted
          else
            (if force then Future.unit else refuseIfInUse(index)).flatMap: _ =>
              client.transact: tx =>
                sent.add(tx.revision)
                tx.update(index.root, None, None, List(KeyValueUpdate.KeyRevision(Keys.RootState, vs.revision)),
                  List(Insert(Keys.RootState, IndexState.Deleting.toArray)))
                Future.successful(None)
      .flatMap:
        case None => Future.unit
        case Some(active) => markDeleting(index, active, force, () => Future.unit)

    /** Writes `Active` back if the `state` key is still at `mark`, the revision this call's mark left it at. True if
      * this call reverted it (an attempt of unknown outcome is recognised by the key being at one of its revisions),
      * false if the key had moved on: a confirmation won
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

    /** Every chunk, then every readers object: of the files, and of the pending deletions not yet `Freeing` */
    private def freeFiles(index: AspenIndex): Future[Unit] =
      for
        chunks <- values(index, Keys.ChunksTree)
        _ <- freeAll(chunks.map(vs => DataObjectPointer(vs.value.bytes)))
        files <- values(index, Keys.FilesTree)
        pending <- values(index, Keys.PendingTree)
        readers = files.map(vs => FileEntry.fromArray(vs.value.bytes).readers) ++
          pending.map(vs => PendingEntry.fromArray(vs.value.bytes))
            .collect { case pe if pe.phase == ReclaimPhase.Pending => pe.entry.readers }
        _ <- freeAll(readers)
      yield ()

    /** Deletes every tree's entries and nodes, then clears its root (Aspen's `deleteTree`, which resumes a tree left
      * half deleted). The objects the entries name were freed already
      */
    private def freeTrees(index: AspenIndex): Future[Unit] =
      TreeKeys.foldLeft(Future.unit): (acc, key) =>
        acc.flatMap(_ => retrying(_ => tree(index, key, None).deleteTree(None)))

    private def values(index: AspenIndex, key: Key): Future[Vector[ValueState]] =
      val found = ArrayBuffer.empty[ValueState]
      tree(index, key, Some(settled())).foreach: (_, _, vs) =>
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
            Future.sequence(batch.map(p => refcountOf(p, reader).map(p -> _))).flatMap: found =>
              val live = found.collect { case (p, Some(rc)) => (p, rc) }
              if live.isEmpty then
                Future.unit
              else
                client.transact: tx =>
                  // The refcount changes are the pin
                  live.foreach((p, rc) => tx.setRefcount(p, rc, rc.update(0)))
                  tx.deferAllocationRelease()
                  Future.unit

    /** The object's refcount, or `None` if it was freed */
    private def refcountOf(p: ObjectPointer, reader: ObjectReader): Future[Option[ObjectRefcount]] =
      reader.readMetadata(p).map(m => Some(m.refcount)).recover:
        case i: InvalidObject if i.provesDeletion => None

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
          rc <- root.fold(Future.successful(None))(refcountOf(_, settled()))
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
      val deadline = options.ioTimeout.fromNow
      var n = 0
      client.retryStrategy.retryUntilSuccessful((e: Throwable) => e match
        case Vanished => Future.unit
        case other => StopRetrying.unlessCollision(other)
      ):
        n += 1
        if n > 1 && deadline.isOverdue() then throw StopRetrying(new IOException(s"Timed out after ${options.ioTimeout}"))
        attempt

  /** A registration removed by someone else between its read and the delete: nothing was staged */
  private object Vanished extends Exception("registration vanished") with scala.util.control.NoStackTrace
