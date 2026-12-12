package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.{AspenClient, InvalidObject, ObjectReader, StopRetrying, Transaction, TransactionAborted}
import io.github.aspen_ddp.aspen.client.tkvl.{TKVLInsert, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyAlreadyExists, Value}
import io.github.aspen_ddp.lucene.{AspenIndex, DirectoryOptions, WriterFenced}

import java.io.IOException
import java.nio.file.{FileAlreadyExistsException, NoSuchFileException}
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters.*

/** The files, chunks and pending trees of an index: the operations on file entries. Every mutating method runs its own
  * transaction (retried while it collides or its outcome is unknown, bounded by `ioTimeout`) and, given a fence, aborts
  * if the fence has moved on. After an unknown outcome each method recognises its own committed attempt, so a retry
  * never reports its own effect as a conflict. See "Files" in docs/Design.md
  */
final class FileTable(index: AspenIndex, options: DirectoryOptions)(using ExecutionContext):
  private val client = index.client

  private val lookupsMade = new java.util.concurrent.atomic.AtomicLong
  /** Calls of `lookup` so far: lets tests count a directory's name lookups */
  private[lucene] def lookups: Long = lookupsMade.get

  private def tree(key: Key, reader: ObjectReader): TieredKeyValueList =
    index.tree(key, Some(reader))

  private def timed: ObjectReader = client.withReadTimeout(options.ioTimeout)

  private def entryOf(vs: ValueState): FileEntry = FileEntry.fromArray(vs.value.bytes)

  private def retrying[T](attempt: Int => Future[T]): Future[T] =
    LeaseManager.retrying(client, options.ioTimeout)(attempt)

  /** Reads settled, so a retry sees an earlier attempt that committed whatever the stores have applied yet */
  private def settledReader(): ObjectReader = client.settledReaderBy(options.ioTimeout.fromNow)

  /** Runs one commit attempt. When it ends aborted and `fence` has moved on since the holder took it, or was freed (a
    * forced index delete), the writer was fenced: the retrying ends with `WriterFenced` instead of repeating aborts
    * until the timeout
    */
  private[impl] def guarded[T](fence: Option[FenceHolder])(attempt: => Future[T]): Future[T] =
    FileTable.guarded(client, options, fence)(attempt)

  /** Creates the file `name` in state `Writing`, with its own empty readers object. Fails `FileAlreadyExistsException`
    * if the name exists
    */
  def create(name: String, fence: Option[FenceHolder]): Future[FileEntry] =
    val fileId = UUID.randomUUID()
    val key = Keys.fileKey(name)
    val settled = settledReader()

    def existing(): Future[Option[FileEntry]] = tree(Keys.FilesTree, settled).get(key).map(_.map(entryOf))

    def exists(): Future[FileEntry] = existing().flatMap:
      case Some(e) if e.fileId == fileId => Future.successful(e)
      case _ => Future.failed(new FileAlreadyExistsException(name))

    retrying: n =>
      val first = if n > 1 then existing() else Future.successful(None)
      first.flatMap:
        case Some(e) if e.fileId == fileId => Future.successful(e)
        case Some(_) => Future.failed(StopRetrying(new FileAlreadyExistsException(name)))
        case None =>
          index.metadataAllocator.flatMap: alloc =>
            guarded(fence)(client.transact: tx =>
              given Transaction = tx
              fence.foreach(_.guard(tx))
              tx.replaySafe("a replay after the entry exists aborts on its requireDoesNotExist")
              for
                readers <- alloc.allocateKeyValueObject(Map.empty)
                entry = FileEntry(fileId, FileState.Writing, 0L, index.config.chunkSize, 0, readers)
                _ <- tree(Keys.FilesTree, timed).prepareUpdates(
                  List(TKVLInsert(key, Value(entry.toArray), requireDoesNotExist = true)), Nil)
              yield entry)
            .recoverWith:
              case _: KeyAlreadyExists => exists().transform(identity, StopRetrying(_))

  /** Within the caller's transaction: adds `chunk` as chunk number `entry.chunkCount` of the file and updates the entry
    * to `chunkCount + 1` and `entry.length`. The entry is read and updated at the revision read, so a concurrent change
    * of it aborts the transaction; `entry` must be the file's current entry apart from `length`, the new total. Returns
    * the updated entry
    */
  def prepareAddChunk(name: String, entry: FileEntry, chunk: DataObjectPointer, fence: Option[FenceHolder])
                     (using tx: Transaction): Future[FileEntry] =
    fence.foreach(_.guard(tx))
    val key = Keys.fileKey(name)
    val files = tree(Keys.FilesTree, timed)
    files.get(key).flatMap:
      case None => Future.failed(new NoSuchFileException(name))
      case Some(vs) =>
        val current = entryOf(vs)
        if current.fileId != entry.fileId || current.chunkCount != entry.chunkCount then
          Future.failed(new IOException(s"File $name changed: expected chunk count ${entry.chunkCount} of ${entry.fileId}, " +
            s"found ${current.chunkCount} of ${current.fileId}"))
        else
          val updated = current.copy(chunkCount = current.chunkCount + 1, length = entry.length)
          for
            _ <- tree(Keys.ChunksTree, timed).prepareUpdates(
              List(TKVLInsert(Keys.chunkKey(entry.fileId, current.chunkCount), Value(chunk.toArray), requireDoesNotExist = true)), Nil)
            _ <- files.prepareUpdates(List(TKVLInsert(key, Value(updated.toArray), requiredRevision = Some(vs.revision))), Nil)
          yield updated

  /** Sets the state of file `fileId`, named `name`, to `Complete` and its length. Completing it when already complete
    * at `length` succeeds. Fails `NoSuchFileException` if `name` is missing or names another file (deleted and created
    * again under the same name), so an output never completes a file it did not write
    */
  def complete(name: String, fileId: UUID, length: Long, fence: Option[FenceHolder]): Future[Unit] =
    val key = Keys.fileKey(name)
    retrying: _ =>
      tree(Keys.FilesTree, settledReader()).get(key).flatMap:
        case None => Future.failed(new NoSuchFileException(name))
        case Some(vs) if entryOf(vs).fileId != fileId =>
          Future.failed(StopRetrying(new NoSuchFileException(name, null, s"now names another file than $fileId")))
        case Some(vs) =>
          val current = entryOf(vs)
          if current.state == FileState.Complete then
            if current.length == length then Future.unit
            else Future.failed(StopRetrying(new IOException(s"File $name is already complete with length ${current.length}")))
          else
            guarded(fence)(client.transact: tx =>
              given Transaction = tx
              fence.foreach(_.guard(tx))
              val done = current.copy(state = FileState.Complete, length = length)
              tree(Keys.FilesTree, timed).prepareUpdates(
                List(TKVLInsert(key, Value(done.toArray), requiredRevision = Some(vs.revision))), Nil))

  /** The pointer stored for chunk number `index` of file `fileId`, if that chunk was added */
  def chunkPointer(fileId: UUID, index: Int, reader: ObjectReader): Future[Option[DataObjectPointer]] =
    tree(Keys.ChunksTree, reader).get(Keys.chunkKey(fileId, index)).map(_.map(vs => DataObjectPointer(vs.value.bytes)))

  def lookup(name: String, reader: ObjectReader): Future[Option[FileEntry]] =
    lookupsMade.incrementAndGet()
    tree(Keys.FilesTree, reader).get(Keys.fileKey(name)).map(_.map(entryOf))

  /** The pointers of chunks `0 until entry.chunkCount` of the file, in chunk order. Chunks a writer added after `entry`
    * was read are left out. Fails `IOException` if any of them is missing
    */
  def chunkPointers(entry: FileEntry, reader: ObjectReader): Future[Vector[DataObjectPointer]] =
    val found = ArrayBuffer.empty[(Int, DataObjectPointer)]
    val (lo, hi) = (Keys.chunkKey(entry.fileId, 0), Keys.chunkKey(entry.fileId, entry.chunkCount))
    tree(Keys.ChunksTree, reader).foreachInRange(lo, hi, (_, k, vs) =>
      val ix = Keys.chunkIndexOf(k)
      found.synchronized(found += ix -> DataObjectPointer(vs.value.bytes))
      Future.unit
    ).flatMap: _ =>
      val pointers = found.synchronized(found.toVector).sortBy(_._1)
      if pointers.length != entry.chunkCount || pointers.map(_._1) != Vector.range(0, entry.chunkCount) then
        Future.failed(new IOException(s"File ${entry.fileId} has ${pointers.length} chunks, expected ${entry.chunkCount}"))
      else
        Future.successful(pointers.map(_._2))

  /** Every file's name and entry, in no particular order */
  def list(): Future[Vector[(String, FileEntry)]] =
    val found = ArrayBuffer.empty[(String, FileEntry)]
    tree(Keys.FilesTree, timed).foreach: (_, k, vs) =>
      val e = entryOf(vs)
      found.synchronized(found += new String(k.bytes, "UTF-8") -> e)
      Future.unit
    .map(_ => found.synchronized(found.toVector))

  /** Moves the entry `src` to `dest`, keeping its file id. Fails `NoSuchFileException` if `src` is missing and
    * `FileAlreadyExistsException` if `dest` exists
    */
  def rename(src: String, dest: String, fence: Option[FenceHolder]): Future[Unit] =
    val srcKey = Keys.fileKey(src)
    val destKey = Keys.fileKey(dest)
    val settled = settledReader()
    // File ids of the entries moved by the attempts sent so far: dest holding one, with src gone, is this call's move
    val sent = ConcurrentHashMap.newKeySet[UUID]()

    def state(): Future[(Option[ValueState], Option[ValueState])] =
      val files = tree(Keys.FilesTree, settled)
      for
        s <- files.get(srcKey)
        d <- files.get(destKey)
      yield (s, d)

    def isMoved(s: Option[ValueState], d: Option[ValueState]): Boolean =
      s.isEmpty && d.exists(vs => sent.contains(entryOf(vs).fileId))

    retrying: n =>
      state().flatMap: (s, d) =>
        if isMoved(s, d) then Future.unit
        else (s, d) match
          case (None, _) => Future.failed(new NoSuchFileException(src))
          case (_, Some(_)) => Future.failed(new FileAlreadyExistsException(dest))
          case (Some(sv), None) =>
            sent.add(entryOf(sv).fileId)
            guarded(fence)(client.transact: tx =>
              given Transaction = tx
              fence.foreach(_.guard(tx))
              tree(Keys.FilesTree, timed).prepareUpdates(
                List(TKVLInsert(destKey, sv.value, requireDoesNotExist = true)), Nil,
                deletesAtRevision = List(srcKey -> sv.revision)))
            .recoverWith:
              // Only an earlier attempt of this call, of unknown outcome, can have put this call's entry at dest
              case _: KeyAlreadyExists if n == 1 => Future.failed(StopRetrying(new FileAlreadyExistsException(dest)))
              case _: KeyAlreadyExists =>
                state().flatMap: (s2, d2) =>
                  if isMoved(s2, d2) then Future.unit
                  else Future.failed(StopRetrying(new FileAlreadyExistsException(dest)))

  /** Removes the entry `name` and queues it in the pending tree, in phase `Pending`, for reclamation; returns the file
    * id it removed. Fails `NoSuchFileException` if there is none
    */
  def delete(name: String, fence: Option[FenceHolder]): Future[UUID] =
    val key = Keys.fileKey(name)
    val settled = settledReader()
    // The timestamp only orders reclamation; chosen once so that a retry finds its own pending entry by key
    val deletedAt = HLCTimestamp.now
    // The entries the attempts sent so far removed, by file id
    val sent = new ConcurrentHashMap[UUID, FileEntry]()

    // An attempt of unknown outcome committed if its pending entry is there, or if the reclaimer has since freed the
    // file: its readers object is gone, which only the reclaim of a deleted file (or a forced index delete) does
    // Returns the file id of the entry it removed
    def queued(): Future[Option[UUID]] =
      val pending = tree(Keys.PendingTree, settled)
      Future.sequence(sent.values.asScala.toList.map: e =>
        pending.get(Keys.pendingKey(deletedAt, e.fileId)).flatMap:
          case Some(_) => Future.successful(Some(e.fileId))
          case None => Reclaimer.refcountOf(e.readers, settled).map(r => Option.when(r.isEmpty)(e.fileId))
      ).map(_.flatten.headOption)

    retrying: _ =>
      tree(Keys.FilesTree, settled).get(key).flatMap:
        case None =>
          queued().flatMap:
            case Some(id) => Future.successful(id)
            case None => Future.failed(new NoSuchFileException(name))
        case Some(vs) =>
          val entry = entryOf(vs)
          sent.put(entry.fileId, entry)
          guarded(fence)(client.transact: tx =>
            given Transaction = tx
            fence.foreach(_.guard(tx))
            for
              _ <- tree(Keys.PendingTree, timed).prepareUpdates(
                List(TKVLInsert(Keys.pendingKey(deletedAt, entry.fileId),
                  Value(PendingEntry(entry, ReclaimPhase.Pending).toArray), requireDoesNotExist = true)), Nil)
              _ <- tree(Keys.FilesTree, timed).prepareUpdates(Nil, Nil, deletesAtRevision = List(key -> vs.revision))
            yield ()).map(_ => entry.fileId)

object FileTable:
  /** `FileTable.guarded` for any caller: an attempt that ends aborted while `fence` has moved on or was freed ends the
    * retrying with `WriterFenced`
    */
  private[impl] def guarded[T](client: AspenClient, options: DirectoryOptions, fence: Option[FenceHolder])
                              (attempt: => Future[T])(using ExecutionContext): Future[T] =
    attempt.recoverWith:
      case aborted: TransactionAborted =>
        fence match
          case None => Future.failed(aborted)
          case Some(h) =>
            fencedBy(client, options, h).flatMap:
              case Some(fenced) => Future.failed(StopRetrying(fenced))
              case None => Future.failed(aborted)

  /** `WriterFenced` if the fence has moved on since `holder` took it, or was freed (a forced index delete); `None` if
    * it is still the holder's, or cannot be read
    */
  private[impl] def fencedBy(client: AspenClient, options: DirectoryOptions, holder: FenceHolder)
                            (using ExecutionContext): Future[Option[WriterFenced]] =
    client.settledReaderBy(options.ioTimeout.fromNow).read(holder.pointer).transform:
      case scala.util.Success(st) if st.revision != holder.revision =>
        scala.util.Success(Some(new WriterFenced("The writer lock was taken over by another writer")))
      case scala.util.Failure(i: InvalidObject) if i.provesDeletion =>
        scala.util.Success(Some(new WriterFenced("The writer lock's fence was freed: the index was deleted")))
      case _ => scala.util.Success(None)
