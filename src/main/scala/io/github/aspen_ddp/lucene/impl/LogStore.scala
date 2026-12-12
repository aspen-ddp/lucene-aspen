package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.aspen.client.{AppendNotSupported, AppendPosition, ObjectReader, StopRetrying, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{InitialNodeAlreadyExists, KeyNotAtRevision, TKVLInsert, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Insert, Key, KeyAlreadyExists, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import io.github.aspen_ddp.lucene.{AspenIndex, DirectoryOptions, LogPosition, UnsupportedContentIda}

import java.io.IOException
import java.util.concurrent.ConcurrentHashMap
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.{ExecutionContext, Future}

/** A segment of a log: its number and its DataObject */
final case class LogSegment(number: Long, pointer: DataObjectPointer)

/** What a committed batch left: the tail segment's append position if the batch appended to it, the segments it
  * created, and the state key's revision if the batch rewrote the state key (its pin when it appended nothing)
  */
final case class BatchCommitted(tail: Option[AppendPosition], segments: Seq[LogSegment],
                                stateRevision: Option[ObjectRevision])

/** The Aspen side of the log `name` of an index: the `logs` tree under the root, the log's state key, its segment keys
  * and segment objects. Every transaction is guarded by the writer's fence, so a writer that was taken over fails
  * `WriterFenced`. Each step is retried while it collides, bounded by `ioTimeout`. See "Design: the core log" in
  * docs/superpowers/specs/2026-12-12-durable-translog-design.md
  */
final class LogStore(index: AspenIndex, val name: String, options: DirectoryOptions)(using ExecutionContext):
  private val client = index.client
  private val stateKey = Keys.logStateKey(name)

  /** Settled: sees every transaction that committed before the read, whatever the stores have applied yet */
  def settled(): ObjectReader = client.settledReaderBy(options.ioTimeout.fromNow)

  private def timed: ObjectReader = client.withReadTimeout(options.ioTimeout)

  private def logs(reader: ObjectReader): TieredKeyValueList = index.tree(Keys.RootLogs, Some(reader))

  private def guarded[T](fence: FenceHolder)(attempt: => Future[T]): Future[T] =
    FileTable.guarded(client, options, Some(fence))(attempt)

  /** Retries collisions, unknown outcomes and the given failures, for `ioTimeout` */
  private def retrying[T](alsoRetry: Throwable => Boolean)(attempt: Int => Future[T]): Future[T] =
    LeaseManager.retryingUntil(client, options.ioTimeout.fromNow, s"after ${options.ioTimeout}", alsoRetry)(attempt)

  /** Inserts the root key `logs`, an empty tree, unless it is there. A racing first insert makes this one abort on its
    * `DoesNotExist`; the retry then reads the winner's tree. An attempt of unknown outcome is recognised the same way
    */
  def ensureTree(fence: FenceHolder): Future[Unit] =
    LeaseManager.retrying(client, options.ioTimeout): _ =>
      settled().read(index.root).flatMap: root =>
        if root.contents.contains(Keys.RootLogs) then
          Future.unit
        else
          index.metadataAllocator.flatMap: metadata =>
            guarded(fence)(client.transact: tx =>
              fence.guard(tx)
              tx.replaySafe("a replay after the key exists aborts on its DoesNotExist; only an index delete removes it")
              tx.update(index.root, None, None, List(KeyValueUpdate.DoesNotExist(Keys.RootLogs)),
                List(Insert(Keys.RootLogs, AspenIndex.emptyTreeValue(metadata).bytes)))
              Future.unit)

  /** The log's state and the state key's revision, inserting `LogState(historyId, Zero)` if the log has none. A racing
    * insert, or one of unknown outcome, is found by the retry's read
    */
  def ensureState(fence: FenceHolder, historyId: String): Future[(LogState, ObjectRevision)] =
    retrying(e => e == LookAgain || e.isInstanceOf[InitialNodeAlreadyExists]): _ =>
      logs(settled()).get(stateKey).flatMap:
        case Some(vs) => Future.successful((LogState.fromArray(vs.value.bytes), vs.revision))
        case None =>
          val state = LogState(historyId, LogPosition.Zero)
          guarded(fence)(client.transact: tx =>
            given Transaction = tx
            fence.guard(tx)
            tx.replaySafe("a replay after the state key exists aborts on its requireDoesNotExist; the key is never " +
              "removed while the index exists")
            logs(timed).prepareUpdates(List(TKVLInsert(stateKey, Value(state.toArray), requireDoesNotExist = true)), Nil)
              // The key a transaction writes takes its revision
              .map(_ => (state, tx.revision)))
          .recoverWith:
            // The key became visible between the read above and the insert's own read of the node: read again
            case _: KeyAlreadyExists => Future.failed(LookAgain)

  /** The log's segments numbered `from` to `upTo`, ascending */
  def segments(from: Long, upTo: Long, reader: ObjectReader): Future[Vector[LogSegment]] =
    val found = ArrayBuffer.empty[LogSegment]
    if upTo < from then
      Future.successful(Vector.empty)
    else
      val hi = if upTo == Long.MaxValue then Keys.logSegmentRange(name)._2 else Keys.logSegmentKey(name, upTo + 1)
      logs(reader).foreachInRange(Keys.logSegmentKey(name, from), hi, (_, k, vs) =>
        found.synchronized(found += LogSegment(Keys.segmentNumberOf(k), DataObjectPointer(vs.value.bytes)))
        Future.unit
      ).map(_ => found.synchronized(found.toVector).sortBy(_.number))

  /** The log's last segment numbered `from` or above and its append position, `None` if it has none */
  def lastSegment(from: Long): Future[Option[(LogSegment, AppendPosition)]] =
    val reader = settled()
    segments(from, Long.MaxValue, reader).flatMap: found =>
      found.lastOption match
        case None => Future.successful(None)
        case Some(s) => reader.readAppendPosition(s.pointer).map(p => Some((s, p)))

  def readAppendPosition(segment: DataObjectPointer): Future[AppendPosition] =
    settled().readAppendPosition(segment)

  /** A segment's bytes, whole */
  def readSegment(segment: DataObjectPointer, reader: ObjectReader): Future[Array[Byte]] =
    reader.readRange(segment, 0, None).map(_.data.getByteArray)

  /** Commits one batch laid out by `LogFrames.layout`: one transaction, guarded by `fence`, appending `layout.tail` at
    * `tail` (required exactly when the tail is not empty), allocating each new segment on the content allocator with
    * its bytes and inserting its segment key. A batch that appends nothing rewrites the state key at `stateRevision`
    * with the bytes it holds, as its pin. Aborted attempts and attempts of unknown outcome are retried until
    * `ioTimeout`; one that aborted because the fence moved ends `WriterFenced`. Before each retry, an earlier attempt
    * that committed is recognised by the revision its transaction left (`committedEarlier`), so a batch is never
    * written twice
    */
  def commitBatch(fence: FenceHolder, layout: Layout, tail: Option[AppendPosition], state: Array[Byte],
                  stateRevision: ObjectRevision): Future[BatchCommitted] =
    require(layout.tail.isEmpty == tail.isEmpty, "an append position is needed exactly when the batch has a tail")
    require(tail.nonEmpty || layout.newSegments.nonEmpty, "a batch writes something")
    // What each attempt sent would leave, by its transaction's revision: the revision of the tail segment, or of the
    // first new segment key, once that attempt committed
    val sent = new ConcurrentHashMap[ObjectRevision, BatchCommitted]()
    val firstKey = Keys.logSegmentKey(name, layout.newSegments.headOption.map(_._1).getOrElse(0L))
    index.contentAllocator.flatMap: content =>
      retrying(_.isInstanceOf[InitialNodeAlreadyExists]): n =>
        val earlier = if n == 1 then Future.successful(None) else committedEarlier(fence, tail, firstKey, sent)
        earlier.flatMap:
          case Some(committed) => Future.successful(committed)
          case None =>
            guarded(fence)(client.transact: tx =>
              given Transaction = tx
              fence.guard(tx)
              // The append at the revision held is the pin when there is one
              val appended = tail.map(at => tx.append(at, DataBuffer(layout.tail)))
              val pin = Option.when(appended.isEmpty)(
                TKVLInsert(stateKey, Value(state), requiredRevision = Some(stateRevision)))
              for
                created <- allocateAll(content, layout.newSegments)
                inserts = created.map(s => TKVLInsert(Keys.logSegmentKey(name, s.number), Value(s.pointer.toArray),
                  requireDoesNotExist = true)).toList ++ pin
                _ <- logs(timed).prepareUpdates(inserts, Nil)
              yield
                val committed = BatchCommitted(appended, created, pin.map(_ => tx.revision))
                sent.put(tx.revision, committed)
                committed)
            .recoverWith:
              case e: AppendNotSupported => Future.failed(StopRetrying(new UnsupportedContentIda(e.ida.toString)))
              // Only another writer adds segments: one that took the fence over, unless the log is damaged
              case e: KeyAlreadyExists => fencedOr(fence, new IOException(
                s"Log $name already holds a segment this batch creates", e))
              // Only another writer rewrites the state: one that took the fence over, unless the log is damaged
              case e: KeyNotAtRevision => fencedOr(fence, new IOException(
                s"The state of log $name changed under a batch", e))

  /** The batch an earlier attempt of `commitBatch` committed, if one did. A batch with a tail is recognised by the tail
    * segment's revision being one an attempt sent (as `AspenIndexOutput.append` does), one without by its first new
    * segment key's revision; the batch is one transaction, so either proves all of it. A tail segment or segment key
    * changed by no attempt was changed by another writer: `WriterFenced` if the fence moved, else an `IOException`
    */
  private def committedEarlier(fence: FenceHolder, tail: Option[AppendPosition], firstKey: Key,
                               sent: ConcurrentHashMap[ObjectRevision, BatchCommitted]): Future[Option[BatchCommitted]] =
    val reader = settled()
    tail match
      case Some(at) =>
        reader.readAppendPosition(at.pointer).flatMap: p =>
          Option(sent.get(p.revision)) match
            case Some(committed) => Future.successful(Some(committed.copy(tail = Some(p))))
            case None if p.revision == at.revision => Future.successful(None)
            case None => fencedOr(fence, new IOException(s"The last segment of log $name changed under a batch"))
      case None =>
        logs(reader).get(firstKey).flatMap:
          case None => Future.successful(None)
          case Some(vs) =>
            Option(sent.get(vs.revision)) match
              case Some(committed) => Future.successful(Some(committed))
              case None => fencedOr(fence, new IOException(s"Log $name already holds a segment this batch creates"))

  /** Stops retrying with `WriterFenced` if the fence moved, else with `otherwise` */
  private def fencedOr[T](fence: FenceHolder, otherwise: IOException): Future[T] =
    FileTable.fencedBy(client, options, fence).flatMap: fenced =>
      Future.failed(StopRetrying(fenced.getOrElse(otherwise)))

  /** Allocates the segments one after the other, within the caller's transaction */
  private def allocateAll(content: io.github.aspen_ddp.aspen.client.ObjectAllocator, segments: Seq[(Long, Array[Byte])])
                         (using Transaction): Future[Vector[LogSegment]] =
    segments.foldLeft(Future.successful(Vector.empty[LogSegment])): (acc, seg) =>
      acc.flatMap: done =>
        content.allocateDataObject(DataBuffer(seg._2)).map(ptr => done :+ LogSegment(seg._1, ptr))

  /** The state key became visible between a read and an insert: read again */
  private object LookAgain extends Exception("log state inserted meanwhile") with scala.util.control.NoStackTrace
