package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.aspen.client.{ObjectReader, Transaction}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Insert}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import io.github.aspen_ddp.lucene.{AspenIndex, DirectoryOptions}
import scribe.Logging

import java.io.IOException
import scala.concurrent.{ExecutionContext, Future}

/** The index's NRT checkpoint: one DataObject on the metadata allocator holding the latest `NrtCheckpoint`, its pointer
  * under the root key `nrt`. The first publish allocates the object and inserts the key; every later one overwrites
  * the object at the revision read. So the root is written once, and publishes do not collide with lease inserts.
  * `IndexDeletion` frees the object
  */
final class Checkpoints(index: AspenIndex, table: FileTable, options: DirectoryOptions)(using ExecutionContext)
  extends Logging:
  private val client = index.client

  /** Tests: overrides the metadata allocator's `maxObjectSize` as the bound on a record's size */
  private[lucene] var maxBytes: Option[Int] = None

  /** The object's pointer once known: the `nrt` key never changes while the index exists */
  @volatile private var pointer: Option[DataObjectPointer] = None

  private def settled(): ObjectReader = client.settledReaderBy(options.ioTimeout.fromNow)

  /** The checkpoint object's pointer, `None` if no publish has inserted it yet */
  private def locate(reader: ObjectReader): Future[Option[DataObjectPointer]] =
    pointer match
      case found @ Some(_) => Future.successful(found)
      case None =>
        reader.read(index.root).map: root =>
          val found = root.contents.get(Keys.RootNrt).map(vs => DataObjectPointer(vs.value.bytes))
          if found.isDefined then pointer = found
          found

  /** Makes `record` the index's checkpoint, under `fence`: fails `WriterFenced` if the holder was taken over, and
    * `CheckpointTooLarge` (before any transaction) if the record is larger than the metadata allocator allows. Collisions
    * are retried for `ioTimeout`; after an attempt of unknown outcome, the object holding exactly the bytes sent shows
    * that it committed
    */
  def publish(record: NrtCheckpoint, fence: FenceHolder): Future[Unit] =
    val bytes = record.toArray
    index.metadataAllocator.flatMap: alloc =>
      maxBytes.orElse(alloc.maxObjectSize) match
        case Some(limit) if bytes.length > limit =>
          Future.failed(new CheckpointTooLarge(
            s"NRT checkpoint of index ${index.name} is ${bytes.length} bytes, over the limit of $limit"))
        case _ =>
          LeaseManager.retrying(client, options.ioTimeout): _ =>
            val reader = settled()
            locate(reader).flatMap:
              case None =>
                // A racing first publish makes the insert abort; the retry then overwrites the winner's object
                table.guarded(Some(fence))(client.transact: tx =>
                  given Transaction = tx
                  fence.guard(tx)
                  tx.replaySafe("a replay after the key exists aborts on its DoesNotExist; the key is never removed")
                  alloc.allocateDataObject(DataBuffer(bytes)).map: ptr =>
                    tx.update(index.root, None, None, List(KeyValueUpdate.DoesNotExist(Keys.RootNrt)),
                      List(Insert(Keys.RootNrt, ptr.toArray))))
              case Some(ptr) =>
                reader.read(ptr).flatMap: state =>
                  if java.util.Arrays.equals(state.data.getByteArray, bytes) then
                    Future.unit // this record is there already: an attempt of unknown outcome committed
                  else
                    table.guarded(Some(fence))(client.transact: tx =>
                      fence.guard(tx)
                      // The overwrite at the revision read is the pin
                      tx.overwrite(ptr, state.revision, DataBuffer(bytes))
                      Future.unit)

  /** The index's checkpoint, `None` if none was published. A record of a format version this library does not know
    * is logged and taken as none
    */
  def read(): Future[Option[NrtCheckpoint]] =
    val reader = settled()
    locate(reader).flatMap:
      case None => Future.successful(None)
      case Some(ptr) =>
        reader.read(ptr).map: state =>
          try Some(NrtCheckpoint.fromArray(state.data.getByteArray))
          catch
            case e: IOException =>
              logger.warn(s"Ignoring the NRT checkpoint of index ${index.name}: $e")
              None

/** A checkpoint record over the metadata allocator's object size: refused before any transaction, so nothing was
  * written
  */
final class CheckpointTooLarge(msg: String) extends IOException(msg)
