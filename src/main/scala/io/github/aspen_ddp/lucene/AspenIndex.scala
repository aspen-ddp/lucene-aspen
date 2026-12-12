package io.github.aspen_ddp.lucene

import io.github.aspen_ddp.aspen.client.{AspenClient, GroupObjectAllocatorId, ObjectAllocator, ObjectAllocatorId,
  ObjectReader, PoolObjectAllocatorId, Transaction, TransactionAborted, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, NodeAllocator, Root, TieredKeyValueList, TreeKind}
import io.github.aspen_ddp.aspen.common.ida.{IDA, RandomAccessReedSolomon, Replication}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, KeyAlreadyExists, KeyValueObjectPointer, Value}
import io.github.aspen_ddp.lucene.impl.{IndexConfigRecord, IndexDeletion, IndexState, Keys}

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

/** A named index: its root object and the trees it holds. Obtained from `AspenIndex.create` or `AspenIndex.open` */
final class AspenIndex(val client: AspenClient, val name: String, val root: KeyValueObjectPointer,
                       val config: IndexConfigRecord):

  /** The tree under `key` of the root, reading through `reader` if given (else the client) */
  private[lucene] def tree(key: Key, reader: Option[ObjectReader] = None): TieredKeyValueList =
    new TieredKeyValueList(client, new KVObjectRootManager(client, key, root, readWith = reader))

  def files: TieredKeyValueList = tree(Keys.FilesTree)
  def chunks: TieredKeyValueList = tree(Keys.ChunksTree)
  def pending: TieredKeyValueList = tree(Keys.PendingTree)
  def leases: TieredKeyValueList = tree(Keys.LeasesTree)
  def locks: TieredKeyValueList = tree(Keys.LocksTree)

  def contentAllocator: Future[ObjectAllocator] = client.getAllocator(config.contentAllocator)
  def metadataAllocator: Future[ObjectAllocator] = client.getAllocator(config.metadataAllocator)

object AspenIndex:
  /** The Aspen registry namespace index names are registered in */
  val RegistryNamespace = "lucene-aspen"

  private val CreateAttempts = 5

  /** Preferred size of the nodes of the index's trees, reduced to the metadata allocator's limit */
  private val PreferredNodeSize = 64 * 1024

  /** Creates the index `name`. Fails `IndexNameInUse` if the name is taken (by a racing create too) and
    * `UnsupportedContentIda` if the content allocator cannot append and range-read. The stored chunk size is
    * `config.chunkSize` capped at the content allocator's `maxObjectSize`
    */
  def create(client: AspenClient, name: String, config: IndexConfig)(using ExecutionContext): Future[AspenIndex] =
    val uuid = UUID.randomUUID()

    def createAll(record: IndexConfigRecord, metadata: ObjectAllocator): Future[KeyValueObjectPointer] =
      client.transact: tx =>
        given Transaction = tx
        val nodeSize = NodeAllocator.fittingNodeSize(PreferredNodeSize,
          NodeAllocator.nodeSizeLimit(metadata, TreeKind.KeyValueObjects))
        val emptyTree = Value(Root(0, ByteArrayKeyOrdering, None,
          new NodeAllocator(client, List(metadata.allocatorId -> nodeSize))).encode())
        val content = Map(
          Keys.RootConfig -> Value(record.toArray),
          Keys.RootState -> Value(IndexState.Active.toArray),
          Keys.FilesTree -> emptyTree, Keys.ChunksTree -> emptyTree, Keys.PendingTree -> emptyTree,
          Keys.LeasesTree -> emptyTree, Keys.LocksTree -> emptyTree)
        for
          // First, so a taken name fails before anything is allocated. The registry insert pins the transaction
          _ <- client.prepareRegisterId(RegistryNamespace, name, uuid)
          ptr <- metadata.allocateKeyValueObject(content)
          _ <- client.prepareRegisterObject(uuid, ptr)
        yield ptr

    // An aborted attempt allocated nothing; an attempt of unknown outcome is not repeated, as it may still commit:
    // the registry says whether it did
    def attempt(n: Int, record: IndexConfigRecord, metadata: ObjectAllocator): Future[AspenIndex] =
      createAll(record, metadata).map(ptr => new AspenIndex(client, name, ptr, record)).recoverWith:
        case _: KeyAlreadyExists => Future.failed(new IndexNameInUse(name))
        case _: TransactionAborted if n < CreateAttempts =>
          attempt(n + 1, record, metadata)
        case err: TransactionOutcomeUnknown => recognise(client, name, uuid, err)

    for
      content <- client.getAllocator(config.contentAllocator)
      metadata <- client.getAllocator(config.metadataAllocator)
      _ <- checkContentIda(client, config.contentAllocator)
      chunkSize = content.maxObjectSize.fold(config.chunkSize)(m => math.min(config.chunkSize, m))
      _ <- requireUsable(chunkSize, config.chunkSize, content)
      index <- attempt(1, IndexConfigRecord(config.metadataAllocator, config.contentAllocator, chunkSize), metadata)
    yield index

  /** After an attempt of unknown outcome: the index if the registry holds `uuid` under `name` (the attempt committed),
    * `IndexNameInUse` if it holds another id, else the original error
    */
  private[lucene] def recognise(client: AspenClient, name: String, uuid: UUID, err: Throwable)
                               (using ExecutionContext): Future[AspenIndex] =
    client.getRegisteredId(RegistryNamespace, name).transformWith:
      case Success(registered) if registered == uuid => load(client, name, uuid)
      case Success(_) => Future.failed(new IndexNameInUse(name))
      case Failure(_) => Future.failed(err)

  private def requireUsable(chunkSize: Int, requested: Int, content: ObjectAllocator): Future[Unit] =
    if chunkSize > 0 then
      Future.unit
    else
      Future.failed(new UnsupportedContentIda(s"no usable chunk size (requested $requested, " +
        s"allocator limit ${content.maxObjectSize.fold("none")(_.toString)})"))

  /** Opens the index `name`. Fails `NoSuchIndex` if there is none, or if it is being deleted */
  def open(client: AspenClient, name: String)(using ExecutionContext): Future[AspenIndex] =
    client.getRegisteredId(RegistryNamespace, name).recoverWith:
      case _: NoSuchElementException => Future.failed(new NoSuchIndex(name))
    .flatMap(uuid => load(client, name, uuid))

  private def load(client: AspenClient, name: String, uuid: UUID)(using ExecutionContext): Future[AspenIndex] =
    for
      ptr <- client.getRegisteredKeyValueObject(uuid)
      state <- client.read(ptr)
      config = IndexConfigRecord.fromArray(state.contents(Keys.RootConfig).value.bytes)
      status = IndexState.fromArray(state.contents(Keys.RootState).value.bytes)
      index <- status match
        case IndexState.Active => Future.successful(new AspenIndex(client, name, ptr, config))
        case IndexState.Deleting => Future.failed(new NoSuchIndex(name))
    yield index

  /** Deletes the index `name` and frees everything it holds. Fails `NoSuchIndex` if there is none and `IndexInUse`
    * while unexpired leases exist (each judged by its own stored expiry), unless `force`. It first marks the index
    * `Deleting`, after which `open` fails `NoSuchIndex` and no directory can start on it, then frees its fences, file
    * chunks and readers objects, trees and root in batched transactions, and removes the name last. If it fails or
    * crashes midway, calling it again resumes; a resume too fails `IndexInUse` while unexpired leases exist (unless
    * `force`), leaving the index `Deleting`. Directories still open on a forcibly deleted index fail from then on
    */
  def delete(client: AspenClient, name: String, force: Boolean = false, options: DirectoryOptions = DirectoryOptions())
            (using ExecutionContext): Future[Unit] =
    IndexDeletion.run(client, name, force, options)

  /** Fails `UnsupportedContentIda` when the allocator's IDA is known and is not Replication or RandomAccessReedSolomon.
    * A group whose IDA is not fixed is not checked here: the first append fails if its IDA cannot append
    */
  private def checkContentIda(client: AspenClient, id: ObjectAllocatorId)(using ExecutionContext): Future[Unit] =
    val ida: Future[Option[IDA]] = id match
      case PoolObjectAllocatorId(poolId) => client.getStoragePool(poolId).map(p => Some(p.ida))
      case GroupObjectAllocatorId(groupId) => client.getAllocationGroupState(groupId).map(_.ida)
    ida.flatMap:
      case Some(_: Replication) | Some(_: RandomAccessReedSolomon) | None => Future.unit
      case Some(other) => Future.failed(new UnsupportedContentIda(other.toString))
