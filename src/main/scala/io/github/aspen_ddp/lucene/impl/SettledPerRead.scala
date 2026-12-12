package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.aspen.client.{AppendPosition, AspenClient, DataObjectRangeState, DataObjectState,
  KeyValueObjectState, MetadataObjectState, ObjectReader, RangedWrite, RangedWriteState}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyOrdering, KeyValueObjectPointer, ObjectPointer}

import scala.concurrent.Future
import scala.concurrent.duration.FiniteDuration

/** Settled reads (`AspenClient.settledReader`), each bounded by `timeout` from its own start. For long iterations, such
  * as a walk of a whole tree, where `settledReaderBy` would put one deadline on every page
  */
final class SettledPerRead(val client: AspenClient, timeout: FiniteDuration) extends ObjectReader:
  private def reader: ObjectReader = client.settledReaderBy(timeout.fromNow)

  def read(pointer: DataObjectPointer, comment: String): Future[DataObjectState] = reader.read(pointer, comment)

  def read(pointer: KeyValueObjectPointer, comment: String): Future[KeyValueObjectState] = reader.read(pointer, comment)

  def readKeys(pointer: KeyValueObjectPointer, keys: List[Key], comment: String): Future[KeyValueObjectState] =
    reader.readKeys(pointer, keys, comment)

  def readKeyRange(pointer: KeyValueObjectPointer, startKey: Key, endKey: Key, ordering: KeyOrdering,
                   comment: String): Future[KeyValueObjectState] =
    reader.readKeyRange(pointer, startKey, endKey, ordering, comment)

  def readMetadata(pointer: ObjectPointer, comment: String): Future[MetadataObjectState] =
    reader.readMetadata(pointer, comment)

  def readRange(pointer: DataObjectPointer, offset: Int, length: Option[Int], comment: String): Future[DataObjectRangeState] =
    reader.readRange(pointer, offset, length, comment)

  def readRanges(pointer: DataObjectPointer, ranges: List[(Int, Int)], comment: String): Future[List[DataObjectRangeState]] =
    reader.readRanges(pointer, ranges, comment)

  def readRangedWriteState(pointer: DataObjectPointer, writes: List[RangedWrite], comment: String): Future[RangedWriteState] =
    reader.readRangedWriteState(pointer, writes, comment)

  def readAppendPosition(pointer: DataObjectPointer, comment: String): Future[AppendPosition] =
    reader.readAppendPosition(pointer, comment)
