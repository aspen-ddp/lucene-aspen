package io.github.aspen_ddp.lucene

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.common.ida.{IDA, RandomAccessReedSolomon}
import io.github.aspen_ddp.aspen.client.{ObjectAllocatorId, PoolObjectAllocatorId}

import scala.concurrent.{ExecutionContext, Future, blocking}

/** Base of the suites that run against an in-memory Aspen system. The pool stores objects with a RandomAccessReedSolomon
  * IDA, as lucene-aspen requires (append and range reads).
  */
abstract class LuceneAspenSuite extends IntegrationTestSuite:
  override def testIda: IDA = RandomAccessReedSolomon(5, 3, 4, 64)

  /** Runs a blocking call off the test's own execution context, as AmoebaFS does for blocking calls in async suites */
  def blockingly[T](fn: => T): Future[T] = Future(blocking(fn))(using ExecutionContext.global)

  def poolAllocatorId: ObjectAllocatorId = PoolObjectAllocatorId(radicle.poolId)

  /** Creates an index on the test pool for both allocators */
  def newIndex(name: String = testName, chunkSize: Int = 4096): Future[AspenIndex] =
    AspenIndex.create(client, name, IndexConfig(poolAllocatorId, poolAllocatorId, chunkSize))(using executionContext)
