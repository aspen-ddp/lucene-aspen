package io.github.aspen_ddp.lucene

import io.github.aspen_ddp.lucene.impl.{AspenIndexOutput, FileTable}
import scala.concurrent.Future

class CappedChunkSuite extends LuceneAspenSuite:
  // A slice size, per store: the pool's maxObjectSize derives from it through the IDA
  override def testPoolMaxSliceSize: Option[Int] = Some(1024 * 1024)

  atest("chunk size is capped by the content allocator"):
    for
      allocator <- client.getAllocator(poolAllocatorId)
      index <- AspenIndex.create(client, testName,
        IndexConfig(poolAllocatorId, poolAllocatorId))(using executionContext)
    yield
      val max = allocator.maxObjectSize.get
      max should be < IndexConfig.DefaultChunkSize
      index.config.chunkSize should be (math.min(IndexConfig.DefaultChunkSize, max))

  atest("round-trips with the chunk size capped by a small maxObjectSize"):
    val bytes = new Array[Byte](3 * 1024 * 1024)
    new scala.util.Random(7).nextBytes(bytes)
    val opts = DirectoryOptions(ioTimeout = scala.concurrent.duration.DurationInt(30).seconds)
    for
      index <- AspenIndex.create(client, testName,
        IndexConfig(poolAllocatorId, poolAllocatorId))(using executionContext)
      t = new FileTable(index, opts)(using executionContext)
      e <- t.create("big", None)
      out = new AspenIndexOutput("big", e, t, index, () => None, opts)(using executionContext)
      _ <- blockingly:
        out.writeBytes(bytes, 0, bytes.length)
        out.close()
      cur <- t.lookup("big", client).map(_.get)
      ptrs <- t.chunkPointers(cur, client)
      parts <- Future.sequence(ptrs.map(p => client.readRange(p, 0, None).map(_.data.getByteArray)))
    yield
      cur.chunkSize should be (index.config.chunkSize)
      cur.chunkCount should be > 1
      parts.dropRight(1).forall(_.length == cur.chunkSize) should be (true)
      parts.flatten.toArray should be (bytes)
