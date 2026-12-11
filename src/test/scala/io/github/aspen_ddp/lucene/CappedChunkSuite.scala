package io.github.aspen_ddp.lucene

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
