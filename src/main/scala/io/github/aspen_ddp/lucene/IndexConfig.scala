package io.github.aspen_ddp.lucene

import io.github.aspen_ddp.aspen.client.ObjectAllocatorId

/** The configuration of an index, fixed at creation. `chunkSize` is capped at the content allocator's object size limit
  * when the index is created
  */
final case class IndexConfig(metadataAllocator: ObjectAllocatorId, contentAllocator: ObjectAllocatorId,
                             chunkSize: Int = IndexConfig.DefaultChunkSize)

object IndexConfig:
  val DefaultChunkSize: Int = 8 * 1024 * 1024
