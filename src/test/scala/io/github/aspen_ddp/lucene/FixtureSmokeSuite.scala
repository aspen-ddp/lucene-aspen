package io.github.aspen_ddp.lucene

import io.github.aspen_ddp.aspen.client.TestTransactions
import io.github.aspen_ddp.aspen.common.DataBuffer

class FixtureSmokeSuite extends LuceneAspenSuite:
  atest("RARS pool supports append and range read"):
    val initial = Array.tabulate[Byte](100)(_.toByte)
    val extra = Array.tabulate[Byte](50)(i => (100 + i).toByte)
    for
      allocator <- client.getAllocator(poolAllocatorId)
      tx = TestTransactions.replaySafe(client.newTransaction())
      ptr <- allocator.allocateDataObject(DataBuffer(initial))(using tx)
      _ <- tx.commit()
      pos <- client.readAppendPosition(ptr)
      tx2 = client.newTransaction()
      _ = tx2.append(pos, DataBuffer(extra))
      _ <- tx2.commit()
      rs <- client.readRange(ptr, 90, Some(20))
    yield
      rs.data.getByteArray.toSeq should be ((initial ++ extra).slice(90, 110).toSeq)
