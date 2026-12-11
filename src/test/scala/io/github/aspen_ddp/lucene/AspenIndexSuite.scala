package io.github.aspen_ddp.lucene

import io.github.aspen_ddp.aspen.common.ida.{IDA, ReedSolomon}
import io.github.aspen_ddp.aspen.common.objects.Key
import io.github.aspen_ddp.aspen.common.objects.Insert
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import io.github.aspen_ddp.lucene.impl.{IndexState, Keys}

class AspenIndexSuite extends LuceneAspenSuite:
  private val ClassicRs = "classic ReedSolomon content allocator fails UnsupportedContentIda"

  override def testIdaFor(name: String): IDA =
    if name == ClassicRs then ReedSolomon(5, 3, 4) else testIda

  atest("create then open returns the same root and config"):
    for
      created <- newIndex()
      opened <- AspenIndex.open(client, testName)
    yield
      opened.root should be (created.root)
      opened.config should be (created.config)
      created.config.chunkSize should be (4096)

  atest("created index holds state and empty trees"):
    for
      index <- newIndex()
      state <- client.read(index.root)
      first <- index.files.get(Key("x"))
    yield
      state.contents.keySet should be (Set(Keys.RootConfig, Keys.RootState, Keys.FilesTree, Keys.ChunksTree,
        Keys.PendingTree, Keys.LeasesTree, Keys.LocksTree))
      first should be (None)

  atest("create with a taken name fails IndexNameInUse"):
    for
      _ <- newIndex()
      r <- newIndex().failed
    yield
      r shouldBe an [IndexNameInUse]

  atest("open of an unknown name fails NoSuchIndex"):
    AspenIndex.open(client, "nope").failed.map: e =>
      e shouldBe a [NoSuchIndex]

  atest(ClassicRs):
    newIndex().failed.map: e =>
      e shouldBe an [UnsupportedContentIda]

  atest("open of a Deleting index fails NoSuchIndex"):
    for
      index <- newIndex()
      before <- client.read(index.root)
      tx = client.newTransaction()
      _ = tx.update(index.root, None, None,
        List(KeyValueUpdate.KeyRevision(Keys.RootState, before.contents(Keys.RootState).revision)), List(Insert(Keys.RootState, IndexState.Deleting.toArray)))
      _ <- tx.commit()
      e <- AspenIndex.open(client, testName).failed
    yield
      e shouldBe a [NoSuchIndex]
