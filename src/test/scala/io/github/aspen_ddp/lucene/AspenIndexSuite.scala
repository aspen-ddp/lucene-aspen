package io.github.aspen_ddp.lucene

import scala.concurrent.Future
import scala.concurrent.duration.*
import io.github.aspen_ddp.aspen.client.PoolObjectAllocatorId
import io.github.aspen_ddp.aspen.common.pool.PoolId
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

  atest("create and open agree on the index id, and two indexes differ"):
    for
      created <- newIndex()
      opened <- AspenIndex.open(client, testName)
      other <- newIndex(testName + "-other")
    yield
      opened.id should be (created.id)
      other.id should not be created.id

  test("MirrorOptions requires a positive parallelism"):
    an [IllegalArgumentException] should be thrownBy MirrorOptions(os.pwd, 0)
    MirrorOptions(os.pwd).downloadParallelism should be (4)
    DirectoryOptions().mirror should be (None)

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

  atest("concurrent creates of one name: exactly one succeeds, the other fails IndexNameInUse"):
    val cfg = IndexConfig(poolAllocatorId, poolAllocatorId, 4096)
    val attempts = List.fill(4)(AspenIndex.create(client, testName, cfg)(using executionContext).transform(scala.util.Success(_)))
    Future.sequence(attempts).map: results =>
      results.count(_.isSuccess) should be (1)
      all (results.collect { case scala.util.Failure(e) => e }) shouldBe an [IndexNameInUse]

  atest("unknown-outcome recovery: registry holding our id returns the index"):
    for
      index <- newIndex()
      uuid <- client.getRegisteredId(AspenIndex.RegistryNamespace, testName)
      recovered <- AspenIndex.recognise(client, testName, uuid, new RuntimeException("unknown"))(using executionContext)
    yield
      recovered.root should be (index.root)

  atest("unknown-outcome recovery: registry holding another id fails IndexNameInUse"):
    for
      _ <- newIndex()
      e <- AspenIndex.recognise(client, testName, java.util.UUID.randomUUID(), new RuntimeException("unknown"))(using executionContext).failed
    yield
      e shouldBe an [IndexNameInUse]

  atest("unknown-outcome recovery: unregistered name returns the original error"):
    val orig = new RuntimeException("unknown")
    AspenIndex.recognise(client, "absent", java.util.UUID.randomUUID(), orig)(using executionContext).failed.map: e =>
      e should be theSameInstanceAs orig

  atest("open bounds its reads by ioTimeout and fails IOException, not NoSuchIndex"):
    val short = DirectoryOptions(ioTimeout = 300.millis)
    for
      index <- newIndex()
      // The create's finalization reads the root: a silenced read of it would stall it for good
      _ <- waitForTransactionsToComplete()
      started = System.nanoTime()
      e <- net.withObjectReadsSilenced(Set(index.root.id))(AspenIndex.open(client, testName, short).failed)
      elapsed = (System.nanoTime() - started).nanos
    yield
      e shouldBe an [java.io.IOException]
      e should not be a [NoSuchIndex]
      elapsed should be < 5.seconds

  atest("open of an index whose root was freed fails NoSuchIndex"):
    for
      index <- newIndex()
      st <- client.read(index.root)
      _ <- client.transact: tx =>
        tx.setRefcount(index.root, st.refcount, st.refcount.update(0))
        Future.unit
      e <- AspenIndex.open(client, testName).failed
    yield e shouldBe a [NoSuchIndex]

  atest("create surfaces an Aspen failure as an IOException"):
    val nowhere = PoolObjectAllocatorId(PoolId(java.util.UUID.randomUUID()))
    AspenIndex.create(client, testName, IndexConfig(nowhere, poolAllocatorId, 4096), DirectoryOptions(ioTimeout = 2.seconds))
      (using executionContext).failed.map: e =>
        e shouldBe an [java.io.IOException]

  atest("a create whose commit is reported unknown recognises its own index"):
    // The first transaction of the create is the one that makes the index
    net.reportCommitAsUnknown(_ => true)
    for
      created <- newIndex()
      opened <- AspenIndex.open(client, testName)
    yield
      net.pendingUnknownCommits should be (0)
      created.root should be (opened.root)
