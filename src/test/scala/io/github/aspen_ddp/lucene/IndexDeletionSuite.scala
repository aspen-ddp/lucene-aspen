package io.github.aspen_ddp.lucene

import io.github.aspen_ddp.aspen.client.InvalidObject
import io.github.aspen_ddp.aspen.client.tkvl.TieredKeyValueList
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectPointer}
import io.github.aspen_ddp.lucene.impl.{Checkpoints, Fence, FileEntry, FileTable, IndexDeletion, Keys, LeaseManager,
  NrtCheckpoint, PendingEntry}
import org.apache.lucene.document.{Document, Field, StringField}
import org.apache.lucene.index.{DirectoryReader, IndexWriter, IndexWriterConfig}

import scala.collection.mutable.ArrayBuffer
import scala.concurrent.Future
import scala.concurrent.duration.*

class IndexDeletionSuite extends LuceneAspenSuite:
  private val opts = DirectoryOptions(ioTimeout = 20.seconds, reclaimGrace = Duration.Zero, holder = "test")

  private def doc(id: Int): Document =
    val d = new Document()
    d.add(new StringField("id", id.toString, Field.Store.YES))
    d

  /** Two commits and a merge, so the index has files of several chunks, pending deletions and the write.lock fence */
  private def populate(dir: AspenDirectory): Unit =
    val w = new IndexWriter(dir, new IndexWriterConfig())
    try
      (0 until 50).foreach(i => w.addDocument(doc(i)))
      w.commit()
      (50 until 100).foreach(i => w.addDocument(doc(i)))
      w.commit()
      w.forceMerge(1)
      w.commit()
    finally w.close()

  private def values(tree: TieredKeyValueList): Future[Vector[ValueState]] =
    val found = ArrayBuffer.empty[ValueState]
    tree.foreach: (_, _, vs) =>
      found.synchronized(found += vs)
      Future.unit
    .map(_ => found.synchronized(found.toVector))

  private def nodes(tree: TieredKeyValueList): Future[Vector[ObjectPointer]] =
    val found = ArrayBuffer.empty[ObjectPointer]
    tree.foreachNode: (_, p) =>
      found.synchronized(found += p)
      Future.unit
    .map(_ => found.synchronized(found.toVector))

  /** Every object the index holds: its root, every tree node, chunk, readers object and fence */
  private def allObjects(index: AspenIndex): Future[Vector[ObjectPointer]] =
    for
      treeNodes <- Future.sequence(List(index.files, index.chunks, index.pending, index.leases, index.locks).map(nodes))
      chunks <- values(index.chunks)
      files <- values(index.files)
      pending <- values(index.pending)
      fences <- values(index.locks)
    yield
      Vector(index.root) ++ treeNodes.flatten ++
        chunks.map(vs => DataObjectPointer(vs.value.bytes)) ++
        files.map(vs => FileEntry.fromArray(vs.value.bytes).readers) ++
        pending.map(vs => PendingEntry.fromArray(vs.value.bytes).entry.readers) ++
        fences.map(vs => DataObjectPointer(vs.value.bytes))

  private def isGone(p: ObjectPointer): Future[Boolean] =
    client.readMetadata(p).map(_ => false).recover:
      case i: InvalidObject => i.provesDeletion

  private def allGone(ps: Vector[ObjectPointer]): Future[Boolean] =
    Future.sequence(ps.map(isGone)).map(_.forall(identity))

  /** The name resolves to nothing and can be used again */
  private def nameIsFree(name: String): Future[Unit] =
    for
      e <- AspenIndex.open(client, name).failed
      names <- client.listRegisteredIds(AspenIndex.RegistryNamespace)
      again <- newIndex(name)
    yield
      e shouldBe a [NoSuchIndex]
      names.map(_._1) should not contain name
      again.name should be (name)

  atest("delete refuses while a directory is open"):
    for
      index <- newIndex()
      dir <- blockingly(AspenDirectory.open(index, opts)(using executionContext))
      e <- AspenIndex.delete(client, testName).failed
      reopened <- AspenIndex.open(client, testName)
      _ <- blockingly(dir.close())
    yield
      e shouldBe an [IndexInUse]
      e.asInstanceOf[IndexInUse].liveLeases should be (1)
      reopened.root should be (index.root)

  atest("delete after close frees everything and the name becomes free"):
    for
      index <- newIndex()
      _ <- blockingly:
        val dir = AspenDirectory.open(index, opts)(using executionContext)
        try
          populate(dir)
          // An open reader leaves a registration in each of its files' readers objects until it closes
          DirectoryReader.open(dir).close()
        finally dir.close()
      objects <- allObjects(index)
      uuid <- client.getRegisteredId(AspenIndex.RegistryNamespace, testName)
      _ <- AspenIndex.delete(client, testName)
      gone <- allGone(objects)
      registered <- client.getRegisteredObject(uuid).failed
      _ <- nameIsFree(testName)
    yield
      objects.size should be > 20
      gone should be (true)
      registered shouldBe a [NoSuchElementException]

  atest("delete frees the checkpoint object"):
    for
      index <- newIndex()
      writer = new LeaseManager(index, opts)
      _ <- writer.start()
      fence <- Fence.obtain(index, "write.lock", writer, opts)
      _ <- new Checkpoints(index, new FileTable(index, opts), opts)
        .publish(NrtCheckpoint(fence.epoch, 1, -1, -1, Array[Byte](1), Vector.empty), fence)
      root <- client.read(index.root)
      checkpoint = DataObjectPointer(root.contents(Keys.RootNrt).value.bytes)
      _ <- writer.stop()
      present <- isGone(checkpoint)
      _ <- AspenIndex.delete(client, testName)
      gone <- isGone(checkpoint)
    yield
      present should be (false)
      gone should be (true)

  atest("an expired lease does not block delete"):
    val short = opts.copy(leaseRenewInterval = 200.millis, leaseExpiry = 1.second)
    for
      index <- newIndex()
      _ <- blockingly:
        val dir = AspenDirectory.open(index, short)(using executionContext)
        populate(dir)
        // A crashed reader: its lease and registrations stay behind
        DirectoryReader.open(dir)
        dir.stopLeaseRenewal()
        Thread.sleep(1500)
      objects <- allObjects(index)
      _ <- AspenIndex.delete(client, testName, options = short)
      gone <- allGone(objects)
      _ <- nameIsFree(testName)
    yield gone should be (true)

  atest("force delete succeeds with a live lease"):
    for
      index <- newIndex()
      dir <- blockingly:
        val d = AspenDirectory.open(index, opts)(using executionContext)
        populate(d)
        d
      objects <- allObjects(index)
      _ <- AspenIndex.delete(client, testName, force = true)
      gone <- allGone(objects)
      // Its lease and lock are gone with the index: closing is best effort and does not throw
      _ <- blockingly(dir.close())
      _ <- nameIsFree(testName)
    yield gone should be (true)

  atest("delete resumes after interruption"):
    for
      index <- newIndex()
      _ <- blockingly:
        val dir = AspenDirectory.open(index, opts)(using executionContext)
        try populate(dir) finally dir.close()
      objects <- allObjects(index)
      chunks <- values(index.chunks).map(_.map(vs => DataObjectPointer(vs.value.bytes)))
      // Interrupted once the files were freed: the trees, the root and the name are left
      _ <- IndexDeletion.run(client, testName, force = false, opts, until = IndexDeletion.Phase.Files)
      chunksGone <- allGone(chunks)
      rootGone <- isGone(index.root)
      opened <- AspenIndex.open(client, testName).failed
      _ <- client.getRegisteredId(AspenIndex.RegistryNamespace, testName)
      _ <- AspenIndex.delete(client, testName)
      gone <- allGone(objects)
      _ <- nameIsFree(testName)
    yield
      chunksGone should be (true)
      rootGone should be (false)
      opened shouldBe a [NoSuchIndex]
      gone should be (true)

  atest("a directory cannot open on an index being deleted"):
    for
      index <- newIndex()
      _ <- IndexDeletion.run(client, testName, force = false, opts, until = IndexDeletion.Phase.Marked)
      e <- blockingly(AspenDirectory.open(index, opts)(using executionContext)).failed
      _ <- AspenIndex.delete(client, testName)
    yield e shouldBe a [NoSuchIndex]

  atest("a directory that opens while delete changes the state makes delete fail IndexInUse"):
    @volatile var dir: Option[AspenDirectory] = None
    for
      index <- newIndex()
      // The directory comes up after delete checked the leases and before it marks the index Deleting
      e <- IndexDeletion.run(client, testName, force = false, opts,
        afterCheck = () => blockingly { dir = Some(AspenDirectory.open(index, opts)(using executionContext)) }).failed
      reopened <- AspenIndex.open(client, testName)
      _ <- blockingly(dir.foreach(_.close()))
      _ <- AspenIndex.delete(client, testName)
      _ <- nameIsFree(testName)
    yield
      e shouldBe an [IndexInUse]
      reopened.root should be (index.root)

  private def noneGone(ps: Vector[ObjectPointer]): Future[Boolean] =
    Future.sequence(ps.map(isGone)).map(!_.exists(identity))

  /** Adds a document and commits through `dir`, then counts the documents a fresh reader sees */
  private def writeAndCount(dir: AspenDirectory): Int =
    val w = new IndexWriter(dir, new IndexWriterConfig())
    try
      w.addDocument(doc(1000))
      w.commit()
    finally w.close()
    val r = DirectoryReader.open(dir)
    try r.numDocs() finally r.close()

  atest("a resume finding a live lease fails IndexInUse, frees nothing and leaves the index Deleting"):
    for
      index <- newIndex()
      dir <- blockingly:
        val d = AspenDirectory.open(index, opts)(using executionContext)
        populate(d)
        d
      objects <- allObjects(index)
      // The state a crash leaves between a mark whose check found the live lease and its revert
      _ <- IndexDeletion.run(client, testName, force = true, opts, until = IndexDeletion.Phase.Marked)
      e <- AspenIndex.delete(client, testName).failed
      untouched <- noneGone(objects)
      docs <- blockingly(writeAndCount(dir))
      opened <- AspenIndex.open(client, testName).failed
      _ <- blockingly(dir.close())
      _ <- AspenIndex.delete(client, testName)
      gone <- allGone(objects)
      _ <- nameIsFree(testName)
    yield
      e shouldBe an [IndexInUse]
      untouched should be (true)
      docs should be (101)
      opened shouldBe a [NoSuchIndex]
      gone should be (true)

  atest("a forced delete of a Deleting index with a live lease confirms and completes"):
    for
      index <- newIndex()
      dir <- blockingly:
        val d = AspenDirectory.open(index, opts)(using executionContext)
        populate(d)
        d
      objects <- allObjects(index)
      _ <- IndexDeletion.run(client, testName, force = true, opts, until = IndexDeletion.Phase.Marked)
      _ <- AspenIndex.delete(client, testName, force = true)
      gone <- allGone(objects)
      _ <- blockingly(dir.close())
      _ <- nameIsFree(testName)
    yield gone should be (true)

  atest("a revert loses to a confirmation of the mark"):
    for
      index <- newIndex()
      dir <- blockingly(AspenDirectory.open(index, opts)(using executionContext))
      marker = new IndexDeletion.Run(client, testName, opts)(using executionContext)
      mark <- marker.changeState(index)
      // Another call confirms the mark (forced, so it does not wait for the lease)
      _ <- IndexDeletion.run(client, testName, force = true, opts, until = IndexDeletion.Phase.Marked)
      reverted <- marker.revert(index, mark.get)
      opened <- AspenIndex.open(client, testName).failed
      _ <- blockingly(dir.close())
      _ <- AspenIndex.delete(client, testName)
    yield
      mark should not be empty
      reverted should be (false)
      opened shouldBe a [NoSuchIndex]

  atest("a confirmation after a revert takes the marking path and refuses a live lease"):
    for
      index <- newIndex()
      dir <- blockingly(AspenDirectory.open(index, opts)(using executionContext))
      marker = new IndexDeletion.Run(client, testName, opts)(using executionContext)
      mark <- marker.changeState(index)
      reverted <- marker.revert(index, mark.get)
      e <- AspenIndex.delete(client, testName).failed
      reopened <- AspenIndex.open(client, testName)
      _ <- blockingly(dir.close())
      _ <- AspenIndex.delete(client, testName)
    yield
      reverted should be (true)
      e shouldBe an [IndexInUse]
      reopened.root should be (index.root)

  atest("delete of an unknown name fails NoSuchIndex"):
    AspenIndex.delete(client, "nope").failed.map: e =>
      e shouldBe a [NoSuchIndex]

  /** `f` the first time, nothing after */
  private def once(f: () => Future[Unit]): () => Future[Unit] =
    val done = new java.util.concurrent.atomic.AtomicBoolean(false)
    () => if done.compareAndSet(false, true) then f() else Future.unit

  /** An index with files, closed, and every object it holds */
  private def populated(): Future[(AspenIndex, Vector[ObjectPointer])] =
    for
      index <- newIndex()
      _ <- blockingly:
        val dir = AspenDirectory.open(index, opts)(using executionContext)
        try populate(dir) finally dir.close()
      objects <- allObjects(index)
    yield (index, objects)

  Seq(IndexDeletion.Phase.Fences, IndexDeletion.Phase.Trees).foreach: phase =>
    atest(s"delete resumes after the $phase phase"):
      for
        (_, objects) <- populated()
        _ <- IndexDeletion.run(client, testName, force = false, opts, until = phase)
        opened <- AspenIndex.open(client, testName).failed
        _ <- AspenIndex.delete(client, testName)
        gone <- allGone(objects)
        _ <- nameIsFree(testName)
      yield
        opened shouldBe a [NoSuchIndex]
        gone should be (true)

  atest("a delete overtaken by another that completes succeeds"):
    for
      (_, objects) <- populated()
      _ <- IndexDeletion.run(client, testName, force = false, opts, until = IndexDeletion.Phase.Marked)
      // This call read the root as Deleting; another call then deletes the index completely
      _ <- IndexDeletion.run(client, testName, force = false, opts,
        afterRootRead = once(() => AspenIndex.delete(client, testName)))
      gone <- allGone(objects)
      _ <- nameIsFree(testName)
    yield gone should be (true)

  atest("a lease insert racing the change to Deleting aborts, and its retry fails NoSuchIndex"):
    val entered = scala.concurrent.Promise[Unit]()
    val gate = scala.concurrent.Promise[Unit]()
    for
      index <- newIndex()
      lm = new impl.LeaseManager(index, opts)
      // The insert has read the state as Active; the mark commits before the insert is sent
      _ = lm.beforeLeaseInsert = () =>
        entered.trySuccess(())
        gate.future
      starting = lm.start()
      _ <- entered.future
      _ <- IndexDeletion.run(client, testName, force = false, opts, until = IndexDeletion.Phase.Marked)
      _ = gate.success(())
      e <- starting.failed
      leases <- impl.LeaseManager.readAll(index, client)
      _ <- AspenIndex.delete(client, testName)
    yield
      e shouldBe a [NoSuchIndex]
      leases should be (Map.empty)

  atest("a confirmation that finds the mark reverted takes the marking path and completes"):
    for
      (index, objects) <- populated()
      marker = new IndexDeletion.Run(client, testName, opts)(using executionContext)
      mark <- marker.changeState(index)
      // After this call's lease check found nothing, the marker reverts: the confirmation aborts and finds Active
      _ <- IndexDeletion.run(client, testName, force = false, opts,
        beforeConfirm = once(() => marker.revert(index, mark.get).map(r => assert(r))))
      gone <- allGone(objects)
      _ <- nameIsFree(testName)
    yield gone should be (true)

  Seq(false, true).foreach: force =>
    atest(s"a delete overtaken by another, after which the name is used again, leaves the new index alone (force = $force)"):
      @volatile var recreated: Option[AspenIndex] = None
      for
        (_, objects) <- populated()
        // This call read the old root; another call deletes that index completely and a new one takes the name
        _ <- IndexDeletion.run(client, testName, force, opts, afterRootRead = once(() =>
          for
            _ <- AspenIndex.delete(client, testName)
            fresh <- newIndex(testName)
          yield recreated = Some(fresh)))
        gone <- allGone(objects)
        opened <- AspenIndex.open(client, testName)
        state <- client.read(opened.root)
      yield
        gone should be (true)
        opened.root should be (recreated.get.root)
        impl.IndexState.fromArray(state.contents(impl.Keys.RootState).value.bytes) should be (impl.IndexState.Active)


  atest("delete frees every log segment and the logs tree"):
    for
      index <- newIndex()
      // Two logs of 1000-byte records in 4096-byte segments: several segments each
      _ <- blockingly:
        val dir = AspenDirectory.open(index, opts)(using executionContext)
        try
          val lock = dir.obtainLock(AspenDirectory.WriteLock)
          try
            for name <- Seq("ops", "other") do
              val log = new AspenLog(dir, name, "h1")
              (0 until 15).foreach(i => impl.Blocking.await(log.append(Array.fill[Byte](1000)(i.toByte)), 30.seconds,
                "append"))
          finally lock.close()
        finally dir.close()
      segments <- Future.sequence(Seq("ops", "other").map(name =>
        new impl.LogStore(index, name, opts)(using executionContext).segments(0, Long.MaxValue, client)))
      logNodes <- nodes(index.tree(Keys.RootLogs))
      objects <- allObjects(index)
      _ <- AspenIndex.delete(client, testName)
      segmentsGone <- allGone(segments.flatten.map(_.pointer).toVector)
      nodesGone <- allGone(logNodes)
      gone <- allGone(objects)
      _ <- nameIsFree(testName)
    yield
      all(segments.map(_.size)) should be >= 3
      logNodes should not be empty
      segmentsGone should be (true)
      nodesGone should be (true)
      gone should be (true)

  atest("a forced delete under a live, appending log fences it, and nothing of the log remains"):
    for
      index <- newIndex()
      dir <- blockingly(AspenDirectory.open(index, opts)(using executionContext))
      lock <- blockingly(dir.obtainLock(AspenDirectory.WriteLock))
      log = new AspenLog(dir, "ops", "h1")
      // Appends one 1000-byte record after another, each awaited, until one fails: several segments by then
      acked = new java.util.concurrent.atomic.AtomicInteger(0)
      // Stops appending, without a failure, after a deadline: the delete then failed to fence the log
      appending = blockingly:
        val deadline = 60.seconds.fromNow
        var failure: Option[Throwable] = None
        while failure.isEmpty && deadline.hasTimeLeft() do
          try
            impl.Blocking.await(log.append(Array.fill[Byte](1000)(acked.get.toByte)), 60.seconds, "append")
            acked.incrementAndGet()
          catch case e: Throwable => failure = Some(e)
        failure
      // Fails at once if the appender stopped before 10 appends, and after a deadline
      _ <- blockingly:
        val deadline = 60.seconds.fromNow
        while acked.get < 10 && !appending.isCompleted && deadline.hasTimeLeft() do Thread.sleep(10)
        if acked.get < 10 then
          val why = appending.value.flatMap(_.toOption).flatten.fold("")(e => s": $e")
          throw new AssertionError(s"Only ${acked.get} of 10 appends completed before the delete$why",
            appending.value.flatMap(_.toOption).flatten.orNull)
      // The fences go first, so the log can commit nothing more; the rest of the delete runs after it failed
      _ <- IndexDeletion.run(client, testName, force = true, opts, until = IndexDeletion.Phase.Fences)
      appended <- appending
      failure = appended.getOrElse(throw new AssertionError(
        s"The log kept appending for 60 s after the delete freed the fences (${acked.get} appends)"))
      next <- log.append(Array[Byte](1)).failed
      segments <- new impl.LogStore(index, "ops", opts)(using executionContext).segments(0, Long.MaxValue, client)
      logNodes <- nodes(index.tree(Keys.RootLogs))
      _ <- AspenIndex.delete(client, testName, force = true)
      segmentsGone <- allGone(segments.map(_.pointer))
      nodesGone <- allGone(logNodes)
      // Its lease and lock are gone with the index: closing is best effort and does not throw
      _ <- blockingly(dir.close())
      _ <- nameIsFree(testName)
    yield
      failure shouldBe an [java.io.IOException]
      next shouldBe an [java.io.IOException]
      segments.size should be >= 3
      segmentsGone should be (true)
      nodesGone should be (true)
