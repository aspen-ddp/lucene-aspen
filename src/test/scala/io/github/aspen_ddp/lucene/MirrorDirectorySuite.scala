package io.github.aspen_ddp.lucene

import io.github.aspen_ddp.lucene.impl.{Blocking, LeaseManager, LocalIndexInput, SwitchingIndexInput}
import org.apache.lucene.document.{Document, Field, StringField}
import org.apache.lucene.index.{DirectoryReader, IndexFileNames, IndexWriter, IndexWriterConfig, SegmentInfos, SerialMergeScheduler,
  Term}
import org.apache.lucene.search.{IndexSearcher, TermQuery}
import org.apache.lucene.store.{DataAccessHint, FilterIndexInput, IOContext, LockObtainFailedException,
  MemorySegmentAccessInput}
import org.scalatest.concurrent.Eventually.*
import org.scalatest.time.{Millis, Seconds, Span}

import java.io.IOException
import java.util.UUID
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters.*

/** Mirror reader mode end to end: real `IndexWriter`s and `DirectoryReader`s over mirror and remote directories on one
  * Aspen system. Directories run on the global context, because tests block in the mirror's download hooks
  */
class MirrorDirectorySuite extends LuceneAspenSuite:
  private val opts = DirectoryOptions(leaseRenewInterval = 200.millis, leaseExpiry = 30.seconds,
    reclaimInterval = 1.hour, reclaimGrace = Duration.Zero, ioTimeout = 20.seconds, writeBufferSize = 1024, blockSize = 512, holder = "mirror")

  private given PatienceConfig = PatienceConfig(timeout = Span(30, Seconds), interval = Span(50, Millis))

  private val global = ExecutionContext.global

  private def mirrorOpts(root: os.Path): DirectoryOptions = opts.copy(mirror = Some(MirrorOptions(root)))

  private def remote(index: AspenIndex): AspenDirectory = AspenDirectory.open(index, opts)(using global)

  private def mirrored(index: AspenIndex, root: os.Path): AspenDirectory =
    AspenDirectory.open(index, mirrorOpts(root))(using global)

  private def mirrorOf(d: AspenDirectory) = d.localMirror.get

  private def doc(id: String, kind: String): Document =
    val d = new Document()
    d.add(new StringField("id", id, Field.Store.YES))
    d.add(new StringField("kind", kind, Field.Store.NO))
    d

  private def config(): IndexWriterConfig = new IndexWriterConfig().setMergeScheduler(new SerialMergeScheduler())

  /** Adds `n` docs of `kind` and commits */
  private def commit(w: IndexWriter, kind: String, n: Int): Unit =
    for i <- 0 until n do w.addDocument(doc(s"$kind-$i", kind))
    w.commit()

  private def count(r: DirectoryReader, kind: String): Int =
    new IndexSearcher(r).count(new TermQuery(new Term("kind", kind)))

  private def segmentsIn(names: Array[String]): Set[String] = names.filter(_.startsWith("segments_")).toSet

  private def generation(d: AspenDirectory): Long = mirrorOf(d).shown.map(_.generation).getOrElse(-1L)

  /** The files of the newest commit, as `SegmentInfos` reads them from `d` */
  private def commitFiles(d: AspenDirectory): Set[String] =
    SegmentInfos.readLatestCommit(d).files(true).asScala.toSet

  /** A gate for the mirror's downloads: every file waits in `beforeFile` until `open` */
  private class Gate:
    private val latch = new CountDownLatch(1)
    def hook: UUID => Unit = _ =>
      if !latch.await(30, TimeUnit.SECONDS) then throw new IOException("gate never opened")
    def open(): Unit = latch.countDown()

  private def withDirs[T](dirs: AspenDirectory*)(body: => T): T =
    try body
    finally dirs.foreach(d => try d.close() catch case _: Throwable => ())

  atest("empty index: open returns at once and listAll has no segments_N"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val d = mirrored(index, root)
        withDirs(d):
          segmentsIn(d.listAll()) should be (empty)
          mirrorOf(d).shown should be (None)
          mirrorOf(d).downloadsStarted should be (0L)

  atest("open blocks until the newest commit is local"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val r = remote(index)
        val w = new IndexWriter(r, config())
        withDirs(r):
          commit(w, "a", 5)
          commit(w, "b", 5)
          commit(w, "c", 5)
          w.close()
          val d = mirrored(index, root)
          withDirs(d):
            val shown = mirrorOf(d).shown.get
            shown.files.keySet should be (commitFiles(r))
            shown.files.values.foreach(id => mirrorOf(d).store.isLocal(id) should be (true))
            val reader = DirectoryReader.open(d)
            try reader.numDocs should be (15)
            finally reader.close()

  atest("a new commit stays hidden until its files are local"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val r = remote(index)
        val w = new IndexWriter(r, config())
        withDirs(r):
          commit(w, "a", 3)
          val d = mirrored(index, root)
          val gate = new Gate
          withDirs(d):
            try
              val before = segmentsIn(d.listAll())
              val reader = DirectoryReader.open(d)
              try
                mirrorOf(d).beforeFile = gate.hook
                commit(w, "b", 4)
                segmentsIn(d.listAll()) should be (before)
                DirectoryReader.openIfChanged(reader) should be (null)
                gate.open()
                val next = eventually:
                  val n = DirectoryReader.openIfChanged(reader)
                  n should not be (null)
                  n
                try next.numDocs should be (7)
                finally next.close()
              finally reader.close()
            finally
              gate.open()
              w.close()

  atest("the shown commit survives its remote deletion"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val r = remote(index)
        val w = new IndexWriter(r, config())
        withDirs(r):
          commit(w, "a", 3)
          val d = mirrored(index, root)
          val gate = new Gate
          withDirs(d):
            try
              val shownName = mirrorOf(d).shown.get.segmentsName
              mirrorOf(d).beforeFile = gate.hook
              commit(w, "b", 4)
              r.listAll() should not contain (shownName)
              d.listAll() should contain (shownName)
              d.fileLength(shownName) should be (os.size(root / index.id.toString / mirrorOf(d).shown.get.files(shownName).toString))
              val reader = DirectoryReader.open(d)
              try
                reader.numDocs should be (3)
                count(reader, "a") should be (3)
              finally reader.close()
            finally
              gate.open()
              w.close()

  atest("a commit whose file is deleted mid-download is abandoned for a newer one"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val r = remote(index)
        val w = new IndexWriter(r, config())
        withDirs(r):
          commit(w, "a", 3)
          val d = mirrored(index, root)
          val gate = new Gate
          withDirs(d):
            try
              val n = generation(d)
              mirrorOf(d).beforeFile = gate.hook
              commit(w, "b", 3)
              d.listAll() // starts the download of N+1, which waits at the gate
              for i <- 0 until 3 do w.addDocument(doc(s"c-$i", "c"))
              w.forceMerge(1) // deletes N+1's segment files with commit N+2
              w.commit()
              r.reclaimNow()
              d.listAll()
              gate.open()
              eventually:
                d.listAll()
                generation(d) should be (n + 2)
              val reader = DirectoryReader.open(d)
              try reader.numDocs should be (9)
              finally reader.close()
            finally
              gate.open()
              w.close()

  atest("read-your-writes"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val d = mirrored(index, root)
        withDirs(d):
          val w = new IndexWriter(d, config())
          commit(w, "a", 5)
          for i <- 0 until 3 do w.addDocument(doc(s"x-$i", "x"))
          w.close()
          val reader = DirectoryReader.open(d)
          try reader.numDocs should be (8)
          finally reader.close()
          mirrorOf(d).downloadsStarted should be (0L)

  atest("under write.lock nothing is hidden"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val r = remote(index)
        withDirs(r):
          val w = new IndexWriter(r, config())
          commit(w, "a", 3)
          val d = mirrored(index, root)
          val gate = new Gate
          withDirs(d):
            try
              mirrorOf(d).beforeFile = gate.hook
              commit(w, "b", 4)
              w.close()
              val mine = new IndexWriter(d, config().setOpenMode(IndexWriterConfig.OpenMode.APPEND))
              try mine.getDocStats.maxDoc should be (7)
              finally mine.rollback()
            finally gate.open()

  atest("openInput is local for shown files and remote otherwise"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val r = remote(index)
        withDirs(r):
          val w = new IndexWriter(r, config())
          commit(w, "a", 3)
          w.close()
          val d = mirrored(index, root)
          withDirs(d):
            val shownName = mirrorOf(d).shown.get.segmentsName
            val local = d.openInput(shownName, IOContext.DEFAULT)
            try local shouldBe a [LocalIndexInput]
            finally local.close()
            val out = r.createOutput("remote.bin", IOContext.DEFAULT)
            out.writeBytes(Array[Byte](1, 2, 3), 0, 3)
            out.close()
            val before = d.lookups
            val in = d.openInput("remote.bin", IOContext.DEFAULT)
            try
              in shouldBe a [SwitchingIndexInput]
              in.readByte() should be (1.toByte)
            finally in.close()
            // The mirror's lookup is the remote open's too
            d.lookups - before should be (1)

  atest("restart downloads only missing files"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val r = remote(index)
        withDirs(r):
          val w = new IndexWriter(r, config())
          try
            commit(w, "a", 3)
            mirrored(index, root).close()
            val d = mirrored(index, root)
            withDirs(d):
              mirrorOf(d).downloadsStarted should be (0L)
              val old = commitFiles(r)
              commit(w, "b", 3)
              val added = commitFiles(r) -- old
              d.listAll()
              eventually:
                d.listAll()
                generation(d) should be (SegmentInfos.readLatestCommit(r).getGeneration)
              mirrorOf(d).downloadsStarted should be (added.size.toLong)
          finally w.close()

  atest("a truncated local file is downloaded again at open"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val r = remote(index)
        withDirs(r):
          val w = new IndexWriter(r, config())
          commit(w, "a", 3)
          w.close()
          val first = mirrored(index, root)
          val shown = mirrorOf(first).shown.get
          first.close()
          val id = shown.files(shown.segmentsName)
          val file = root / index.id.toString / id.toString
          val bytes = os.read.bytes(file)
          os.write.over(file, bytes.take(bytes.length / 2))
          val d = mirrored(index, root)
          withDirs(d):
            mirrorOf(d).downloadsStarted should be (1L)
            os.read.bytes(file).toSeq should be (bytes.toSeq)

  atest("a second directory on the same path and index fails MirrorInUse; another index on the path opens"):
    for
      index <- newIndex()
      other <- newIndex(name = testName + "-other")
      result <- blockingly:
        val root = os.temp.dir()
        val d = mirrored(index, root)
        withDirs(d):
          a [MirrorInUse] should be thrownBy mirrored(index, root)
          val o = mirrored(other, root)
          o.close()
          succeed
    yield result

  atest("a failed open releases its lease and mirror lock"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val r = remote(index)
        withDirs(r):
          val w = new IndexWriter(r, config())
          commit(w, "a", 3)
          w.close()
          var failed: AspenDirectory = null
          val thrown = new AtomicBoolean(false)
          an [IOException] should be thrownBy:
            AspenDirectory.open(index, mirrorOpts(root), d =>
              failed = d
              d.localMirror.get.beforeFile = _ =>
                if thrown.compareAndSet(false, true) then throw new IllegalStateException("injected"))(using global)
          thrown.get should be (true)
          val d = mirrored(index, root)
          withDirs(d):
            val leases = Blocking.await(LeaseManager.readAll(index, client)(using global), 20.seconds, "leases")
            leases.keySet should not contain (failed.leaseInstanceId)
            leases.keySet should contain (d.leaseInstanceId)

  atest("a local failure during a download keeps the commit hidden and is retried"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val r = remote(index)
        withDirs(r):
          val w = new IndexWriter(r, config())
          try
            commit(w, "a", 3)
            val d = mirrored(index, root)
            withDirs(d):
              val shownName = mirrorOf(d).shown.get.segmentsName
              val n = generation(d)
              mirrorOf(d).beforeTempWrite = () => throw new IOException("disk full (injected)")
              commit(w, "b", 4)
              d.listAll()
              // The failed target is dropped; listAll retries it, after a back-off, and fails again while the hook is set
              Thread.sleep(500)
              segmentsIn(d.listAll()) should be (Set(shownName))
              val reader = DirectoryReader.open(d)
              try reader.numDocs should be (3)
              finally reader.close()
              mirrorOf(d).beforeTempWrite = () => ()
              eventually:
                d.listAll()
                generation(d) should be > (n)
              val after = DirectoryReader.open(d)
              try after.numDocs should be (7)
              finally after.close()
          finally w.close()

  atest("a download in flight at close creates no file in the mirror folder afterwards"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val r = remote(index)
        withDirs(r):
          val w = new IndexWriter(r, config())
          try
            commit(w, "a", 3)
            val d = mirrored(index, root)
            val m = mirrorOf(d)
            val entered = new CountDownLatch(1)
            val release = new CountDownLatch(1)
            m.beforeTempWrite = () =>
              entered.countDown()
              release.await(30, TimeUnit.SECONDS)
            val started = java.util.concurrent.ConcurrentHashMap.newKeySet[UUID]()
            m.beforeFile = id => started.add(id)
            commit(w, "b", 200)
            d.listAll()
            entered.await(30, TimeUnit.SECONDS) should be (true)
            val sub = os.list(root).head
            def names = os.list(sub).map(_.last).toSet
            d.close()
            // Files local before the close, and none of the in-flight ones, are all that may ever be there
            val settled = names.filterNot(_.endsWith(".tmp"))
            release.countDown()
            eventually { m.downloading should be (false) }
            names.filter(_.endsWith(".tmp")) should be (empty)
            names should be (settled)
            started.asScala.foreach(id => names.filter(_.startsWith(id.toString)) should be (empty))
            os.remove.all(sub)
            Thread.sleep(1000)
            os.exists(sub) should be (false)
          finally w.close()

  atest("localBytes is the size of the complete local files once the newest commit is local"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val r = remote(index)
        val w = new IndexWriter(r, config())
        withDirs(r):
          commit(w, "a", 5)
          commit(w, "b", 5)
          w.close()
          r.localBytes should be (0L)
          val d = mirrored(index, root)
          withDirs(d):
            val shown = mirrorOf(d).shown.get
            d.localBytes should be (shown.files.values.map(id => mirrorOf(d).store.length(id).get).sum)
            d.localBytes should be > 0L

  atest("localBytes counts a download's bytes while it is in flight"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val r = remote(index)
        withDirs(r):
          val w = new IndexWriter(r, config())
          try
            commit(w, "a", 3)
            val d = mirrored(index, root)
            withDirs(d):
              val m = mirrorOf(d)
              val complete = d.localBytes
              val writes = new java.util.concurrent.atomic.AtomicInteger(0)
              val entered = new CountDownLatch(1)
              val release = new CountDownLatch(1)
              m.beforeTempWrite = () =>
                if writes.incrementAndGet() == 2 then
                  entered.countDown()
                  release.await(30, TimeUnit.SECONDS)
              try
                commit(w, "b", 300)
                d.listAll()
                entered.await(30, TimeUnit.SECONDS) should be (true)
                val inFlight = d.localBytes
                inFlight should be > complete
                val total = r.listAll().map(r.fileLength).sum
                inFlight should be < (complete + total)
              finally release.countDown()
              eventually { m.downloading should be (false) }
              d.localBytes should be (os.list(os.Path(m.store.dir.toNIO)).filter(p =>
                p.last.length == 36 && !p.last.endsWith(".tmp")).map(os.size(_)).sum)

  atest("localBytes drops when the sweep removes a file"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val r = remote(index)
        withDirs(r):
          val w = new IndexWriter(r, config())
          commit(w, "a", 3)
          w.close()
          val d = mirrored(index, root)
          withDirs(d):
            val m = mirrorOf(d)
            val before = d.localBytes
            val stray = UUID.randomUUID()
            val t = m.store.openTemp(stray)
            t.write(Array.fill[Byte](100)(1), 0, 100)
            d.localBytes should be (before + 100)
            t.commit()
            d.localBytes should be (before + 100)
            m.sweep(seenBefore = m.store.localIds(), listed = m.shown.get.files.values.toSet) should be (Set(stray))
            d.localBytes should be (before)

  atest("a failing target is retried only after a back-off that doubles; a newer commit is tried at once"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val r = remote(index)
        withDirs(r):
          val w = new IndexWriter(r, config())
          try
            commit(w, "a", 3)
            val d = mirrored(index, root)
            withDirs(d):
              val m = mirrorOf(d)
              val n = generation(d)
              @volatile var now = 0L
              m.nanoTime = () => now
              // Only the listings below retry: the mirror's own retries, on the real clock, are off
              m.scheduleRetry = (_, _) => () => ()
              m.beforeTempWrite = () => throw new IOException("disk full (injected)")
              commit(w, "b", 4)
              // Whether a listAll started a download; waits for it to fail
              def tries(): Boolean =
                val before = m.downloadsStarted
                d.listAll()
                eventually { m.downloading should be (false) }
                m.downloadsStarted > before
              tries() should be (true)
              tries() should be (false)
              now = 999.millis.toNanos
              tries() should be (false)
              now = 1.second.toNanos
              tries() should be (true)
              // The second failure waits twice as long
              now = 2900.millis.toNanos
              tries() should be (false)
              now = 3.seconds.toNanos
              tries() should be (true)
              commit(w, "c", 1)
              tries() should be (true)
              generation(d) should be (n)
              m.beforeTempWrite = () => ()
              now += 1.second.toNanos
              eventually:
                d.listAll()
                generation(d) should be > (n)
              val after = DirectoryReader.open(d)
              try after.numDocs should be (8)
              finally after.close()
          finally w.close()

  test("the back-off of a failing target is 1 s, doubling, at most 60 s"):
    (1 to 9).map(impl.LocalMirror.retryDelay) should be (Seq(1, 2, 4, 8, 16, 32, 60, 60, 60).map(_.seconds))

  atest("concurrent listAll starts one download per file"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val r = remote(index)
        withDirs(r):
          val w = new IndexWriter(r, config())
          try
            commit(w, "a", 3)
            val d = mirrored(index, root)
            val gate = new Gate
            withDirs(d):
              try
                val old = commitFiles(r)
                val atOpen = mirrorOf(d).downloadsStarted
                mirrorOf(d).beforeFile = gate.hook
                commit(w, "b", 3)
                val added = commitFiles(r) -- old
                val start = new CountDownLatch(1)
                val callers = (0 until 16).map: _ =>
                  Future {
                    start.await()
                    for _ <- 0 until 5 do d.listAll()
                  }(using global)
                start.countDown()
                callers.foreach(f => Blocking.await(f, 30.seconds, "listAll callers"))
                gate.open()
                eventually:
                  d.listAll()
                  generation(d) should be (SegmentInfos.readLatestCommit(r).getGeneration)
                mirrorOf(d).downloadsStarted - atOpen should be (added.size.toLong)
              finally gate.open()
          finally w.close()

  atest("a mirror on a one-thread pool downloads and shows a new commit"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val pool = java.util.concurrent.Executors.newFixedThreadPool(1)
        try
          val r = remote(index)
          withDirs(r):
            val w = new IndexWriter(r, config())
            try
              commit(w, "a", 3)
              val d = AspenDirectory.open(index, mirrorOpts(root))(using ExecutionContext.fromExecutorService(pool))
              withDirs(d):
                val n = generation(d)
                commit(w, "b", 4)
                eventually:
                  d.listAll()
                  generation(d) should be > (n)
                val reader = DirectoryReader.open(d)
                try reader.numDocs should be (7)
                finally reader.close()
            finally w.close()
        finally pool.shutdownNow()

  atest("files of a dropped commit are removed once no input has them open"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val r = remote(index)
        withDirs(r):
          val w = new IndexWriter(r, config())
          try
            commit(w, "a", 3)
            commit(w, "b", 3)
            val d = mirrored(index, root)
            withDirs(d):
              val old = mirrorOf(d).shown.get
              val reader = DirectoryReader.open(d)
              try
                w.forceMerge(1)
                w.commit()
                eventually:
                  d.listAll()
                  generation(d) should be > (old.generation)
                d.listAll()
                val dropped = old.files.values.toSet -- mirrorOf(d).shown.get.files.values
                val held = old.files.collect { case (n, id) if n.endsWith(".cfs") => id }.toSet
                held should not be (empty)
                held.foreach(id => mirrorOf(d).store.isLocal(id) should be (true))
                count(reader, "a") should be (3)
                reader.close()
                d.listAll()
                dropped.foreach(id => mirrorOf(d).store.isLocal(id) should be (false))
                mirrorOf(d).shown.get.files.values.foreach(id => mirrorOf(d).store.isLocal(id) should be (true))
                succeed
              finally reader.close()
          finally w.close()

  atest("a file completed after the listing began is kept"):
    newIndex().flatMap: index =>
      blockingly:
        val d = mirrored(index, os.temp.dir())
        withDirs(d):
          val m = mirrorOf(d)
          val once = new AtomicBoolean(false)
          val fresh = new java.util.concurrent.atomic.AtomicReference[Option[UUID]](None)
          val oldListing = new java.util.concurrent.atomic.AtomicReference[Set[UUID]](Set.empty)
          // Between this listAll's table listing and its sweep: a file written through, so local and with a table
          // entry the listing lacks
          m.afterListing = listed =>
            if once.compareAndSet(false, true) then
              oldListing.set(listed)
              val before = m.store.localIds()
              val out = d.createOutput("fresh.bin", IOContext.DEFAULT)
              out.writeBytes(Array[Byte](1, 2, 3), 0, 3)
              out.close()
              fresh.set((m.store.localIds() -- before).headOption)
          // The listing predates the write, so its names lack fresh.bin
          try d.listAll() should not contain ("fresh.bin")
          finally m.afterListing = _ => ()
          val id = fresh.get.getOrElse(fail("the write-through made no local file"))
          oldListing.get should not contain (id)
          // Sweep rule 1 kept it: it was not seen locally before the listing began
          m.store.isLocal(id) should be (true)
          // Negative control: with the local ids taken after the write, the same listing's sweep removes the file
          m.sweep(seenBefore = m.store.localIds(), listed = oldListing.get) should be (Set(id))
          m.store.isLocal(id) should be (false)

  atest("local inputs, clones and slices report isLoaded as unknown, keep MMap's capabilities; closing a clone keeps the file"):
    newIndex().flatMap: index =>
      blockingly:
        val d = mirrored(index, os.temp.dir())
        withDirs(d):
          val out = d.createOutput("view.bin", IOContext.DEFAULT)
          out.writeBytes(Array[Byte](1, 2, 3, 4, 5, 6, 7, 8), 0, 8)
          out.close()
          val id = mirrorOf(d).store.localIds().head
          val in = d.openInput("view.bin", IOContext.DEFAULT)
          try
            in shouldBe a [LocalIndexInput]
            val clone = in.clone()
            val slice = in.slice("s", 2, 4)
            val sliceOfSlice = slice.slice("ss", 1, 2)
            val all = Seq(in, clone, slice, sliceOfSlice, slice.clone())
            all.foreach(_.isLoaded().isPresent should be (false))
            // MMap's capabilities stay visible: memory segments (vectorized postings, off-heap vector scorers) and
            // isEfficientFor
            all.foreach(_ shouldBe a [MemorySegmentAccessInput])
            in.asInstanceOf[MemorySegmentAccessInput].clone() shouldBe a [MemorySegmentAccessInput]
            in.asInstanceOf[MemorySegmentAccessInput].segmentSliceOrNull(0, 8) should not be (null)
            slice.asInstanceOf[MemorySegmentAccessInput].readInt(0) should be (
              FilterIndexInput.unwrap(slice).asInstanceOf[MemorySegmentAccessInput].readInt(0))
            val contexts = Seq(IOContext.DEFAULT, IOContext.READONCE, IOContext.DEFAULT.withHints(DataAccessHint.RANDOM),
              IOContext.DEFAULT.withHints(DataAccessHint.SEQUENTIAL))
            // isEfficientFor arrived in Lucene 10.6: the tests also run on 10.5 (build.sbt, lucene.test.version)
            if org.apache.lucene.util.Version.LATEST.minor >= 6 then
              for i <- all; c <- contexts do i.isEfficientFor(c) should be (FilterIndexInput.unwrap(i).isEfficientFor(c))
            slice.readByte() should be (3.toByte)
            sliceOfSlice.readByte() should be (4.toByte)
            clone.seek(7)
            clone.readByte() should be (8.toByte)
            in.getFilePointer should be (0L)
            // Only the master's close releases the open count: the deleted file stays while the master is open
            clone.close()
            slice.close()
            d.deleteFile("view.bin")
            mirrorOf(d).store.isLocal(id) should be (true)
            in.readByte() should be (1.toByte)
          finally in.close()
          d.listAll()
          mirrorOf(d).store.isLocal(id) should be (false)

  atest("deleteFile removes the local copy unless an input has it open"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val d = mirrored(index, root)
        withDirs(d):
          def write(name: String): UUID =
            val before = mirrorOf(d).store.localIds()
            val out = d.createOutput(name, IOContext.DEFAULT)
            out.writeBytes(Array[Byte](1, 2, 3), 0, 3)
            out.close()
            val added = mirrorOf(d).store.localIds() -- before
            added should have size (1)
            added.head
          val closedId = write("closed.bin")
          val openId = write("open.bin")
          val in = d.openInput("open.bin", IOContext.DEFAULT)
          try
            in shouldBe a [LocalIndexInput]
            val before = d.lookups
            d.deleteFile("closed.bin")
            // The delete itself names the file id it removed
            d.lookups should be (before)
            mirrorOf(d).store.isLocal(closedId) should be (false)
            d.deleteFile("open.bin")
            mirrorOf(d).store.isLocal(openId) should be (true)
            d.listAll()
            mirrorOf(d).store.isLocal(openId) should be (true)
            in.readByte() should be (1.toByte)
          finally in.close()
          d.listAll()
          mirrorOf(d).store.isLocal(openId) should be (false)

  /** A held file is not swept after the writer deletes it; `lockReader` has the reader hold `write.lock` */
  private def heldFileSurvivesSweep(lockReader: Boolean): scala.concurrent.Future[org.scalatest.Assertion] =
    newIndex().flatMap: index =>
      blockingly:
        val writer = mirrored(index, os.temp.dir())
        val reader = mirrored(index, os.temp.dir())
        withDirs(writer, reader):
          val out = writer.createOutput("x", IOContext.DEFAULT)
          out.writeBytes(Array[Byte](1, 2, 3), 0, 3)
          out.close()
          val entry = reader.lookupEntries(Seq("x"))("x")
          reader.ensureLocal(Seq("x" -> entry))
          mirrorOf(reader).store.isLocal(entry.fileId) should be (true)
          val lock = if lockReader then Some(reader.obtainLock(AspenDirectory.WriteLock)) else None
          try
            val release = reader.holdLocal(Set(entry.fileId))
            writer.deleteFile("x")
            reader.listAll()
            mirrorOf(reader).store.isLocal(entry.fileId) should be (true)
            release()
            release()
            reader.listAll()
            mirrorOf(reader).store.isLocal(entry.fileId) should be (false)
          finally lock.foreach(_.close())
          succeed

  atest("a held file is not removed by the sweep or deleteFile until released"):
    heldFileSurvivesSweep(lockReader = false)

  atest("holds apply while the directory holds write.lock"):
    heldFileSurvivesSweep(lockReader = true)

  atest("start removes ids that are not in the table"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val r = remote(index)
        withDirs(r):
          val w = new IndexWriter(r, config())
          commit(w, "a", 3)
          w.close()
          mirrored(index, root).close()
          val stray = root / index.id.toString / UUID.randomUUID().toString
          os.write(stray, Array[Byte](1, 2, 3))
          val d = mirrored(index, root)
          withDirs(d):
            os.exists(stray) should be (false)
            mirrorOf(d).shown.get.files.values.foreach(id => mirrorOf(d).store.isLocal(id) should be (true))
            val reader = DirectoryReader.open(d)
            try reader.numDocs should be (3)
            finally reader.close()

  atest("mirror readers do not pin remote files"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val r = remote(index)
        withDirs(r):
          val w = new IndexWriter(r, config())
          try
            commit(w, "a", 3)
            commit(w, "b", 3)
            val d = mirrored(index, root)
            withDirs(d):
              val reader = DirectoryReader.open(d)
              try
                w.forceMerge(1)
                w.commit()
                val report = r.reclaimNow()
                report.filesPinned should be (0)
                report.filesFreed should be > (0)
                count(reader, "a") should be (3)
                count(reader, "b") should be (3)
              finally reader.close()
          finally w.close()

  private def floored(index: AspenIndex, root: os.Path, floor: AtomicLong): AspenDirectory =
    AspenDirectory.open(index, opts.copy(mirror = Some(MirrorOptions(root, minFreeBytes = () => floor.get))))(
      using global)

  private def usableSpace(root: os.Path): Long = java.nio.file.Files.getFileStore(root.toNIO).getUsableSpace

  /** The bytes of `name` read through `d` */
  private def bytesOf(d: AspenDirectory, name: String): Array[Byte] =
    val in = d.openInput(name, IOContext.DEFAULT)
    try
      val b = new Array[Byte](in.length.toInt)
      in.readBytes(b, 0, b.length)
      b
    finally in.close()

  atest("below the floor a mirror downloads nothing and reads remotely, and resumes once space is free"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val floor = new AtomicLong(usableSpace(root) * 2 + (1L << 30))
        val r = remote(index)
        withDirs(r):
          // Opened on an empty index, so open waits for nothing (see the waitOnOpen tests for an open under the floor)
          val d = floored(index, root, floor)
          withDirs(d):
            val m = mirrorOf(d)
            val w = new IndexWriter(r, config())
            try commit(w, "a", 5)
            finally w.close()
            d.listAll()
            eventually:
              m.heldByFloor should be (true)
              m.downloading should be (false)
            m.downloadsStarted should be (0L)
            m.store.localIds() should be (empty)
            d.localBytes should be (0L)
            m.shown should be (None)
            for name <- commitFiles(r) do
              bytesOf(d, name) should be (bytesOf(r, name))
            m.store.localIds() should be (empty)
            floor.set(0L)
            // Shown at the first refresh, while still held; local once the retried download succeeds
            eventually:
              d.listAll()
              generation(d) should be (SegmentInfos.readLatestCommit(r).getGeneration)
              allLocal(d) should be (true)
            m.heldByFloor should be (false)
            val reader = DirectoryReader.open(d)
            try count(reader, "a") should be (5)
            finally reader.close()

  atest("a target held by the floor becomes local once space is free, with nothing listing the directory"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val floor = new AtomicLong(usableSpace(root) * 2 + (1L << 30))
        val r = remote(index)
        withDirs(r):
          val d = floored(index, root, floor)
          withDirs(d):
            val m = mirrorOf(d)
            val w = new IndexWriter(r, config())
            try commit(w, "a", 5)
            finally w.close()
            // The only listing: it makes the newest commit the target, which the floor holds back
            d.listAll()
            eventually:
              m.heldByFloor should be (true)
              m.downloading should be (false)
            floor.set(0L)
            // No listAll, refresh or waitUntilLocal from here: the mirror retries on its own, after its back-off
            eventually:
              generation(d) should be (SegmentInfos.readLatestCommit(r).getGeneration)
              allLocal(d) should be (true)
            m.heldByFloor should be (false)
            val reader = DirectoryReader.open(d)
            try count(reader, "a") should be (5)
            finally reader.close()

  atest("a mirror on the Aspen system's own serial context retries a held target without blocking that context"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val floor = new AtomicLong(usableSpace(root) * 2 + (1L << 30))
        val r = remote(index)
        withDirs(r):
          // The suite's serial context, the in-memory Aspen system's: a retry that blocked it would stall Aspen
          val d = AspenDirectory.open(index, opts.copy(mirror = Some(MirrorOptions(root,
            minFreeBytes = () => floor.get))))(using executionContext)
          withDirs(d):
            val m = mirrorOf(d)
            val w = new IndexWriter(r, config())
            try commit(w, "a", 5)
            finally w.close()
            d.listAll()
            eventually:
              m.heldByFloor should be (true)
              m.downloading should be (false)
            floor.set(0L)
            eventually:
              allLocal(d) should be (true)
            val reader = DirectoryReader.open(d)
            try count(reader, "a") should be (5)
            finally reader.close()

  atest("a mirror closed while a retry is pending downloads nothing afterwards"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val r = remote(index)
        withDirs(r):
          val w = new IndexWriter(r, config())
          try
            commit(w, "a", 3)
            val d = mirrored(index, root)
            val m = mirrorOf(d)
            try
              m.beforeTempWrite = () => throw new IOException("disk full (injected)")
              commit(w, "b", 4)
              d.listAll()
              eventually:
                m.downloadsStarted should be > (0L)
                m.downloading should be (false)
              // A retry is pending (1 s); one that ran now would succeed and write files
              m.beforeTempWrite = () => ()
            finally d.close()
            val started = m.downloadsStarted
            val sub = os.list(root).head
            val names = os.list(sub).map(_.last).toSet
            Thread.sleep(3000)
            m.downloadsStarted should be (started)
            m.downloading should be (false)
            os.list(sub).map(_.last).toSet should be (names)
          finally w.close()

  /** A file system of this test's own, with the usable space it is given: no other test's reservations or writes
    * touch it
    */
  private final class FakeFileStore(usable: Long) extends java.nio.file.FileStore:
    override def name(): String = "fake"
    override def `type`(): String = "fake"
    override def isReadOnly(): Boolean = false
    override def getTotalSpace(): Long = usable
    override def getUsableSpace(): Long = usable
    override def getUnallocatedSpace(): Long = usable
    override def supportsFileAttributeView(t: Class[? <: java.nio.file.attribute.FileAttributeView]): Boolean = false
    override def supportsFileAttributeView(name: String): Boolean = false
    override def getFileStoreAttributeView[V <: java.nio.file.attribute.FileStoreAttributeView](t: Class[V]): V =
      null.asInstanceOf[V]
    override def getAttribute(attribute: String): AnyRef = throw new UnsupportedOperationException(attribute)

  atest("concurrent downloads reserve their remaining bytes"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val len = 64 * 1024
        val r = remote(index)
        withDirs(r):
          val random = new java.util.Random(42)
          for name <- Seq("x1", "x2") do
            val data = new Array[Byte](len)
            random.nextBytes(data)
            val out = r.createOutput(name, IOContext.DEFAULT)
            out.writeBytes(data, 0, len)
            out.close()
          val usable = 10L * len
          // Room for one file's reservation, not two
          val floor = new AtomicLong(usable - len * 3L / 2)
          val d = floored(index, root, floor)
          withDirs(d):
            val m = mirrorOf(d)
            val fs = new FakeFileStore(usable)
            m.store.fileStoreForTests = Some(() => fs)
            val entries = d.lookupEntries(Seq("x1", "x2"))
            val gate = new Gate
            m.beforeFile = gate.hook
            try
              val downloads = Seq("x1", "x2").map(n => n -> m.downloader.ensureLocal(Seq(n -> entries(n))))
              // The download that reserved first waits at the gate, holding its reservation; the other is held back
              val held = eventually:
                val h = downloads.filter(_._2.value.exists(_.failed.toOption.exists(_.isInstanceOf[impl.FloorHeld])))
                h should have size (1)
                h.head._1
              impl.DiskReservations.reserved(fs) should be (len.toLong)
              gate.open()
              val other = downloads.find(_._1 != held).get
              Blocking.await(other._2, 30.seconds, "the download that reserved")
              m.store.isLocal(entries(other._1).fileId) should be (true)
              m.store.isLocal(entries(held).fileId) should be (false)
              impl.DiskReservations.reserved(fs) should be (0L)
            finally gate.open()

  atest("without a floor a mirror does not look up its file system"):
    newIndex().flatMap: index =>
      blockingly:
        val writer = mirrored(index, os.temp.dir())
        val reader = mirrored(index, os.temp.dir())
        withDirs(writer, reader):
          Seq(writer, reader).foreach: d =>
            mirrorOf(d).store.fileStoreForTests = Some(() => throw new IOException("file system lookup (injected)"))
          val out = writer.createOutput("x", IOContext.DEFAULT)
          out.writeBytes(Array[Byte](1, 2, 3), 0, 3)
          out.close()
          val entry = reader.lookupEntries(Seq("x"))("x")
          mirrorOf(writer).store.isLocal(entry.fileId) should be (true)
          reader.ensureLocal(Seq("x" -> entry))
          mirrorOf(reader).store.isLocal(entry.fileId) should be (true)

  atest("a disk failure mid-download leaves the file remote and the directory working"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val r = remote(index)
        withDirs(r):
          val w = new IndexWriter(r, config())
          try
            commit(w, "a", 3)
            val d = mirrored(index, root)
            withDirs(d):
              val m = mirrorOf(d)
              val shownName = m.shown.get.segmentsName
              val writes = new java.util.concurrent.atomic.AtomicInteger(0)
              m.beforeTempWrite = () =>
                if writes.incrementAndGet() > 1 then throw new IOException("No space left on device")
              commit(w, "b", 300)
              val files = commitFiles(r)
              d.listAll()
              eventually:
                writes.get should be > 1
                m.downloading should be (false)
              m.heldByFloor should be (false)
              segmentsIn(d.listAll()) should be (Set(shownName))
              for name <- files do
                bytesOf(d, name) should be (bytesOf(r, name))
              val entries = d.lookupEntries(files)
              entries.values.exists(e => !m.store.isLocal(e.fileId)) should be (true)
              commit(w, "c", 2)
              val reader = DirectoryReader.open(r)
              try reader.numDocs should be (305)
              finally reader.close()
          finally w.close()

  atest("below the floor a write-through keeps no local copy"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val floor = new AtomicLong(usableSpace(root) * 2 + (1L << 30))
        val d = floored(index, root, floor)
        withDirs(d):
          val m = mirrorOf(d)
          def write(name: String): UUID =
            val out = d.createOutput(name, IOContext.DEFAULT)
            out.writeBytes(Array[Byte](1, 2, 3), 0, 3)
            out.close()
            d.lookupEntries(Seq(name))(name).fileId
          val held = write("held.bin")
          m.store.isLocal(held) should be (false)
          bytesOf(d, "held.bin") should be (Array[Byte](1, 2, 3))
          floor.set(0L)
          m.store.isLocal(write("kept.bin")) should be (true)

  /** A mirror directory with `waitOnOpen` and `showBeforeLocal` as given; `prepare` runs before its mirror starts */
  private def serveFirst(index: AspenIndex, root: os.Path, waitOnOpen: Boolean, showBeforeLocal: Boolean,
                         minFreeBytes: () => Long = MirrorOptions.NoFloor,
                         prepare: AspenDirectory => Unit = _ => ()): AspenDirectory =
    val mirror = MirrorOptions(root, waitOnOpen = waitOnOpen, showBeforeLocal = showBeforeLocal,
      minFreeBytes = minFreeBytes)
    AspenDirectory.open(index, opts.copy(mirror = Some(mirror)), prepare)(using global)

  private def allLocal(d: AspenDirectory): Boolean =
    mirrorOf(d).shown.exists(_.files.values.forall(mirrorOf(d).store.isLocal))

  atest("with waitOnOpen false, open returns before the newest commit is local and reads it remotely"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val r = remote(index)
        val w = new IndexWriter(r, config())
        withDirs(r):
          try
            commit(w, "a", 5)
            commit(w, "b", 5)
            commit(w, "c", 5)
          finally w.close()
          val gate = new Gate
          val started = System.nanoTime()
          val d = serveFirst(index, root, waitOnOpen = false, showBeforeLocal = false,
            prepare = d => mirrorOf(d).beforeFile = gate.hook)
          withDirs(d):
            try
              (System.nanoTime() - started).nanos should be < 5.seconds
              val m = mirrorOf(d)
              m.shown.get.files.keySet should be (commitFiles(r))
              m.store.localIds() should be (empty)
              segmentsIn(d.listAll()) should be (Set(m.shown.get.segmentsName))
              val reader = DirectoryReader.open(d)
              try
                reader.numDocs should be (15)
                count(reader, "c") should be (5)
              finally reader.close()
              m.store.localIds() should be (empty)
              // A shown name that is not local reads remotely and switches once it is local
              val name = m.shown.get.files.keys.filterNot(_.startsWith("segments_")).head
              val in = d.openInput(name, IOContext.DEFAULT)
              try in shouldBe a [SwitchingIndexInput]
              finally in.close()
              gate.open()
              eventually:
                allLocal(d) should be (true)
              val local = DirectoryReader.open(d)
              try local.numDocs should be (15)
              finally local.close()
            finally gate.open()

  atest("with waitOnOpen false, the free-space floor does not fail open, which reads every document remotely"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val floor = new AtomicLong(usableSpace(root) * 2 + (1L << 30))
        val r = remote(index)
        val w = new IndexWriter(r, config())
        withDirs(r):
          try
            commit(w, "a", 5)
            commit(w, "b", 5)
          finally w.close()
          val d = serveFirst(index, root, waitOnOpen = false, showBeforeLocal = false, minFreeBytes = () => floor.get)
          withDirs(d):
            val m = mirrorOf(d)
            m.shown.get.files.keySet should be (commitFiles(r))
            val reader = DirectoryReader.open(d)
            try reader.numDocs should be (10)
            finally reader.close()
            eventually:
              m.heldByFloor should be (true)
            m.store.localIds() should be (empty)
            m.downloadsStarted should be (0L)
            floor.set(0L)
            eventually:
              d.listAll()
              allLocal(d) should be (true)
            m.heldByFloor should be (false)

  atest("while the free-space floor holds a download, a refresh shows a newer commit at once, even without " +
    "showBeforeLocal"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val floor = new AtomicLong(0L)
        val r = remote(index)
        val w = new IndexWriter(r, config())
        withDirs(r):
          try
            commit(w, "a", 5)
            // Opened with no floor: the shown commit is local
            val d = serveFirst(index, root, waitOnOpen = true, showBeforeLocal = false,
              minFreeBytes = () => floor.get)
            withDirs(d):
              val m = mirrorOf(d)
              allLocal(d) should be (true)
              floor.set(usableSpace(root) * 2 + (1L << 30))
              commit(w, "b", 5)
              d.listAll()
              eventually:
                m.heldByFloor should be (true)
                m.downloading should be (false)
              commit(w, "c", 5)
              val newest = SegmentInfos.readLatestCommit(r).getGeneration
              d.listAll()
              generation(d) should be (newest)
              // Shown, not local: its new files are read remotely
              allLocal(d) should be (false)
              val reader = DirectoryReader.open(d)
              try
                reader.numDocs should be (15)
                count(reader, "c") should be (5)
              finally reader.close()
              floor.set(0L)
              eventually:
                d.listAll()
                allLocal(d) should be (true)
              m.heldByFloor should be (false)
              generation(d) should be (newest)
          finally w.close()

  atest("with showBeforeLocal, a refresh shows a newer commit before it is local"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val r = remote(index)
        val w = new IndexWriter(r, config())
        withDirs(r):
          commit(w, "a", 3)
          // waitOnOpen stays true: the options are separate, so open waits for the first commit
          val d = serveFirst(index, root, waitOnOpen = true, showBeforeLocal = true)
          val gate = new Gate
          withDirs(d):
            try
              allLocal(d) should be (true)
              val reader = DirectoryReader.open(d)
              try
                mirrorOf(d).beforeFile = gate.hook
                commit(w, "b", 4)
                val newest = SegmentInfos.readLatestCommit(r)
                segmentsIn(d.listAll()) should be (Set(newest.getSegmentsFileName))
                generation(d) should be (newest.getGeneration)
                allLocal(d) should be (false)
                val next = DirectoryReader.openIfChanged(reader)
                next should not be (null)
                try
                  next.numDocs should be (7)
                  count(next, "b") should be (4)
                finally next.close()
                gate.open()
                eventually:
                  allLocal(d) should be (true)
              finally reader.close()
            finally
              gate.open()
              w.close()

  atest("with showBeforeLocal false and waitOnOpen false, a newer commit is shown only once local"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val r = remote(index)
        val w = new IndexWriter(r, config())
        withDirs(r):
          commit(w, "a", 3)
          val d = serveFirst(index, root, waitOnOpen = false, showBeforeLocal = false)
          val gate = new Gate
          withDirs(d):
            try
              eventually:
                d.listAll()
                allLocal(d) should be (true)
              val before = segmentsIn(d.listAll())
              val reader = DirectoryReader.open(d)
              try
                mirrorOf(d).beforeFile = gate.hook
                commit(w, "b", 4)
                segmentsIn(d.listAll()) should be (before)
                DirectoryReader.openIfChanged(reader) should be (null)
                gate.open()
                val next = eventually:
                  val n = DirectoryReader.openIfChanged(reader)
                  n should not be (null)
                  n
                try next.numDocs should be (7)
                finally next.close()
                allLocal(d) should be (true)
              finally reader.close()
            finally
              gate.open()
              w.close()

  atest("beforeAnyFile holds the downloads of a directory opened without a hook of its own"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val r = remote(index)
        val w = new IndexWriter(r, config())
        withDirs(r):
          try commit(w, "a", 3)
          finally w.close()
          val ids = r.lookupEntries(commitFiles(r)).values.map(_.fileId).toSet
          val gate = new Gate
          val held = new AtomicLong
          // Only this index's files: other suites' mirrors in the JVM are not held
          impl.LocalMirror.beforeAnyFile = id =>
            if ids.contains(id) then
              held.incrementAndGet()
              gate.hook(id)
          try
            val d = serveFirst(index, root, waitOnOpen = false, showBeforeLocal = false)
            withDirs(d):
              eventually:
                held.get should be > 0L
              mirrorOf(d).store.localIds() should be (empty)
              gate.open()
              eventually:
                allLocal(d) should be (true)
          finally
            impl.LocalMirror.beforeAnyFile = _ => ()
            gate.open()

  atest("with showBeforeLocal false and waitOnOpen false, a shown commit not local moves to a newer one at once"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val r = remote(index)
        val w = new IndexWriter(r, config())
        withDirs(r):
          try
            commit(w, "a", 3)
            commit(w, "b", 3)
            val gate = new Gate
            val d = serveFirst(index, root, waitOnOpen = false, showBeforeLocal = false,
              prepare = d => mirrorOf(d).beforeFile = gate.hook)
            withDirs(d):
              try
                val g = generation(d)
                allLocal(d) should be (false)
                for i <- 0 until 3 do w.addDocument(doc(s"c-$i", "c"))
                w.forceMerge(1) // the next commit deletes every file of commit g
                w.commit()
                r.reclaimNow()
                segmentsIn(d.listAll()) should be (Set(SegmentInfos.readLatestCommit(r).getSegmentsFileName))
                generation(d) should be > g
                val reader = DirectoryReader.open(d)
                try
                  reader.numDocs should be (9)
                  count(reader, "c") should be (3)
                finally reader.close()
                gate.open()
                eventually:
                  d.listAll()
                  allLocal(d) should be (true)
              finally gate.open()
          finally w.close()

  /** The generation of the newest commit as `SegmentInfos` and `listCommits` read it from `d`, which must agree */
  private def latestGeneration(d: AspenDirectory): Long =
    val g = SegmentInfos.readLatestCommit(d).getGeneration
    DirectoryReader.listCommits(d).asScala.last.getGeneration should be (g)
    g

  atest("with showBeforeLocal false, taking write.lock shows the newest commit before it is local"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val r = remote(index)
        val w = new IndexWriter(r, config())
        withDirs(r):
          val gate = new Gate
          try
            commit(w, "a", 3)
            val older = SegmentInfos.readLatestCommit(r).getGeneration
            val d = serveFirst(index, root, waitOnOpen = false, showBeforeLocal = false)
            withDirs(d):
              eventually:
                d.listAll()
                allLocal(d) should be (true)
              val reader = DirectoryReader.open(d)
              try
                // Another writer commits; the new commit's downloads are held, so the mirror keeps the older one shown
                mirrorOf(d).beforeFile = gate.hook
                commit(w, "b", 4)
                w.close()
                val newest = SegmentInfos.readLatestCommit(r).getGeneration
                newest should be > older
                latestGeneration(d) should be (older)
                // Taking the write lock shows the newest commit, though it is not local
                val lock = d.obtainLock(IndexWriter.WRITE_LOCK_NAME)
                try
                  generation(d) should be (newest)
                  latestGeneration(d) should be (newest)
                finally lock.close()
                latestGeneration(d) should be (newest)
                segmentsIn(d.listAll()) should be (Set(IndexFileNames.fileNameFromGeneration("segments", "", newest)))
                allLocal(d) should be (false)
                // A writer opens that commit, as every reader of the last commit now does
                val seen = SegmentInfos.readLatestCommit(d)
                val writer = new IndexWriter(d, config().setOpenMode(IndexWriterConfig.OpenMode.APPEND))
                try
                  val nrt = DirectoryReader.open(writer)
                  try
                    nrt.numDocs should be (7)
                    count(nrt, "b") should be (4)
                  finally nrt.close()
                  seen.getGeneration should be (newest)
                finally writer.close()
                // The reader opened on the older commit still reads all its documents
                reader.numDocs should be (3)
                count(reader, "a") should be (3)
                val stored = reader.storedFields()
                val ids = (0 until reader.maxDoc()).map(i => stored.document(i).get("id")).toSet
                ids should be ((0 until 3).map(i => s"a-$i").toSet)
                gate.open()
                eventually:
                  d.listAll()
                  allLocal(d) should be (true)
              finally reader.close()
          finally
            gate.open()
            w.close()

  atest("taking write.lock on a mirror fails, and leaves the lock free, if the newest commit cannot be parsed"):
    newIndex().flatMap: index =>
      blockingly:
        val root = os.temp.dir()
        val r = remote(index)
        withDirs(r):
          val w = new IndexWriter(r, config())
          try commit(w, "a", 3)
          finally w.close()
          val d = serveFirst(index, root, waitOnOpen = false, showBeforeLocal = false)
          withDirs(d):
            eventually:
              d.listAll()
              allLocal(d) should be (true)
            val shownBefore = generation(d)
            // A newest segments_N that is not a commit: written by another directory holding the lock
            val corrupt = "segments_z"
            val held = r.obtainLock(IndexWriter.WRITE_LOCK_NAME)
            try
              val out = r.createOutput(corrupt, IOContext.DEFAULT)
              try out.writeBytes(Array.fill[Byte](64)(7), 64)
              finally out.close()
              r.sync(java.util.List.of(corrupt))
            finally held.close()
            val failure = the [LockObtainFailedException] thrownBy d.obtainLock(IndexWriter.WRITE_LOCK_NAME)
            failure.getMessage should include ("newest commit could not be shown")
            generation(d) should be (shownBefore)
            // The lock is free: another directory takes it at once (lockWait is zero), and so does this one after
            val again = r.obtainLock(IndexWriter.WRITE_LOCK_NAME)
            try r.deleteFile(corrupt)
            finally again.close()
            d.obtainLock(IndexWriter.WRITE_LOCK_NAME).close()
            generation(d) should be (shownBefore)

  /** A directory with three commits, opened with `waitOnOpen = false` and its downloads held by `gate` */
  private def heldOpen(index: AspenIndex, r: AspenDirectory, gate: Gate,
                       minFreeBytes: () => Long = MirrorOptions.NoFloor): AspenDirectory =
    val w = new IndexWriter(r, config())
    try
      commit(w, "a", 5)
      commit(w, "b", 5)
    finally w.close()
    serveFirst(index, os.temp.dir(), waitOnOpen = false, showBeforeLocal = false, minFreeBytes = minFreeBytes,
      prepare = d => mirrorOf(d).beforeFile = gate.hook)

  atest("waitUntilLocal is true once the shown commit is local"):
    newIndex().flatMap: index =>
      blockingly:
        val r = remote(index)
        withDirs(r):
          val gate = new Gate
          try
            val d = heldOpen(index, r, gate)
            withDirs(d):
              allLocal(d) should be (false)
              gate.open()
              d.waitUntilLocal(10.seconds) should be (true)
              allLocal(d) should be (true)
          finally gate.open()

  atest("waitUntilLocal is false at its time limit"):
    newIndex().flatMap: index =>
      blockingly:
        val r = remote(index)
        withDirs(r):
          val gate = new Gate
          try
            val d = heldOpen(index, r, gate)
            withDirs(d):
              val started = System.nanoTime()
              d.waitUntilLocal(200.millis) should be (false)
              val took = (System.nanoTime() - started).nanos
              took should be >= 200.millis
              took should be < 5.seconds
          finally gate.open()

  atest("waitUntilLocal is false at once while the floor holds the download back"):
    newIndex().flatMap: index =>
      blockingly:
        val r = remote(index)
        withDirs(r):
          val gate = new Gate
          gate.open()
          val floor = new AtomicLong(Long.MaxValue / 2)
          val d = heldOpen(index, r, gate, minFreeBytes = () => floor.get)
          withDirs(d):
            val started = System.nanoTime()
            d.waitUntilLocal(30.seconds) should be (false)
            (System.nanoTime() - started).nanos should be < 1.second
            mirrorOf(d).heldByFloor should be (true)
            // The floor is read again when the target is retried, after its back-off
            floor.set(0L)
            eventually:
              d.listAll()
              allLocal(d) should be (true)
            d.waitUntilLocal(Duration.Zero) should be (true)

  atest("waitUntilLocal is true at once in remote mode"):
    newIndex().flatMap: index =>
      blockingly:
        val r = remote(index)
        withDirs(r):
          val w = new IndexWriter(r, config())
          try commit(w, "a", 3)
          finally w.close()
          val started = System.nanoTime()
          r.waitUntilLocal(30.seconds) should be (true)
          (System.nanoTime() - started).nanos should be < 1.second

  atest("waitUntilLocal is false promptly once the directory closes"):
    newIndex().flatMap: index =>
      blockingly:
        val r = remote(index)
        withDirs(r):
          val gate = new Gate
          try
            val d = heldOpen(index, r, gate)
            val waiting = Future(d.waitUntilLocal(30.seconds))(using global)
            Thread.sleep(100)
            val started = System.nanoTime()
            d.close()
            Blocking.await(waiting, 5.seconds, "the wait") should be (false)
            (System.nanoTime() - started).nanos should be < 2.seconds
            d.waitUntilLocal(30.seconds) should be (false)
          finally gate.open()
