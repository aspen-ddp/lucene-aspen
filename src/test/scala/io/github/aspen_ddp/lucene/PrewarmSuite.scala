package io.github.aspen_ddp.lucene

import org.apache.lucene.document.{Document, Field, LongPoint, StringField, TextField}
import org.apache.lucene.index.{DirectoryReader, IndexFileNames, IndexWriter, IndexWriterConfig, NoMergePolicy, Term}
import org.apache.lucene.store.AlreadyClosedException

import java.nio.file.NoSuchFileException
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import scala.concurrent.Await
import scala.concurrent.duration.*

class PrewarmSuite extends LuceneAspenSuite:
  private def options(cache: BlockCache): DirectoryOptions =
    DirectoryOptions(leaseRenewInterval = 200.millis, leaseExpiry = 30.seconds, reclaimInterval = 1.hour,
      ioTimeout = 20.seconds, blockSize = 512, blockCache = cache, holder = "prewarm")

  private val warmAll = PrewarmOptions()

  private def doc(i: Int): Document =
    val d = new Document()
    d.add(new TextField("body", s"text number $i word${i % 17} other${i * 7}", Field.Store.NO))
    d.add(new LongPoint("n", i.toLong))
    d.add(new StringField("id", s"id$i", Field.Store.YES))
    d

  private def config(compound: Boolean = false): IndexWriterConfig =
    new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE).setUseCompoundFile(compound)

  private def add(writer: IndexWriter, from: Int, n: Int): Unit =
    (from until from + n).foreach(i => writer.addDocument(doc(i)))

  /** Every block of `name` is in `cache` */
  private def cachedFully(dir: AspenDirectory, cache: BlockCache, name: String): Boolean =
    keys(dir, name).forall(cache.contains)

  private def keys(dir: AspenDirectory, name: String): Seq[BlockKey] =
    val e = dir.lookupEntries(Seq(name))(name)
    val bs = dir.options.blockSize
    for
      c <- 0 until e.chunkCount
      chunkLength = math.min(e.chunkSize.toLong, e.length - c.toLong * e.chunkSize).toInt
      b <- 0 until (chunkLength + bs - 1) / bs
    yield BlockKey(e.fileId, c, b * bs, math.min(bs, chunkLength - b * bs))

  /** The files of segment `seg` in `dir` with extension `ext` */
  private def segmentFiles(dir: AspenDirectory, seg: String, ext: String): Seq[String] =
    dir.listAll().toSeq.filter(n => (n.startsWith(s"${seg}_") || n.startsWith(s"$seg.")) && n.endsWith(s".$ext"))

  /** Runs `body` on a new index with `docs` documents committed in one segment, given the directory (its own cache) */
  private def withIndex[T](docs: Int = 200, compound: Boolean = false)(
      body: (AspenDirectory, BlockCache, IndexWriter) => T) =
    for
      index <- newIndex()
      res <- blockingly:
        val cache = new BlockCache(1L << 26)
        val dir = AspenDirectory.open(index, options(cache))(using executionContext)
        try
          val writer = new IndexWriter(dir, config(compound))
          try
            add(writer, 0, docs)
            writer.commit()
            body(dir, cache, writer)
          finally writer.close()
        finally dir.close()
    yield res

  private def withReader[T](dir: AspenDirectory)(body: DirectoryReader => T): T =
    val r = DirectoryReader.open(dir)
    try body(r)
    finally r.close()

  atest("warms the listed files of a new reader's segments, in extension order"):
    withIndex(): (dir, cache, _) =>
      withReader(dir): reader =>
        val missesBefore = cache.stats.misses
        val r = Prewarm.run(reader, None, warmAll)
        Await.result(r.finished, 10.seconds)
        (r, r.files.forall(cachedFully(dir, cache, _)), cache.stats.misses - missesBefore)
    .map: (r, cached, misses) =>
      r.files.map(IndexFileNames.getExtension).distinct should be (Vector("tip", "kdi", "nvd", "tim"))
      cached should be (true)
      misses should be > 0L
      r.files.exists(_.endsWith(".fdt")) should be (false)
      r.timedOut should be (false)

  atest("warms only files the previous reader did not use"):
    withIndex(): (dir, _, writer) =>
      withReader(dir): reader1 =>
        add(writer, 1000, 50)
        writer.deleteDocuments(new Term("id", "id3"))
        writer.commit()
        val reader2 = DirectoryReader.openIfChanged(reader1)
        try Prewarm.run(reader2, Some(reader1), warmAll)
        finally reader2.close()
    .map: r =>
      r.files.filter(_.startsWith("_0")) should be (Vector("_0_1.liv"))
      r.files.exists(_.startsWith("_1")) should be (true)

  atest("the byte budget bounds the bytes asked for"):
    withIndex(): (dir, _, _) =>
      withReader(dir)(Prewarm.run(_, None, warmAll.copy(maxBytes = 1000)))
    .map: r =>
      r.bytes should be (1000L)
      r.files.head should endWith (".tip")

  atest("compound segments are warmed through their entries"):
    withIndex(compound = true): (dir, cache, _) =>
      withReader(dir): reader =>
        val r = Prewarm.run(reader, None, warmAll)
        Await.result(r.finished, 10.seconds)
        (r, segmentFiles(dir, "_0", "tip"), keys(dir, "_0.cfs").exists(cache.contains))
    .map: (r, tips, cfsCached) =>
      tips should be (empty)
      r.files.exists(n => n.startsWith("_0") && n.endsWith(".tip")) should be (true)
      cfsCached should be (true)

  atest("the time limit bounds the warm; the task then closes its inputs"):
    val latch = new CountDownLatch(1)
    val calls = new AtomicInteger(0)
    withIndex(): (dir, _, _) =>
      withReader(dir): reader =>
        val start = System.nanoTime()
        val r = Prewarm.run(reader, None, warmAll.copy(timeout = 300.millis), beforeOpen = _ =>
          if calls.incrementAndGet() == 2 then latch.await(10, TimeUnit.SECONDS))
        val elapsed = (System.nanoTime() - start).nanos
        latch.countDown()
        Await.result(r.finished, 10.seconds)
        (r, elapsed)
    .map: (r, elapsed) =>
      elapsed should be < 3.seconds
      r.timedOut should be (true)
      r.files.size should be (1)

  atest("a failing file is logged and the others are still warmed"):
    val firstTip = new AtomicReference[String]()
    withIndex(): (dir, _, _) =>
      withReader(dir): reader =>
        Prewarm.run(reader, None, warmAll, beforeOpen = name =>
          if name.endsWith(".tip") && firstTip.compareAndSet(null, name) then throw new NoSuchFileException(name))
    .map: r =>
      firstTip.get should not be (null)
      r.files should not contain (firstTip.get)
      r.files.nonEmpty should be (true)

  atest("zero maxBytes or zero timeout warms nothing"):
    withIndex(): (dir, cache, _) =>
      withReader(dir): reader =>
        val missesBefore = cache.stats.misses
        val a = Prewarm.run(reader, None, warmAll.copy(maxBytes = 0))
        val b = Prewarm.run(reader, None, warmAll.copy(timeout = Duration.Zero))
        (a.files, b.files, cache.stats.misses - missesBefore)
    .map: (a, b, misses) =>
      a should be (empty)
      b should be (empty)
      misses should be (0L)

  atest("a closed directory propagates AlreadyClosedException"):
    for
      index <- newIndex()
      _ <- blockingly:
        val dir = AspenDirectory.open(index, options(new BlockCache(1L << 26)))(using executionContext)
        val writer = new IndexWriter(dir, config())
        add(writer, 0, 20)
        writer.close()
        val reader = DirectoryReader.open(dir)
        dir.close()
        try intercept[AlreadyClosedException](Prewarm.run(reader, None, warmAll))
        finally reader.close()
    yield succeed

  atest("closing the directory during a warm past its time limit still finishes the task"):
    val latch = new CountDownLatch(1)
    val calls = new AtomicInteger(0)
    for
      index <- newIndex()
      res <- blockingly:
        val dir = AspenDirectory.open(index, options(new BlockCache(1L << 26)))(using executionContext)
        val writer = new IndexWriter(dir, config())
        add(writer, 0, 20)
        writer.close()
        val reader = DirectoryReader.open(dir)
        try
          val r = Prewarm.run(reader, None, warmAll.copy(timeout = 200.millis), beforeOpen = _ =>
            if calls.incrementAndGet() == 2 then latch.await(10, TimeUnit.SECONDS))
          dir.close()
          latch.countDown()
          Await.result(r.finished, 10.seconds)
          r.timedOut
        finally reader.close()
    yield res should be (true)

  atest("a reader with no segments warms nothing"):
    withIndex(docs = 0): (dir, _, _) =>
      withReader(dir)(Prewarm.run(_, None, warmAll))
    .map(_.files should be (empty))

  atest("the same reader as previous warms nothing; a closed previous counts as none"):
    withIndex(): (dir, _, writer) =>
      val reader1 = DirectoryReader.open(dir)
      val same = Prewarm.run(reader1, Some(reader1), warmAll)
      add(writer, 1000, 50)
      writer.commit()
      val reader2 = DirectoryReader.openIfChanged(reader1)
      reader1.close()
      try (same, Prewarm.run(reader2, Some(reader1), warmAll))
      finally reader2.close()
    .map: (same, closedPrevious) =>
      same.files should be (empty)
      closedPrevious.files.exists(_.startsWith("_0")) should be (true)
      closedPrevious.files.exists(_.startsWith("_1")) should be (true)

  test("extensions with a dot or upper case are rejected"):
    an[IllegalArgumentException] should be thrownBy PrewarmOptions(extensions = Vector(".tip"))
    an[IllegalArgumentException] should be thrownBy PrewarmOptions(extensions = Vector("TIP"))
    an[IllegalArgumentException] should be thrownBy PrewarmOptions(extensions = Vector(""))
    an[IllegalArgumentException] should be thrownBy PrewarmOptions(maxBytes = -1)

  atest("warm works on a plain openIfChanged reader"):
    withIndex(): (dir, cache, writer) =>
      withReader(dir): reader1 =>
        add(writer, 1000, 50)
        writer.commit()
        val reader2 = DirectoryReader.openIfChanged(reader1)
        try
          Prewarm.warm(reader2, Some(reader1), warmAll)
          val tips = segmentFiles(dir, "_1", "tip")
          (tips, tips.forall(cachedFully(dir, cache, _)))
        finally reader2.close()
    .map: (tips, cached) =>
      tips should not be (empty)
      cached should be (true)
