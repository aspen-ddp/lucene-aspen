package io.github.aspen_ddp.lucene

import io.github.aspen_ddp.aspen.TestLoggingConfig
import io.github.aspen_ddp.lucene.impl.DiskBlockFiles
import org.scalatest.concurrent.Eventually
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}

import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration.*

class BlockCacheDiskSuite extends AnyFunSuite with Matchers with Eventually:
  // Silences logging in the forked test JVM, as the other suites do
  TestLoggingConfig

  override implicit val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(10, Seconds), interval = Span(20, Millis))

  private val fid = UUID.randomUUID()
  private def key(i: Int) = BlockKey(fid, 0, i * 100, 100)
  private def bytes(k: BlockKey) = Array.fill[Byte](k.length)((k.offset / 100).toByte)
  private def weight(k: BlockKey) = DiskBlockFiles.encode(k, bytes(k)).length.toLong
  private val Seq(k1, k2, k3, k4, k5, k6, k7, k8, k9) = (1 to 9).map(key): @unchecked

  /** Loads from "Aspen" made so far */
  private val aspen = new AtomicInteger

  /** The block's bytes, copied out, checked still valid */
  private def bytesOf(b: CachedBlock): Array[Byte] =
    val a = new Array[Byte](b.length)
    b.copyTo(0, a, 0, b.length)
    b.valid(0, b.length) shouldBe true
    a

  private def get(c: BlockCache, k: BlockKey) =
    bytesOf(Await.result(c.get(k, { aspen.incrementAndGet(); Future.successful(bytes(k)) }), 10.seconds))

  /** Counts the tier's block writes as they start */
  private def countWrites(c: BlockCache): AtomicInteger =
    val n = new AtomicInteger
    c.diskTier.get.beforeWrite = () => n.incrementAndGet(): Unit
    n

  test("a block loaded once is served from disk after a restart, without the load"):
    aspen.set(0)
    val root = os.temp.dir()
    val c1 = BlockCache(1L << 20, Some(DiskCacheOptions(root, 1L << 20)))
    get(c1, k1)
    eventually(c1.onDisk(k1) shouldBe true)
    c1.close()
    val c2 = BlockCache(1L << 20, Some(DiskCacheOptions(root, 1L << 20)))
    try
      Await.result(c2.diskTier.get.scanned, 10.seconds)
      get(c2, k1).toSeq shouldBe bytes(k1).toSeq
      aspen.get shouldBe 1
      c2.diskStats.hits shouldBe 1L
      c2.stats.misses shouldBe 1L
      // A disk hit is not written back
      c2.diskTier.get.cleanUp()
      c2.diskStats.bytes shouldBe weight(k1)
    finally c2.close()

  test("a memory hit touches the disk index, so a hot block outlives cold ones on disk"):
    val root = os.temp.dir()
    val c = BlockCache(1L << 20, Some(DiskCacheOptions(root, Seq(k1, k2, k3).map(weight).sum)))
    try
      val tier = c.diskTier.get
      Await.result(tier.scanned, 10.seconds)
      val writes = countWrites(c)
      get(c, k1)
      eventually(c.onDisk(k1) shouldBe true)
      for (k, i) <- Seq(k2, k3, k4, k5, k6).zipWithIndex do
        get(c, k)
        eventually(writes.get shouldBe i + 2)
        get(c, k1)
      eventually:
        tier.cleanUp()
        c.onDisk(k1) shouldBe true
        c.diskStats.bytes should be <= Seq(k1, k2, k3).map(weight).sum
    finally c.close()

  test("a failed load is not written to disk and is retried"):
    val root = os.temp.dir()
    val c = BlockCache(1L << 20, Some(DiskCacheOptions(root, 1L << 20)))
    try
      Await.result(c.diskTier.get.scanned, 10.seconds)
      val writes = countWrites(c)
      val loads = new AtomicInteger
      def load = if loads.incrementAndGet() == 1 then Future.failed(new Exception("boom")) else Future.successful(bytes(k1))
      an[Exception] should be thrownBy Await.result(c.get(k1, load), 10.seconds)
      c.onDisk(k1) shouldBe false
      c.contains(k1) shouldBe false
      bytesOf(Await.result(c.get(k1, load), 10.seconds)).toSeq shouldBe bytes(k1).toSeq
      loads.get shouldBe 2
      eventually(c.onDisk(k1) shouldBe true)
      writes.get shouldBe 1
    finally c.close()

  test("Review Focus 4: a block evicted from disk mid-read is reloaded, never failed"):
    val root = os.temp.dir()
    val keys = Seq(k1, k2, k3)
    val c = BlockCache(100, Some(DiskCacheOptions(root, keys.map(weight).max)))
    try
      Await.result(c.diskTier.get.scanned, 10.seconds)
      given ExecutionContext = ExecutionContext.global
      val runs = (1 to 4).map: t =>
        Future:
          for i <- 0 until 200 do
            val k = keys((i + t) % keys.size)
            get(c, k).toSeq shouldBe bytes(k).toSeq
      Await.result(Future.sequence(runs), 60.seconds)
    finally c.close()

  test("Review Focus 5: after close the cache keeps serving, memory-only"):
    val root = os.temp.dir()
    val c = BlockCache(1L << 20, Some(DiskCacheOptions(root, 1L << 20)))
    get(c, k8)
    eventually(c.onDisk(k8) shouldBe true)
    c.close()
    // On disk before the close, but a closed cache skips its disk tier
    c.onDisk(k8) shouldBe false
    get(c, k9).toSeq shouldBe bytes(k9).toSeq
    c.onDisk(k9) shouldBe false
    c.contains(k9) shouldBe true
    c.close()

  test("without a disk tier: onDisk is false, diskStats zero, close is harmless"):
    val c = BlockCache(1L << 20)
    c.diskTier shouldBe None
    get(c, k7).toSeq shouldBe bytes(k7).toSeq
    c.onDisk(k7) shouldBe false
    c.diskStats.shouldBe((hits = 0L, misses = 0L, bytes = 0L))
    c.close()
    get(c, k7).toSeq shouldBe bytes(k7).toSeq
    c.stats.shouldBe((hits = 1L, misses = 1L))

  /** A cache on `root` whose disk tier has finished its scan */
  private def reopen(root: os.Path): BlockCache =
    val c = BlockCache(1L << 20, Some(DiskCacheOptions(root, 1L << 20)))
    Await.result(c.diskTier.get.scanned, 10.seconds)
    c

  /** Leaves the blocks on disk under `root`, loaded once each */
  private def fill(root: os.Path, keys: BlockKey*): Unit =
    val c = reopen(root)
    keys.foreach(get(c, _))
    eventually(keys.forall(c.onDisk) shouldBe true)
    c.close()

  test("a disk read that throws, even fatally, still completes the get through load, and leaves no hung entry"):
    val root = os.temp.dir()
    fill(root, k1, k2)
    val c = reopen(root)
    try
      // The first read escapes readNow's guarded body with a NonFatal error, the second with a fatal one
      // (`InterruptedException` is fatal to `NonFatal`), rethrown on the io thread after the get is completed
      val reads = new AtomicInteger
      c.diskTier.get.beforeRead = () =>
        if reads.incrementAndGet() == 1 then throw new RuntimeException("read seam")
        else throw new InterruptedException("read seam")
      aspen.set(0)
      for k <- Seq(k1, k2) do
        get(c, k).toSeq shouldBe bytes(k).toSeq
        get(c, k).toSeq shouldBe bytes(k).toSeq
      aspen.get shouldBe 2
      c.stats.shouldBe((hits = 2L, misses = 2L))
    finally c.close()

  test("a corrupted block file on disk falls back to load, with the right bytes"):
    val root = os.temp.dir()
    fill(root, k3)
    val f = root / "blocks" / DiskBlockFiles.relativePath(k3)
    os.write.over(f, new Array[Byte](os.size(f).toInt))
    val c = reopen(root)
    try
      c.onDisk(k3) shouldBe true
      aspen.set(0)
      get(c, k3).toSeq shouldBe bytes(k3).toSeq
      aspen.get shouldBe 1
      c.diskStats.hits shouldBe 0L
      c.diskStats.misses shouldBe 1L
      // The bad file was deleted, and the loaded block written in its place
      eventually(c.onDisk(k3) shouldBe true)
      DiskBlockFiles.decode(k3, os.read.bytes(f)).map(_.toSeq) shouldBe Some(bytes(k3).toSeq)
    finally c.close()
