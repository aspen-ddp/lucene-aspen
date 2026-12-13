package io.github.aspen_ddp.lucene

import io.github.aspen_ddp.aspen.TestLoggingConfig
import org.scalatest.concurrent.Eventually
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}

import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.{Await, Future, Promise}
import scala.concurrent.duration.*

class BlockCacheSuite extends AnyFunSuite with Matchers with Eventually:
  // Silences logging in the forked test JVM, as the other suites do
  TestLoggingConfig

  override implicit val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(10, Seconds), interval = Span(20, Millis))

  private val fid = UUID.randomUUID()
  private def blockKey(i: Int, length: Int = 100) = BlockKey(fid, 0, i * 1000, length)
  private def bytes(k: BlockKey) = Array.tabulate[Byte](k.length)(i => (k.offset / 1000 + i).toByte)

  /** The block's bytes, copied out, checked still valid */
  private def bytesOf(b: CachedBlock): Array[Byte] =
    val a = new Array[Byte](b.length)
    b.copyTo(0, a, 0, b.length)
    b.valid(0, b.length) shouldBe true
    a

  private def await[T](f: Future[T]): T = Await.result(f, 10.seconds)

  test("a loaded block is served from off-heap slots on later gets"):
    val c = BlockCache(1L << 20, slotSize = 64)
    val loads = new AtomicInteger
    val k = blockKey(1)
    def load = { loads.incrementAndGet(); Future.successful(bytes(k)) }
    await(c.get(k, load))
    val b = await(c.get(k, load))
    b shouldBe an[OffHeapBlock]
    bytesOf(b).toSeq shouldBe bytes(k).toSeq
    loads.get shouldBe 1
    c.stats.shouldBe((hits = 1L, misses = 1L))
    c.memoryStats.used shouldBe 2L * 64

  test("allocated memory never exceeds maxBytes"):
    val c = BlockCache(10 * 64 + 30, slotSize = 64)
    for i <- 0 until 100 do
      val k = blockKey(i)
      bytesOf(await(c.get(k, Future.successful(bytes(k))))).toSeq shouldBe bytes(k).toSeq
      c.memoryStats.allocated should be <= 640L
      c.memoryStats.capacity shouldBe 640L

  test("with loads completing after get returns, a small cache keeps every new block off-heap, within its bound"):
    val c = BlockCache(10 * 64 + 30, slotSize = 64)
    for i <- 0 until 200 do
      val k = blockKey(i)
      val p = Promise[Array[Byte]]()
      val f = c.get(k, p.future)
      p.success(bytes(k))
      val b = await(f)
      if i >= 1 then
        b shouldBe an[OffHeapBlock]
      bytesOf(b).toSeq shouldBe bytes(k).toSeq
      c.memoryStats.allocated should be <= c.memoryStats.capacity
    c.memoryStats.capacity shouldBe 640L

  test("eviction frees slots and invalidates handles to them"):
    val c = BlockCache(1L << 20, slotSize = 64)
    val loads = new AtomicInteger
    def get(k: BlockKey) = await(c.get(k, { loads.incrementAndGet(); Future.successful(bytes(k)) }))
    val (k1, k2) = (blockKey(1), blockKey(2))
    val h1 = get(k1)
    c.evictAll()
    get(k2)
    h1.valid(0, h1.length) shouldBe false
    bytesOf(get(k1)).toSeq shouldBe bytes(k1).toSeq
    loads.get shouldBe 3

  test("with no free slot a block is served on the heap and not kept"):
    val c = BlockCache(0, slotSize = 64)
    val loads = new AtomicInteger
    val k = blockKey(1)
    def load = { loads.incrementAndGet(); Future.successful(bytes(k)) }
    val b = await(c.get(k, load))
    b shouldBe a[HeapBlock]
    bytesOf(b).toSeq shouldBe bytes(k).toSeq
    c.contains(k) shouldBe false
    await(c.get(k, load))
    loads.get shouldBe 2
    c.memoryStats.used shouldBe 0L

  test("a block completing inside the mapping function with the cache full is served, without eviction there"):
    val c = BlockCache(128, slotSize = 64)
    val Seq(k1, k2, k3, k4) = (1 to 4).map(blockKey(_, 64)): @unchecked
    await(c.get(k1, Future.successful(bytes(k1)))) shouldBe an[OffHeapBlock]
    await(c.get(k2, Future.successful(bytes(k2)))) shouldBe an[OffHeapBlock]
    // Already complete: the fill runs inside Caffeine's compute, where it must not evict
    val b3 = await(c.get(k3, Future.successful(bytes(k3))))
    b3 shouldBe a[HeapBlock]
    bytesOf(b3).toSeq shouldBe bytes(k3).toSeq
    (c.contains(k1) && c.contains(k2)) shouldBe true
    // Completed after `get` returns, so the fill runs on this thread outside the mapping function, and may evict
    val p = Promise[Array[Byte]]()
    val f4 = c.get(k4, p.future)
    p.success(bytes(k4))
    val b4 = await(f4)
    b4 shouldBe an[OffHeapBlock]
    bytesOf(b4).toSeq shouldBe bytes(k4).toSeq
    c.memoryStats.allocated should be <= 128L

  test("getUncached reads disk then load, offers to disk, counts a miss, caches nothing"):
    val c = BlockCache(1L << 20, Some(DiskCacheOptions(os.temp.dir(), 1L << 20)), slotSize = 64)
    try
      Await.result(c.diskTier.get.scanned, 10.seconds)
      val loads = new AtomicInteger
      val k = blockKey(1)
      def load = { loads.incrementAndGet(); Future.successful(bytes(k)) }
      val b = await(c.getUncached(k, load))
      b shouldBe a[HeapBlock]
      bytesOf(b).toSeq shouldBe bytes(k).toSeq
      loads.get shouldBe 1
      c.stats.misses shouldBe 1L
      c.contains(k) shouldBe false
      eventually(c.onDisk(k) shouldBe true)
      bytesOf(await(c.getUncached(k, load))).toSeq shouldBe bytes(k).toSeq
      loads.get shouldBe 1
      c.diskStats.hits shouldBe 1L
      c.contains(k) shouldBe false
    finally c.close()

  test("a failed load is not kept"):
    val c = BlockCache(1L << 20, slotSize = 64)
    val loads = new AtomicInteger
    val k = blockKey(1)
    def load =
      if loads.incrementAndGet() == 1 then Future.failed(new Exception("boom")) else Future.successful(bytes(k))
    an[Exception] should be thrownBy await(c.get(k, load))
    c.contains(k) shouldBe false
    bytesOf(await(c.get(k, load))).toSeq shouldBe bytes(k).toSeq
    loads.get shouldBe 2
