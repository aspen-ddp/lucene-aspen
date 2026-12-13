package io.github.aspen_ddp.lucene

import io.github.aspen_ddp.lucene.impl.{AspenIndexInput, AspenIndexOutput, FileTable, LeaseManager}
import org.apache.lucene.store.IOContext

import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch}
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.Random

class OffHeapStressSuite extends LuceneAspenSuite:
  private val opts = DirectoryOptions(ioTimeout = 30.seconds, writeBufferSize = 1024, blockSize = 512,
    readAheadBlocks = 2, holder = "test")

  private val Bound = 8L * 1024

  private def randomBytes(n: Int, seed: Int): Array[Byte] =
    val b = new Array[Byte](n)
    new Random(seed).nextBytes(b)
    b

  private def write(index: AspenIndex, t: FileTable, name: String, bytes: Array[Byte]): Future[Unit] =
    t.create(name, None).flatMap: e =>
      blockingly:
        val out = new AspenIndexOutput(name, e, t, index, None, opts)(using executionContext)
        out.writeBytes(bytes, 0, bytes.length)
        out.close()

  atest("16 threads reading random ranges through a cache far smaller than the data read only the written bytes, " +
    "within the bound"):
    val files = (0 until 4).map(i => s"f$i" -> randomBytes(64 * 1024, 100 + i)).toVector
    val cache = new BlockCache(Bound, slotSize = 256)
    for
      index <- newIndex()
      t = new FileTable(index, opts)
      _ <- Future.sequence(files.map((n, b) => write(index, t, n, b))).map(_ => ())
      lm = new LeaseManager(index, opts)
      _ <- lm.start()
      masters <- blockingly:
        files.map: (n, _) =>
          AspenIndexInput.open(n, index, t, lm, opts.copy(blockCache = cache), IOContext.DEFAULT)(using executionContext)
      result <- blockingly:
        val mismatches = new AtomicInteger
        val errors = new ConcurrentLinkedQueue[Throwable]
        @volatile var running = true
        var maxAllocated = 0L
        var samples = 0L
        val monitor = new Thread(new Runnable:
          def run(): Unit =
            while running do
              val allocated = cache.memoryStats.allocated
              maxAllocated = math.max(maxAllocated, allocated)
              samples += 1
              Thread.sleep(1)
        )
        monitor.setDaemon(true)
        monitor.start()
        val started = System.nanoTime()
        val done = new CountDownLatch(16)
        val threads = (0 until 16).map: tid =>
          val th = new Thread(new Runnable:
            def run(): Unit =
              try
                val rnd = new Random(1000 + tid)
                val ins = masters.map(_.clone())
                for _ <- 0 until 2000 do
                  val f = rnd.nextInt(files.length)
                  val (_, bytes) = files(f)
                  val in = ins(f)
                  rnd.nextInt(3) match
                    case 0 =>
                      val p = rnd.nextInt(bytes.length)
                      in.seek(p)
                      if in.readByte() != bytes(p) then mismatches.incrementAndGet()
                    case 1 =>
                      val p = rnd.nextInt(bytes.length - 3)
                      val expected = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).getInt(p)
                      if in.readInt(p.toLong) != expected then mismatches.incrementAndGet()
                    case _ =>
                      val p = rnd.nextInt(bytes.length)
                      val n = rnd.nextInt(math.min(3000, bytes.length - p) + 1)
                      val buf = new Array[Byte](n)
                      in.seek(p)
                      in.readBytes(buf, 0, n)
                      if !java.util.Arrays.equals(buf, java.util.Arrays.copyOfRange(bytes, p, p + n)) then
                        mismatches.incrementAndGet()
              catch case e: Throwable => errors.add(e)
              finally done.countDown()
          )
          th.start()
          th
        done.await()
        running = false
        monitor.join()
        val secs = (System.nanoTime() - started) / 1e9
        info(f"stress ran $secs%.1f s, $samples samples, max allocated $maxAllocated of $Bound")
        (mismatches.get, errors.asScala.toList, maxAllocated)
      _ <- blockingly(masters.foreach(_.close()))
      _ <- lm.stop()
    yield
      val (mismatches, errors, maxAllocated) = result
      errors shouldBe Nil
      mismatches shouldBe 0
      maxAllocated should be <= Bound
