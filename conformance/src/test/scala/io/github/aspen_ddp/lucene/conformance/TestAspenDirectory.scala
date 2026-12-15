package io.github.aspen_ddp.lucene.conformance

import com.carrotsearch.randomizedtesting.{RandomizedRunner, ThreadFilter}
import com.carrotsearch.randomizedtesting.annotations.{ThreadLeakFilters, ThreadLeakScope}
import com.carrotsearch.randomizedtesting.annotations.ThreadLeakScope.Scope
import io.github.aspen_ddp.aspen.{TestLoggingConfig, TestNetwork}
import io.github.aspen_ddp.aspen.client.PoolObjectAllocatorId
import io.github.aspen_ddp.aspen.common.ida.RandomAccessReedSolomon
import io.github.aspen_ddp.aspen.server.host.StoreThreadPool
import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, DirectoryOptions, IndexConfig, NoSuchIndex}
import io.github.aspen_ddp.lucene.impl.{LeaseManager, LocalMirror, Reclaimer}
import org.apache.lucene.store.Directory
import org.apache.lucene.tests.store.BaseDirectoryTestCase
import org.apache.lucene.tests.util.QuickPatchThreadsFilter
import org.junit.{AfterClass, BeforeClass}
import org.junit.runner.RunWith

import java.nio.file.Path
import java.util.concurrent.{ExecutorService, Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.jdk.CollectionConverters.*

/** Lucene's Directory contract tests against `AspenDirectory`. Each test's directory is an index named by the test's
  * temporary path, which is unique per test, in one in-memory Aspen system per class: a `TestNetwork` whose host runs
  * on store threads (as Aspen's `ThreadedHostSuite`), with a thread-pool `ExecutionContext` of its own.
  *
  * Thread leaks are checked per suite (`Scope.SUITE`). `@AfterClass` waits for the fixture client's per-read checker
  * threads to end, then stops the network's host and device threads, its client's timer and the `ExecutionContext`;
  * each directory's leases stop when the test closes the directory. What may be left is covered by filters:
  * `AspenThreadsFilter` for the reclaimer's timer thread, which is shared by every directory of the JVM, started by the
  * first `write.lock` and never stopped (crash-only), likewise the lease-renewal timer thread, started by the first
  * lease, and Lucene's own filter for the idle common-pool workers Caffeine uses.
  *
  * `TestAspenMirrorDirectory` runs the same tests in mirror mode, `TestAspenServeFirstMirrorDirectory` in mirror mode
  * with the serve-first options, and `TestAspenDiskCacheDirectory` in remote mode with a disk tier; JUnit runs this
  * class's `@BeforeClass` and `@AfterClass` for each, with a network of its own.
  *
  * `@RunWith` repeats LuceneTestCase's, as sbt finds JUnit tests by the annotations on the class itself.
  */
@RunWith(classOf[RandomizedRunner])
@ThreadLeakScope(Scope.SUITE)
@ThreadLeakFilters(defaultFilters = true, filters = Array(classOf[QuickPatchThreadsFilter], classOf[AspenThreadsFilter]))
class TestAspenDirectory extends BaseDirectoryTestCase:
  import TestAspenDirectory.*

  override protected def getDirectory(path: Path): Directory =
    given ExecutionContext = ec
    val name = path.toString
    val index = await(AspenIndex.open(net.client, name).recoverWith:
      case _: NoSuchIndex => AspenIndex.create(net.client, name, IndexConfig(allocator, allocator, ChunkSize)))
    AspenDirectory.open(index, options(path))

  /** The options of the directory for the test path `path`; subclasses change the mode */
  protected def options(path: Path): DirectoryOptions = Options

object TestAspenDirectory:
  private val ChunkSize = 4096
  private[conformance] val Options = DirectoryOptions(blockSize = 512, reclaimGrace = scala.concurrent.duration.Duration.Zero, holder = "conformance")
  private val Timeout = 60.seconds

  private var executor: ExecutorService = scala.compiletime.uninitialized
  private var ec: ExecutionContext = scala.compiletime.uninitialized
  private var net: TestNetwork = scala.compiletime.uninitialized

  private def allocator = PoolObjectAllocatorId(net.radicle.poolId)

  private def await[T](f: Future[T]): T = Await.result(f, Timeout)

  @BeforeClass def startNetwork(): Unit =
    TestLoggingConfig // silences Aspen's logging, as its suites do
    val counter = new AtomicInteger(0)
    executor = Executors.newFixedThreadPool(8, r =>
      val t = new Thread(r, s"conformance-ec-${counter.getAndIncrement()}")
      t.setDaemon(true)
      t)
    ec = ExecutionContext.fromExecutorService(executor)
    // The client records its own outcomes, as ThreadedHostSuite's does: with the host on store threads, a read straight
    // after a commit can otherwise find the commit's locks on the old revision
    net = new TestNetwork(ec, Nil, RandomAccessReedSolomon(5, 3, 4, 64),
      threading = _ => new StoreThreadPool(maxThreads = 3),
      hostOptions = TestNetwork.HostOptions(clientStatusCache = true))

  @AfterClass def stopNetwork(): Unit =
    if net != null then
      try
        await(net.waitForTransactionsToComplete())
        joinReadCheckers()
      finally
        net.client.shutdown()
        // Stops the host's threads, its device threads included. Not awaited: what is left is daemon threads
        net.smgr.shutdown()(using ExecutionContext.parasitic)
        net = null
    if executor != null then
      executor.shutdownNow()
      executor.awaitTermination(10, TimeUnit.SECONDS)
      executor = null
      ec = null

  /** The fixture's client starts a checker thread per read, which ends shortly after its read completes. Waits for them
    * while the network still runs: a read cut off by the shutdown would keep its checker for a minute
    */
  private def joinReadCheckers(): Unit =
    val deadline = System.nanoTime() + 10.seconds.toNanos
    Thread.getAllStackTraces.keySet.asScala.filter(_.getName == "waitForReadCompleteThread").foreach: t =>
      t.join(math.max(1L, (deadline - System.nanoTime()) / 1000000L))

/** Threads that outlive the suite by design: the reclaimer's and the lease renewal's timers and the mirrors' retry
  * pool, shared by every directory of the JVM and never stopped, and a disk tier's pool threads, which its `close`
  * shuts down without waiting for
  */
class AspenThreadsFilter extends ThreadFilter:
  override def reject(t: Thread): Boolean =
    t.getName == Reclaimer.ThreadName || t.getName == LeaseManager.ThreadName ||
      t.getName == LocalMirror.RetryThreadName || t.getName.startsWith("lucene-aspen-disk-cache-")
