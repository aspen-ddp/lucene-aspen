package io.github.aspen_ddp.lucene.conformance

import com.carrotsearch.randomizedtesting.RandomizedRunner
import com.carrotsearch.randomizedtesting.annotations.{ThreadLeakFilters, ThreadLeakScope}
import com.carrotsearch.randomizedtesting.annotations.ThreadLeakScope.Scope
import io.github.aspen_ddp.lucene.{BlockCache, DirectoryOptions, DiskCacheOptions}
import org.apache.lucene.tests.util.QuickPatchThreadsFilter
import org.junit.{AfterClass, BeforeClass}
import org.junit.runner.RunWith

import java.nio.file.Path

/** Lucene's Directory contract tests against `AspenDirectory` in remote mode with a disk tier below the block cache, on
  * the fixture of `TestAspenDirectory`. One cache serves every test's directory, as one per JVM does in real use; its
  * 16 KiB memory tier (32 blocks of 512 bytes) sends most reads through the disk tier
  */
@RunWith(classOf[RandomizedRunner])
@ThreadLeakScope(Scope.SUITE)
@ThreadLeakFilters(defaultFilters = true, filters = Array(classOf[QuickPatchThreadsFilter], classOf[AspenThreadsFilter]))
class TestAspenDiskCacheDirectory extends TestAspenDirectory:
  override protected def options(path: Path): DirectoryOptions =
    TestAspenDirectory.Options.copy(blockCache = TestAspenDiskCacheDirectory.cache)

object TestAspenDiskCacheDirectory:
  private var cache: BlockCache = scala.compiletime.uninitialized

  @BeforeClass def openCache(): Unit =
    cache = BlockCache(16 * 1024, Some(DiskCacheOptions(os.temp.dir(), 64L << 20)))

  @AfterClass def closeCache(): Unit =
    if cache != null then
      // The suite proves nothing of the tier unless reads went through it
      val hits = cache.diskStats.hits
      cache.close()
      cache = null
      assert(hits > 0, "the disk tier served no block")
