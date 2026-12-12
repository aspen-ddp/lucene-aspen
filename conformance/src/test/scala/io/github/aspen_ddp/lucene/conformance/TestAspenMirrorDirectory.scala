package io.github.aspen_ddp.lucene.conformance

import com.carrotsearch.randomizedtesting.RandomizedRunner
import com.carrotsearch.randomizedtesting.annotations.{ThreadLeakFilters, ThreadLeakScope}
import com.carrotsearch.randomizedtesting.annotations.ThreadLeakScope.Scope
import io.github.aspen_ddp.lucene.{DirectoryOptions, MirrorOptions}
import org.apache.lucene.tests.util.QuickPatchThreadsFilter
import org.junit.runner.RunWith

import java.nio.file.Path

/** Lucene's Directory contract tests against `AspenDirectory` in mirror mode, on the fixture of `TestAspenDirectory`.
  * Each test's mirror lives under its temporary path, which is unique per test, so no two directories share one
  */
@RunWith(classOf[RandomizedRunner])
@ThreadLeakScope(Scope.SUITE)
@ThreadLeakFilters(defaultFilters = true, filters = Array(classOf[QuickPatchThreadsFilter], classOf[AspenThreadsFilter]))
class TestAspenMirrorDirectory extends TestAspenDirectory:
  override protected def options(path: Path): DirectoryOptions =
    TestAspenDirectory.Options.copy(mirror = Some(MirrorOptions(os.Path(path.resolve("mirror")))))
