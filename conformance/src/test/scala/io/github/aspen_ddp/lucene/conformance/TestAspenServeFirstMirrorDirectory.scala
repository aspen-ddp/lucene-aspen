package io.github.aspen_ddp.lucene.conformance

import com.carrotsearch.randomizedtesting.RandomizedRunner
import com.carrotsearch.randomizedtesting.annotations.{ThreadLeakFilters, ThreadLeakScope}
import com.carrotsearch.randomizedtesting.annotations.ThreadLeakScope.Scope
import io.github.aspen_ddp.lucene.{DirectoryOptions, MirrorOptions}
import org.apache.lucene.tests.util.QuickPatchThreadsFilter
import org.junit.runner.RunWith

import java.nio.file.Path

/** Lucene's Directory contract tests against `AspenDirectory` in mirror mode with both serve-first options on: `open`
  * does not wait for the newest commit to be local, and a refresh shows a newer commit before it is local. On the
  * fixture of `TestAspenDirectory`, each test's mirror under its own temporary path
  */
@RunWith(classOf[RandomizedRunner])
@ThreadLeakScope(Scope.SUITE)
@ThreadLeakFilters(defaultFilters = true, filters = Array(classOf[QuickPatchThreadsFilter], classOf[AspenThreadsFilter]))
class TestAspenServeFirstMirrorDirectory extends TestAspenDirectory:
  override protected def options(path: Path): DirectoryOptions =
    TestAspenDirectory.Options.copy(mirror = Some(MirrorOptions(os.Path(path.resolve("mirror")), waitOnOpen = false,
      showBeforeLocal = true)))
