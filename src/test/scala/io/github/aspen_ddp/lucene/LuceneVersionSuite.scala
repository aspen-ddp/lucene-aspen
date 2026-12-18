package io.github.aspen_ddp.lucene

import org.apache.lucene.util.Version
import org.scalatest.funsuite.AnyFunSuite

/** The Lucene the tests run on: the one compiled against, or lucene.test.version's (build.sbt) */
class LuceneVersionSuite extends AnyFunSuite:
  test("the tests run on the Lucene that lucene.test.version names, if set"):
    assert(Version.LATEST.toString == sys.props("lucene.test.version"))
