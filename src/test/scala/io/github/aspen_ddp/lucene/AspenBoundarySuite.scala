package io.github.aspen_ddp.lucene

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** Keeps lucene-aspen an ordinary user of Aspen: no code of ours in Aspen's packages */
class AspenBoundarySuite extends AnyFunSuite with Matchers:
  private val aspenPackage = raw"(?m)^\s*package\s+io\.github\.aspen_ddp\.aspen\b".r

  test("no source file under src/main declares a package in Aspen's namespace"):
    val files = os.walk(os.pwd / "src" / "main").filter(f => f.ext == "scala" || f.ext == "java")
    val offenders = files.filter(f => aspenPackage.findFirstIn(os.read(f)).isDefined)
    offenders shouldBe empty

  test("the scan recognises an Aspen package declaration"):
    aspenPackage.findFirstIn("package io.github.aspen_ddp.aspen.client") should not be empty
    aspenPackage.findFirstIn("package io.github.aspen_ddp.lucene") shouldBe empty
