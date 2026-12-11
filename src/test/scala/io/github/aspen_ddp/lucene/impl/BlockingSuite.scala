package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.aspen.AspenError
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.io.IOException
import java.nio.file.NoSuchFileException
import scala.concurrent.Future
import scala.concurrent.duration.*

class BlockingSuite extends AnyFunSuite with Matchers:
  test("await maps timeouts and Aspen errors to IOException"):
    val timedOut = intercept[IOException](Blocking.await(Future.never, 50.millis, "never"))
    timedOut.getMessage should include ("never")

    val aspen = new AspenError("aborted") {}
    val mapped = intercept[IOException](Blocking.await(Future.failed(aspen), 1.second, "a transaction"))
    mapped.getMessage should include ("a transaction")
    mapped.getCause shouldBe aspen

    val nsf = new NoSuchFileException("f")
    (intercept[NoSuchFileException](Blocking.await(Future.failed(nsf), 1.second, "x")) eq nsf) shouldBe true

  test("await returns the value"):
    Blocking.await(Future.successful(5), 1.second, "x") shouldBe 5
