package io.github.aspen_ddp.lucene.impl

import java.io.IOException
import scala.concurrent.duration.FiniteDuration
import scala.util.control.NonFatal
import scala.concurrent.{Await, Future, TimeoutException}

object Blocking:
  /** Waits for `f`. Every failure surfaces as an IOException mentioning `what`; IOExceptions pass through unchanged */
  def await[T](f: Future[T], timeout: FiniteDuration, what: String): T =
    try
      Await.result(f, timeout)
    catch
      case e: IOException => throw e
      case e: TimeoutException => throw new IOException(s"Timed out after $timeout: $what", e)
      case e: InterruptedException =>
        Thread.currentThread().interrupt()
        throw new IOException(s"Interrupted: $what", e)
      case NonFatal(e) => throw new IOException(s"Failed: $what: $e", e)
