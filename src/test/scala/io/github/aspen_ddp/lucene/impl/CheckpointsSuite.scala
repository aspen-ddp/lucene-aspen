package io.github.aspen_ddp.lucene.impl

import com.google.protobuf.ByteString
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, KeyValueObjectPointer, ObjectId}
import io.github.aspen_ddp.lucene.{AspenIndex, DirectoryOptions, LuceneAspenSuite, WriterFenced, codec}

import java.io.IOException
import java.util.UUID
import scala.concurrent.Future
import scala.concurrent.duration.*

class CheckpointsSuite extends LuceneAspenSuite:
  private val opts = DirectoryOptions(leaseRenewInterval = 100.millis, leaseExpiry = 1.second, ioTimeout = 10.seconds,
    reclaimGrace = Duration.Zero, holder = "test")

  private case class Setup(index: AspenIndex, writer: LeaseManager, fence: FenceHolder, checkpoints: Checkpoints)

  /** An index whose writer instance holds `write.lock` */
  private def setup(): Future[Setup] =
    for
      index <- newIndex()
      writer = new LeaseManager(index, opts)
      _ <- writer.start()
      fence <- Fence.obtain(index, "write.lock", writer, opts)
    yield Setup(index, writer, fence, checkpoints(index))

  private def checkpoints(index: AspenIndex): Checkpoints =
    new Checkpoints(index, new FileTable(index, opts), opts)

  private def entry(): FileEntry =
    FileEntry(UUID.randomUUID(), FileState.Complete, 1234L, 4096, 1,
      KeyValueObjectPointer(ObjectId(UUID.randomUUID()), radicle.poolId, Array[Byte](1, 2, 3)))

  private def record(epoch: Long, version: Long, nFiles: Int = 2): NrtCheckpoint =
    NrtCheckpoint(epoch, version, -1L, -1L, Array.fill[Byte](20)(version.toByte),
      Vector.tabulate(nFiles)(i => s"_$i.cfs" -> entry()))

  /** The pointer under the root's `nrt` key, if any */
  private def nrtPointer(index: AspenIndex): Future[Option[DataObjectPointer]] =
    client.read(index.root).map(_.contents.get(Keys.RootNrt).map(vs => DataObjectPointer(vs.value.bytes)))

  atest("read is None on a fresh index"):
    for
      s <- setup()
      r <- s.checkpoints.read()
      _ <- s.writer.stop()
    yield r should be (None)

  atest("the first publish allocates the object and sets nrt; a second overwrites it"):
    val r1 = record(1, 1)
    val r2 = record(1, 2)
    for
      s <- setup()
      _ <- s.checkpoints.publish(r1, s.fence)
      p1 <- nrtPointer(s.index)
      read1 <- checkpoints(s.index).read()
      _ <- s.checkpoints.publish(r2, s.fence)
      p2 <- nrtPointer(s.index)
      read2 <- checkpoints(s.index).read()
      _ <- s.writer.stop()
    yield
      read1 should be (Some(r1))
      read2 should be (Some(r2))
      p1 should not be None
      p2.map(_.id) should be (p1.map(_.id))

  atest("two racing first publishes from one holder both succeed and leave one object"):
    val r1 = record(1, 1)
    val r2 = record(1, 2)
    for
      s <- setup()
      _ <- Future.sequence(List(checkpoints(s.index).publish(r1, s.fence), checkpoints(s.index).publish(r2, s.fence)))
      p <- nrtPointer(s.index)
      r <- checkpoints(s.index).read()
      _ <- s.writer.stop()
    yield
      p should not be None
      List(Some(r1), Some(r2)) should contain (r)

  atest("a publish by a taken-over holder fails WriterFenced and changes nothing"):
    val r1 = record(1, 1)
    for
      index <- newIndex()
      leaseA = new LeaseManager(index, opts)
      _ <- leaseA.start()
      leaseB = new LeaseManager(index, opts)
      _ <- leaseB.start()
      holderA <- Fence.obtain(index, "write.lock", leaseA, opts)
      _ <- checkpoints(index).publish(r1, holderA)
      _ <- leaseA.stop()
      holderB <- Fence.obtain(index, "write.lock", leaseB, opts)
      e <- checkpoints(index).publish(record(1, 2), holderA).failed
      r <- checkpoints(index).read()
      _ <- leaseB.stop()
    yield
      holderB.epoch should be (holderA.epoch + 1)
      e shouldBe a [WriterFenced]
      r should be (Some(r1))

  atest("a record over maxBytes fails IOException and the previous record stays"):
    val r1 = record(1, 1)
    for
      s <- setup()
      _ <- s.checkpoints.publish(r1, s.fence)
      _ = s.checkpoints.maxBytes = Some(100)
      e <- s.checkpoints.publish(record(1, 2, nFiles = 10), s.fence).failed
      r <- checkpoints(s.index).read()
      _ <- s.writer.stop()
    yield
      e shouldBe an [IOException]
      r should be (Some(r1))

  atest("an unknown format_version is ignored"):
    for
      s <- setup()
      _ <- s.checkpoints.publish(record(1, 1), s.fence)
      p <- nrtPointer(s.index).map(_.get)
      st <- client.read(p)
      v2 = codec.NrtCheckpoint(2, 1, 1, 0, ByteString.EMPTY, Nil).toByteArray
      _ <- client.transact: tx =>
        tx.overwrite(p, st.revision, DataBuffer(v2))
        Future.unit
      r <- s.checkpoints.read()
      _ <- s.writer.stop()
    yield r should be (None)
