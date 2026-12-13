package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.aspen.TestLoggingConfig
import io.github.aspen_ddp.lucene.{BlockKey, DiskCacheInUse, DiskCacheOptions, codec}
import org.scalatest.concurrent.Eventually
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}

import java.io.IOException
import java.util.UUID
import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.util.Success

class DiskTierSuite extends AnyFunSuite with Matchers with Eventually:
  // Silences logging in the forked test JVM, as the other suites do
  TestLoggingConfig

  override implicit val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(10, Seconds), interval = Span(20, Millis))

  private val fid = UUID.randomUUID()
  private def key(i: Int) = BlockKey(fid, 0, i * 100, 100)
  private def bytes(i: Int) = Array.fill[Byte](100)(i.toByte)
  private def read(t: DiskTier, k: BlockKey) = Await.result(t.read(k), 10.seconds)
  private def file(root: os.Path, k: BlockKey) = root / "blocks" / DiskBlockFiles.relativePath(k)

  /** Whether another process could take the OS lock on `lockFile`: exits 0 when tryLock fails (the lock is held) */
  private def heldForOtherProcesses(lockFile: os.Path): Unit =
    val src = os.temp.dir() / "TryLock.java"
    os.write(src,
      """import java.nio.channels.FileChannel;
        |import java.nio.file.*;
        |public class TryLock {
        |  public static void main(String[] a) throws Exception {
        |    FileChannel c = FileChannel.open(Path.of(a[0]), StandardOpenOption.WRITE);
        |    System.exit(c.tryLock() == null ? 0 : 1);
        |  }
        |}
        |""".stripMargin)
    val java = os.Path(System.getProperty("java.home")) / "bin" / "java"
    val r = os.proc(java, src, lockFile).call(check = false)
    withClue(r.out.text() + r.err.text())(r.exitCode shouldBe 0)

  test("offer then read returns the bytes; a miss is None at once"):
    val root = os.temp.dir()
    val t = DiskTier.open(DiskCacheOptions(root, 1L << 20))
    try
      t.read(key(9)).value shouldBe Some(Success(None))
      t.offer(key(1), bytes(1))
      eventually(t.contains(key(1)) shouldBe true)
      read(t, key(1)).map(_.toSeq) shouldBe Some(bytes(1).toSeq)
      os.exists(file(root, key(1))) shouldBe true
      t.stats.hits shouldBe 1L
      t.stats.misses shouldBe 1L
    finally t.close()

  test("open creates manifest and cache.lock; a second open fails DiskCacheInUse, also through a symlink; after close it opens again"):
    val root = os.temp.dir()
    val alias = os.temp.dir() / "alias"
    os.symlink(alias, root)
    val t = DiskTier.open(DiskCacheOptions(alias, 1L << 20))
    try
      os.exists(root / "manifest") shouldBe true
      os.exists(root / "cache.lock") shouldBe true
      codec.DiskCacheManifest.parseFrom(os.read.bytes(root / "manifest")).formatVersion shouldBe 1
      a[DiskCacheInUse] should be thrownBy DiskTier.open(DiskCacheOptions(root, 1L << 20))
      a[DiskCacheInUse] should be thrownBy DiskTier.open(DiskCacheOptions(alias, 1L << 20))
      heldForOtherProcesses(root / "cache.lock")
    finally t.close()
    DiskTier.open(DiskCacheOptions(root, 1L << 20)).close()

  test("an unknown manifest version, or a non-empty directory without a manifest, fails open with IOException"):
    val root = os.temp.dir()
    os.write(root / "manifest", codec.DiskCacheManifest(formatVersion = 2).toByteArray)
    val e = intercept[IOException](DiskTier.open(DiskCacheOptions(root, 1L << 20)))
    e shouldNot be(a[DiskCacheInUse])
    e.getMessage should include(root.toString)
    // the failed open released the path
    os.write.over(root / "manifest", codec.DiskCacheManifest(formatVersion = 1).toByteArray)
    DiskTier.open(DiskCacheOptions(root, 1L << 20)).close()

    val stray = os.temp.dir()
    os.write(stray / "stray.txt", "x")
    val e2 = intercept[IOException](DiskTier.open(DiskCacheOptions(stray, 1L << 20)))
    e2 shouldNot be(a[DiskCacheInUse])
    e2.getMessage should include(stray.toString)
    os.exists(stray / "manifest") shouldBe false
    os.exists(stray / "stray.txt") shouldBe true

  test("a directory holding only cache.lock and a leftover manifest temp opens, and the temp is deleted"):
    val root = os.temp.dir()
    os.write(root / "cache.lock", "")
    val tmp = root / s"manifest.${UUID.randomUUID()}.tmp"
    os.write(tmp, "partial")
    val t = DiskTier.open(DiskCacheOptions(root, 1L << 20))
    try
      os.exists(tmp) shouldBe false
      codec.DiskCacheManifest.parseFrom(os.read.bytes(root / "manifest")).formatVersion shouldBe 1
    finally t.close()

  test("size eviction keeps the weight under maxBytes and deletes evicted files"):
    val root = os.temp.dir()
    val w = DiskBlockFiles.encode(key(0), bytes(0)).length
    val t = DiskTier.open(DiskCacheOptions(root, 10L * w))
    try
      (0 until 50).foreach(i => t.offer(key(i), bytes(i)))
      eventually:
        t.cleanUp()
        t.stats.bytes should be > 0L
        t.stats.bytes should be <= (10L * w)
        os.walk(root / "blocks").count(os.isFile(_)) shouldBe (t.stats.bytes / w).toInt
    finally t.close()

  test("a corrupted or vanished file reads as None and leaves the index"):
    val root = os.temp.dir()
    val t = DiskTier.open(DiskCacheOptions(root, 1L << 20))
    try
      t.offer(key(1), bytes(1))
      t.offer(key(2), bytes(2))
      eventually:
        t.contains(key(1)) shouldBe true
        t.contains(key(2)) shouldBe true
      val file1 = file(root, key(1))
      os.write.over(file1, new Array[Byte](os.size(file1).toInt))
      os.remove(file(root, key(2)))
      read(t, key(1)) shouldBe None
      t.contains(key(1)) shouldBe false
      os.exists(file1) shouldBe false
      read(t, key(2)) shouldBe None
      t.contains(key(2)) shouldBe false
      t.stats.misses shouldBe 2L
      t.stats.hits shouldBe 0L
    finally t.close()

  test("failing writes never throw, leave no temps and log at most once per interval"):
    val root = os.temp.dir()
    val t = DiskTier.open(DiskCacheOptions(root, 1L << 20))
    try
      t.beforeWrite = () => throw new IOException("disk full")
      (0 until 200).foreach(i => t.offer(key(i), bytes(i)))
      eventually:
        (!os.exists(root / "blocks") || !os.walk(root / "blocks").exists(_.last.endsWith(".tmp"))) shouldBe true
      Thread.sleep(500)
      t.writeFailuresLogged shouldBe 1L
      t.cleanUp()
      t.stats.bytes shouldBe 0L
    finally t.close()

  test("after close, read is None and offer does nothing"):
    val root = os.temp.dir()
    val t = DiskTier.open(DiskCacheOptions(root, 1L << 20))
    t.offer(key(1), bytes(1))
    eventually(t.contains(key(1)) shouldBe true)
    t.close()
    read(t, key(1)) shouldBe None
    t.offer(key(5), bytes(5))
    Thread.sleep(200)
    t.contains(key(5)) shouldBe false
    os.exists(file(root, key(5))) shouldBe false
    t.close()
