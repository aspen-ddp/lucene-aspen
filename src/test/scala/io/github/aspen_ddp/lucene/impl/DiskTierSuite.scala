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
      Await.result(t.scanned, 10.seconds)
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
      os.isDir(root / "blocks") shouldBe true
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

  /** The size of block `i`'s file; it varies a little with the key */
  private def size(i: Int): Long = DiskBlockFiles.encode(key(i), bytes(i)).length.toLong
  private val w = size(0)

  /** Writes block `i`'s file directly, as a previous run of the tier would have left it */
  private def place(root: os.Path, i: Int): Unit =
    os.write(file(root, key(i)), DiskBlockFiles.encode(key(i), bytes(i)), createFolders = true)

  test("a reopened tier serves the blocks written before"):
    val root = os.temp.dir()
    val opts = DiskCacheOptions(root, 1L << 20)
    val t1 = DiskTier.open(opts)
    (0 until 5).foreach(i => t1.offer(key(i), bytes(i)))
    eventually((0 until 5).forall(i => t1.contains(key(i))) shouldBe true)
    t1.close()
    val t2 = DiskTier.open(opts)
    try
      Await.result(t2.scanned, 10.seconds)
      (0 until 5).foreach(i => t2.contains(key(i)) shouldBe true)
      (0 until 5).foreach(i => read(t2, key(i)).map(_.toSeq) shouldBe Some(bytes(i).toSeq))
      t2.cleanUp()
      t2.stats.bytes shouldBe (0 until 5).map(size).sum
    finally t2.close()

  test("the scan deletes temps and foreign names, keeps block files"):
    val root = os.temp.dir()
    DiskTier.open(DiskCacheOptions(root, 1L << 20)).close()
    place(root, 1)
    val dir = file(root, key(1)) / os.up
    val junk = root / "blocks" / "0a" / "junk"
    os.write(junk, "x", createFolders = true)
    val tmp = dir / s"${file(root, key(1)).last}.${UUID.randomUUID()}.tmp"
    os.write(tmp, "partial")
    // parses, but is not the name the tier gives the key
    val nonCanonical = dir / s"$fid.+0.+100.+100"
    os.write(nonCanonical, DiskBlockFiles.encode(key(1), bytes(1)))
    // block-named, but a directory
    val notAFile = file(root, key(2))
    os.makeDir.all(notAFile / "x")
    val t = DiskTier.open(DiskCacheOptions(root, 1L << 20))
    try
      Await.result(t.scanned, 10.seconds)
      os.exists(junk) shouldBe false
      os.exists(tmp) shouldBe false
      os.exists(nonCanonical) shouldBe false
      os.exists(notAFile) shouldBe false
      t.contains(key(2)) shouldBe false
      os.exists(file(root, key(1))) shouldBe true
      t.contains(key(1)) shouldBe true
      t.cleanUp()
      t.stats.bytes shouldBe size(1)
    finally t.close()

  test("a reopen with a smaller maxBytes evicts down to it and deletes the evicted files"):
    val root = os.temp.dir()
    val t1 = DiskTier.open(DiskCacheOptions(root, (0 until 20).map(size).sum))
    (0 until 20).foreach(i => t1.offer(key(i), bytes(i)))
    eventually((0 until 20).forall(i => t1.contains(key(i))) shouldBe true)
    t1.close()
    val t2 = DiskTier.open(DiskCacheOptions(root, 5L * w))
    try
      Await.result(t2.scanned, 10.seconds)
      eventually:
        t2.cleanUp()
        val kept = (0 until 20).filter(i => t2.contains(key(i)))
        kept should not be empty
        t2.stats.bytes shouldBe kept.map(size).sum
        t2.stats.bytes should be <= 5L * w
        os.walk(root / "blocks").filter(os.isFile(_)).toSet shouldBe kept.map(i => file(root, key(i))).toSet
    finally t2.close()

  test("a lookup during the scan is served from disk"):
    val root = os.temp.dir()
    DiskTier.open(DiskCacheOptions(root, 1L << 30)).close()
    (0 to 2000).foreach(place(root, _))
    val t = DiskTier.open(DiskCacheOptions(root, 1L << 30))
    try
      read(t, key(0)).map(_.toSeq) shouldBe Some(bytes(0).toSeq)
      read(t, key(2001)) shouldBe None
      Await.result(t.scanned, 30.seconds)
      t.cleanUp()
      t.stats.bytes shouldBe (0 to 2000).map(size).sum   // not counted twice
      t.read(key(2001)).value shouldBe Some(Success(None))
    finally t.close()

  test("a block file larger than any valid one is removed by the scan, not indexed"):
    val root = os.temp.dir()
    DiskTier.open(DiskCacheOptions(root, 1L << 20)).close()
    place(root, 1)
    val big = file(root, key(2))
    os.write(big, DiskBlockFiles.encode(key(2), bytes(2)) ++ new Array[Byte](2048), createFolders = true)
    os.size(big) should be > DiskBlockFiles.maxEncodedLength(key(2))
    val t = DiskTier.open(DiskCacheOptions(root, 1L << 20))
    try
      Await.result(t.scanned, 10.seconds)
      os.exists(big) shouldBe false
      t.contains(key(2)) shouldBe false
      t.contains(key(1)) shouldBe true
      t.cleanUp()
      t.stats.bytes shouldBe size(1)
    finally t.close()

  test("a block file grown larger than any valid one reads as None without being read, and is deleted"):
    val root = os.temp.dir()
    val t = DiskTier.open(DiskCacheOptions(root, 1L << 20))
    try
      Await.result(t.scanned, 10.seconds)
      t.offer(key(1), bytes(1))
      eventually(t.contains(key(1)) shouldBe true)
      val f = file(root, key(1))
      os.write.over(f, DiskBlockFiles.encode(key(1), bytes(1)) ++ new Array[Byte](2048))
      read(t, key(1)) shouldBe None
      t.contains(key(1)) shouldBe false
      os.exists(f) shouldBe false
      t.readFailuresLogged shouldBe 0L
    finally t.close()

  test("failing reads fall back to None and log at most once per interval"):
    val root = os.temp.dir()
    val t = DiskTier.open(DiskCacheOptions(root, 1L << 20))
    try
      Await.result(t.scanned, 10.seconds)
      val keys = (0 until 20).map(key)
      keys.foreach(k => t.offer(k, bytes(k.offset / 100)))
      eventually(keys.forall(t.contains) shouldBe true)
      keys.foreach(k => os.perms.set(file(root, k), "---------"))
      assume(!java.nio.file.Files.isReadable(file(root, key(0)).toNIO), "files stay readable (running as root?)")
      keys.foreach(k => read(t, k) shouldBe None)
      keys.foreach(k => t.contains(k) shouldBe false)
      t.readFailuresLogged shouldBe 1L
    finally t.close()
