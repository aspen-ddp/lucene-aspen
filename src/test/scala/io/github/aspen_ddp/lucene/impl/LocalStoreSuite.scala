package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.lucene.MirrorInUse
import org.apache.lucene.store.IOContext
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.io.IOException
import java.nio.file.NoSuchFileException
import java.util.UUID
import scala.util.Random

class LocalStoreSuite extends AnyFunSuite with Matchers:
  private def isRoot: Boolean = System.getProperty("user.name") == "root"

  private def put(s: LocalStore, id: UUID, bytes: Array[Byte]): Unit =
    val t = s.openTemp(id)
    t.write(bytes, 0, bytes.length)
    t.commit()

  test("open creates dir, manifest and lock; a second open fails MirrorInUse; after close it opens again") {
    val root = os.temp.dir()
    val id = UUID.randomUUID()
    val s = LocalStore.open(root, id)
    os.isDir(root / id.toString) shouldBe true
    os.exists(root / id.toString / "manifest") shouldBe true
    os.exists(root / id.toString / "mirror.lock") shouldBe true
    a[MirrorInUse] should be thrownBy LocalStore.open(root, id)
    s.close()
    LocalStore.open(root, id).close()
  }

  test("a failed second open in the same JVM does not drop the OS lock held for other processes") {
    val root = os.temp.dir()
    val id = UUID.randomUUID()
    val s = LocalStore.open(root, id)
    try
      a[MirrorInUse] should be thrownBy LocalStore.open(root, id)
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
      val r = os.proc(java, src, (root / id.toString / "mirror.lock")).call(check = false)
      withClue(r.out.text() + r.err.text())(r.exitCode shouldBe 0)
    finally s.close()
  }

  test("a failed open through an aliased (symlinked) root does not drop the OS lock held for other processes") {
    val root = os.temp.dir()
    val alias = os.temp.dir() / "alias"
    os.symlink(alias, root)
    val id = UUID.randomUUID()
    val s = LocalStore.open(alias, id)
    try
      a[MirrorInUse] should be thrownBy LocalStore.open(root, id)
      a[MirrorInUse] should be thrownBy LocalStore.open(alias, id)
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
      val r = os.proc(java, src, (root / id.toString / "mirror.lock")).call(check = false)
      withClue(r.out.text() + r.err.text())(r.exitCode shouldBe 0)
    finally s.close()
  }

  test("two indexes share a root") {
    val root = os.temp.dir()
    val a = LocalStore.open(root, UUID.randomUUID())
    val b = LocalStore.open(root, UUID.randomUUID())
    a.close(); b.close()
  }

  test("manifest of another index fails open with an IOException naming both ids") {
    val root = os.temp.dir()
    val id = UUID.randomUUID()
    val other = UUID.randomUUID()
    LocalStore.open(root, id).close()
    os.write.over(root / id.toString / "manifest", MirrorManifest(other).toArray)
    val e = intercept[IOException](LocalStore.open(root, id))
    e.getMessage should include(id.toString)
    e.getMessage should include(other.toString)
    // the lock was released by the failed open
    os.write.over(root / id.toString / "manifest", MirrorManifest(id).toArray)
    LocalStore.open(root, id).close()
  }

  test("temp files are deleted at open; complete files survive") {
    val root = os.temp.dir()
    val id = UUID.randomUUID()
    val f = UUID.randomUUID()
    val s = LocalStore.open(root, id)
    put(s, f, Array[Byte](1, 2, 3))
    val t = s.openTemp(UUID.randomUUID())
    t.write(Array[Byte](9), 0, 1)
    s.close()
    os.list(root / id.toString).count(_.last.endsWith(".tmp")) shouldBe 1
    os.write(root / id.toString / "notauuid.txt", "x")
    val s2 = LocalStore.open(root, id)
    os.list(root / id.toString).count(_.last.endsWith(".tmp")) shouldBe 0
    s2.localIds() shouldBe Set(f)
    os.exists(root / id.toString / "notauuid.txt") shouldBe true
    s2.close()
  }

  test("commit makes the file visible; abandon leaves nothing; an uncommitted temp is not isLocal") {
    val root = os.temp.dir()
    val s = LocalStore.open(root, UUID.randomUUID())
    val f = UUID.randomUUID()
    val t = s.openTemp(f)
    t.write(Array[Byte](1, 2, 3, 4), 0, 4)
    s.isLocal(f) shouldBe false
    s.length(f) shouldBe None
    t.commit() shouldBe true
    s.isLocal(f) shouldBe true
    s.length(f) shouldBe Some(4L)
    s.localIds() shouldBe Set(f)

    val g = UUID.randomUUID()
    val u = s.openTemp(g)
    u.write(Array[Byte](1), 0, 1)
    u.abandon()
    u.abandon()
    s.isLocal(g) shouldBe false
    os.list(s.dir).count(_.last.endsWith(".tmp")) shouldBe 0

    // committing over an existing id keeps the existing file and removes the temp
    val v = s.openTemp(f)
    v.write(Array[Byte](7), 0, 1)
    v.commit() shouldBe false
    s.length(f) shouldBe Some(4L)
    os.list(s.dir).count(_.last.endsWith(".tmp")) shouldBe 0

    s.remove(f)
    s.remove(f)
    s.isLocal(f) shouldBe false
    s.close()
  }

  test("dropMismatched deletes a truncated file and keeps a correct one") {
    val s = LocalStore.open(os.temp.dir(), UUID.randomUUID())
    val good = UUID.randomUUID()
    val bad = UUID.randomUUID()
    val unlisted = UUID.randomUUID()
    put(s, good, new Array[Byte](10))
    put(s, bad, new Array[Byte](5))
    put(s, unlisted, new Array[Byte](3))
    s.dropMismatched(Map(good -> 10L, bad -> 10L)) shouldBe Set(bad)
    s.localIds() shouldBe Set(good, unlisted)
    s.close()
  }

  test("openInput reads the committed bytes") {
    val s = LocalStore.open(os.temp.dir(), UUID.randomUUID())
    val f = UUID.randomUUID()
    val bytes = new Array[Byte](10000)
    Random.nextBytes(bytes)
    put(s, f, bytes)
    val in = s.openInput(f, "_0.cfs", IOContext.DEFAULT)
    try
      in.length() shouldBe 10000L
      val got = new Array[Byte](10000)
      in.readBytes(got, 0, got.length)
      got shouldBe bytes
    finally in.close()
    a[NoSuchFileException] should be thrownBy s.openInput(UUID.randomUUID(), "_0.cfs", IOContext.DEFAULT)
    s.close()
  }

  test("local files are grouped for memory mapping by the segment of the name they were opened under") {
    val s = LocalStore.open(os.temp.dir(), UUID.randomUUID())
    val (doc, liv, seg, never) = (UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID())
    Seq(doc, liv, seg).foreach(put(s, _, new Array[Byte](16)))
    Seq(doc -> "_3_Lucene912_0.doc", liv -> "_3_2.liv", seg -> "segments_4").foreach: (id, name) =>
      s.openInput(id, name, IOContext.DEFAULT).close()
    // As MMapDirectory.GROUP_BY_SEGMENT groups the names themselves
    s.groupOf(doc.toString) shouldBe java.util.Optional.of("3")
    s.groupOf(liv.toString) shouldBe java.util.Optional.of("3-g")
    s.groupOf(seg.toString) shouldBe java.util.Optional.empty()
    s.groupOf(never.toString) shouldBe java.util.Optional.empty()
    // A removed file's name is forgotten
    s.remove(doc)
    s.groupOf(doc.toString) shouldBe java.util.Optional.empty()
    s.close()
  }

  test("unusable path: root is a regular file") {
    val root = os.temp.dir()
    val file = root / "afile"
    os.write(file, "x")
    val e = intercept[IOException](LocalStore.open(file, UUID.randomUUID()))
    e.getMessage should include(file.toString)
  }

  test("unusable path: root is read-only") {
    assume(!isRoot)
    val root = os.temp.dir()
    os.perms.set(root, "r-xr-xr-x")
    try an[IOException] should be thrownBy LocalStore.open(root, UUID.randomUUID())
    finally os.perms.set(root, "rwxr-xr-x")
  }

  test("beforeTempWrite throwing makes write throw IOException") {
    val s = LocalStore.open(os.temp.dir(), UUID.randomUUID())
    val t = s.openTemp(UUID.randomUUID())
    s.beforeTempWrite = () => throw new IOException("injected")
    an[IOException] should be thrownBy t.write(Array[Byte](1), 0, 1)
    t.abandon()
    s.close()
  }

  test("a commit after close abandons the temp and reports that it did not commit") {
    val s = LocalStore.open(os.temp.dir(), UUID.randomUUID())
    val f = UUID.randomUUID()
    val t = s.openTemp(f)
    t.write(Array[Byte](1, 2), 0, 2)
    s.close()
    t.commit() shouldBe false
    s.isLocal(f) shouldBe false
    os.list(s.dir).count(_.last.endsWith(".tmp")) shouldBe 0
  }
