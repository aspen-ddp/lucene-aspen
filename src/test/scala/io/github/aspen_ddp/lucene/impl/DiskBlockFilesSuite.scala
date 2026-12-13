package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.lucene.{BlockKey, codec}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.nio.ByteBuffer
import java.util.UUID

class DiskBlockFilesSuite extends AnyFunSuite with Matchers:
  private val blockKey = BlockKey(UUID.fromString("0a1b2c3d-0000-0000-0000-000000000001"), 3, 65536, 5)
  private val data = Array[Byte](1, 2, 3, 4, 5)

  test("relativePath and parse are inverses; other names do not parse"):
    DiskBlockFiles.relativePath(blockKey).toString shouldBe "0a/0a1b2c3d-0000-0000-0000-000000000001.3.65536.5"
    DiskBlockFiles.parse(DiskBlockFiles.relativePath(blockKey).last) shouldBe Some(blockKey)
    DiskBlockFiles.parse(DiskBlockFiles.relativePath(blockKey).last + s".${UUID.randomUUID()}.tmp") shouldBe None
    DiskBlockFiles.parse("manifest") shouldBe None
    DiskBlockFiles.parse("0a1b2c3d-0000-0000-0000-000000000001.3.x.5") shouldBe None

  test("encode then decode returns the data"):
    DiskBlockFiles.decode(blockKey, DiskBlockFiles.encode(blockKey, data)).map(_.toSeq) shouldBe Some(data.toSeq)

  test("decode rejects damaged and foreign files"):
    val good = DiskBlockFiles.encode(blockKey, data)
    DiskBlockFiles.decode(blockKey, Array.emptyByteArray) shouldBe None                       // zero-length
    DiskBlockFiles.decode(blockKey, new Array[Byte](good.length)) shouldBe None               // zero-filled
    DiskBlockFiles.decode(blockKey, good.dropRight(1)) shouldBe None                          // truncated
    DiskBlockFiles.decode(blockKey, good :+ 0.toByte) shouldBe None                           // trailing bytes
    DiskBlockFiles.decode(blockKey, good.updated(good.length - 1, 9.toByte)) shouldBe None    // bad CRC
    DiskBlockFiles.decode(blockKey.copy(chunk = 4), good) shouldBe None                       // another block's file
    DiskBlockFiles.decode(blockKey, Array.fill(4)(0x7f.toByte) ++ good.drop(4)) shouldBe None // absurd header length

  test("decode rejects an unknown format version"):
    val crc = new java.util.zip.CRC32C
    crc.update(data)
    val header = codec.DiskBlockHeader(2, uuidBytes(blockKey.fileId), blockKey.chunk, blockKey.offset, blockKey.length,
      crc.getValue.toInt).toByteArray
    val file = ByteBuffer.allocate(4 + header.length + data.length).putInt(header.length).put(header).put(data).array()
    DiskBlockFiles.decode(blockKey, file) shouldBe None
