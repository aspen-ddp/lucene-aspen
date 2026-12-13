package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.lucene.{BlockKey, codec}

import java.nio.ByteBuffer
import java.util.UUID
import java.util.zip.CRC32C
import scala.util.control.NonFatal

/** The names and contents of the block files of the disk tier. A block file holds a 4-byte big-endian header length, a
  * `DiskBlockHeader`, then the block's bytes; its name carries the whole key, so a file is judged against the key it
  * was found under. Pure: no I/O.
  */
object DiskBlockFiles:
  private val FormatVersion = 1
  /** Far above any real header (about 40 bytes); keeps a damaged length from reading far */
  private val MaxHeaderLength = 1024

  /** `<xx>/<fileId>.<chunk>.<offset>.<length>`, `<xx>` the first two characters of the file id */
  def relativePath(key: BlockKey): os.SubPath =
    val id = key.fileId.toString
    os.SubPath(s"${id.take(2)}/$id.${key.chunk}.${key.offset}.${key.length}")

  /** The key a block file name stands for; `None` for any other name, temporaries included */
  def parse(fileName: String): Option[BlockKey] =
    fileName.split('.') match
      case Array(id, chunk, offset, length) =>
        try
          val uuid = UUID.fromString(id)
          val parts = Seq(chunk, offset, length).map(_.toInt)
          if uuid.toString == id && parts.forall(p => p >= 0) then
            Some(BlockKey(uuid, parts(0), parts(1), parts(2)))
          else
            None
        catch
          case _: IllegalArgumentException => None
      case _ => None

  /** The largest file a valid block file for `key` can be: a larger one is invalid without being read */
  def maxEncodedLength(key: BlockKey): Long = 4L + MaxHeaderLength + key.length

  def encode(key: BlockKey, data: Array[Byte]): Array[Byte] =
    val crc = new CRC32C
    crc.update(data)
    val header = codec.DiskBlockHeader(FormatVersion, uuidBytes(key.fileId), key.chunk, key.offset, key.length,
      crc.getValue.toInt).toByteArray
    ByteBuffer.allocate(4 + header.length + data.length).putInt(header.length).put(header).put(data).array()

  /** The block's bytes if `file` is whole, of this format, and for `key`; otherwise `None`. Never throws */
  def decode(key: BlockKey, file: Array[Byte]): Option[Array[Byte]] =
    try
      if file.length < 4 then
        None
      else
        val headerLength = ByteBuffer.wrap(file).getInt
        if headerLength <= 0 || headerLength > MaxHeaderLength || headerLength > file.length - 4 then
          None
        else
          val h = codec.DiskBlockHeader.parseFrom(file.slice(4, 4 + headerLength))
          val dataStart = 4 + headerLength
          val crc = new CRC32C
          crc.update(file, dataStart, file.length - dataStart)
          val matches = h.formatVersion == FormatVersion && h.fileId.size == 16 && uuidFrom(h.fileId) == key.fileId &&
            h.chunk == key.chunk && h.offset == key.offset && h.length == key.length &&
            file.length - dataStart == key.length && h.crc32C == crc.getValue.toInt
          if matches then
            Some(file.slice(dataStart, file.length))
          else
            None
    catch
      case NonFatal(_) => None
