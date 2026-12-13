package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.aspen.client.ObjectReader
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectPointer}
import io.github.aspen_ddp.lucene.{BlockCache, BlockKey, CachedBlock}

import java.io.IOException
import scala.concurrent.{ExecutionContext, Future}

/** Reads the bytes `[0, entry.length)` of one file from its chunks, through the block cache. Block `b` of chunk `c`
  * is the chunk's bytes `[b * blockSize, (b + 1) * blockSize)`, the last one short where the chunk ends. Blocks one
  * read finds in neither the cache's memory tier nor its disk tier are fetched from Aspen, those of a chunk with one
  * `readRanges`. Failures are Aspen's, unmapped
  */
final class ChunkReader(entry: FileEntry, chunks: Vector[DataObjectPointer], reader: ObjectReader, cache: BlockCache,
                        blockSize: Int)(using ExecutionContext):
  require(blockSize > 0, s"blockSize must be positive: $blockSize")

  val length: Long = entry.length
  private val chunkSize = entry.chunkSize

  private def chunkLength(c: Int): Int = math.min(chunkSize.toLong, length - c.toLong * chunkSize).toInt

  private def blocksIn(c: Int): Int = (chunkLength(c) + blockSize - 1) / blockSize

  /** The file position where block `(c, b)` starts */
  def blockStart(c: Int, b: Int): Long = c.toLong * chunkSize + b.toLong * blockSize

  def blockLength(c: Int, b: Int): Int = math.min(blockSize, chunkLength(c) - b * blockSize)

  /** The block holding file position `pos` */
  def locate(pos: Long): (Int, Int) =
    val c = (pos / chunkSize).toInt
    (c, ((pos - c.toLong * chunkSize) / blockSize).toInt)

  /** The chunk number of `pointer`, if it is one of this file's chunks */
  def chunkOf(pointer: ObjectPointer): Option[Int] =
    val i = chunks.indexWhere(_.id == pointer.id)
    if i < 0 then None else Some(i)

  private def key(c: Int, b: Int): BlockKey = BlockKey(entry.fileId, c, b * blockSize, blockLength(c, b))

  def block(chunk: Int, block: Int): Future[CachedBlock] =
    cache.get(key(chunk, block), loadOne(chunk, block))

  /** As `block`, never kept in the cache's memory: a `HeapBlock`, which is never stale */
  def blockUncached(chunk: Int, block: Int): Future[CachedBlock] =
    cache.getUncached(key(chunk, block), loadOne(chunk, block))

  /** The blocks covering the file's bytes `[pos, pos + len)`, each with the file position it starts at, once every one
    * of them has loaded. Nothing is copied anywhere: the caller copies them (`copy`) after waiting, so a failed or
    * abandoned read never writes into its buffer later
    */
  def blocks(pos: Long, len: Int): Future[Vector[(Long, CachedBlock)]] =
    require(pos >= 0 && len >= 0 && pos + len <= length, s"read of [$pos, ${pos + len}) outside [0, $length)")
    Future.sequence(fetch(pos, len, onlyMissing = false).map((c, b, f) => f.map(blockStart(c, b) -> _)))

  /** Copies the file's bytes `[pos, pos + len)` from `loaded` (as `blocks(pos, len)` returned them) into `dst` from
    * `off`. Returns the start positions of the blocks whose slots were reused meanwhile (failed `valid`): the bytes
    * copied from them into `dst` are wrong, and the caller copies them again from a fresh block
    */
  def copy(loaded: Vector[(Long, CachedBlock)], pos: Long, dst: Array[Byte], off: Int, len: Int): Vector[Long] =
    val end = pos + len
    loaded.flatMap: (start, data) =>
      val from = math.max(pos, start)
      val to = math.min(end, start + data.length)
      val i = (from - start).toInt
      val n = (to - from).toInt
      data.copyTo(i, dst, off + (from - pos).toInt, n)
      if data.valid(i, n) then None else Some(start)

  /** Starts loading the blocks covering `[pos, pos + len)`, clipped to the file, that are not cached */
  def prefetch(pos: Long, len: Long): Unit =
    prefetchLoaded(pos, len)

  /** As `prefetch`, completing once the loads it started (and those already under way for those blocks) complete:
    * the blocks are then loaded, and kept in the cache unless one was served as a `HeapBlock`; fails if one of them
    * fails
    */
  def prefetchLoaded(pos: Long, len: Long): Future[Unit] =
    val from = math.max(0L, pos)
    val to = math.min(length, pos + math.max(0L, len))
    if from < to then Future.sequence(fetch(from, to - from, onlyMissing = true).map(_._3)).map(_ => ())
    else Future.unit

  /** Starts loading up to `n` blocks following the one holding `pos` that are not cached */
  def prefetchAfter(pos: Long, n: Int): Unit =
    if n > 0 && pos >= 0 && pos < length then
      val (c, b) = locate(pos)
      val start = blockStart(c, b) + blockLength(c, b)
      var lc = c
      var lb = b
      var i = 0
      while i < n && blockStart(lc, lb) + blockLength(lc, lb) < length do
        if lb + 1 < blocksIn(lc) then lb += 1
        else
          lc += 1
          lb = 0
        i += 1
      val end = blockStart(lc, lb) + blockLength(lc, lb)
      if start < end then fetch(start, end - start, onlyMissing = true)

  /** The blocks covering `[pos, pos + len)` and their loads. The blocks of one chunk in neither the memory tier nor the
    * disk tier when this is called share one `readRanges`, so a block the disk holds costs no Aspen transfer; a block
    * evicted meanwhile, or whose disk read fails, is loaded on its own. With `onlyMissing` the blocks in memory are
    * left out, so a prefetch does not count as a hit, while the blocks on disk are kept (a prefetch promotes them)
    */
  private def fetch(pos: Long, len: Long, onlyMissing: Boolean): Vector[(Int, Int, Future[CachedBlock])] =
    val (c0, b0) = locate(pos)
    val (c1, b1) = locate(pos + len - 1)
    (c0 to c1).toVector.flatMap: c =>
      val blocks = (if c == c0 then b0 else 0) to (if c == c1 then b1 else blocksIn(c) - 1)
      val notInMemory = blocks.filterNot(b => cache.contains(key(c, b))).toVector
      val fromAspen = notInMemory.filterNot(b => cache.onDisk(key(c, b)))
      lazy val batch: Future[Vector[Array[Byte]]] =
        reader.readRanges(chunks(c), fromAspen.toList.map(b => (b * blockSize, blockLength(c, b))))
          .map(_.toVector.map(_.data.getByteArray))
      val wanted = if onlyMissing then notInMemory else blocks.toVector
      wanted.map: b =>
        val i = fromAspen.indexOf(b)
        val f = cache.get(key(c, b),
          if i >= 0 then batch.map(all => checked(c, b, all(i))) else loadOne(c, b))
        (c, b, f)

  private def loadOne(c: Int, b: Int): Future[Array[Byte]] =
    reader.readRange(chunks(c), b * blockSize, Some(blockLength(c, b))).map(st => checked(c, b, st.data.getByteArray))

  private def checked(c: Int, b: Int, data: Array[Byte]): Array[Byte] =
    if data.length != blockLength(c, b) then
      throw new IOException(s"Chunk $c of file ${entry.fileId} is shorter than its entry records: block $b has " +
        s"${data.length} bytes, expected ${blockLength(c, b)}")
    data
