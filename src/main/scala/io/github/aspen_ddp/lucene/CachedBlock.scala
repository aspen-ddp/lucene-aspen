package io.github.aspen_ddp.lucene

import java.lang.foreign.{MemorySegment, ValueLayout}
import java.lang.invoke.VarHandle
import java.nio.ByteOrder
import java.util.concurrent.atomic.{AtomicBoolean, AtomicIntegerArray}

/** The bytes of one cached block, on the heap or in off-heap slots. Off-heap slots are reused once freed, so reads
  * of an `OffHeapBlock` are unchecked: copy or read the bytes, then call `valid` over the range read, and discard what
  * was read when it is false.
  */
private[lucene] sealed trait CachedBlock:
  def length: Int

  /** Unchecked: follow with `valid` */
  def byteAt(i: Int): Byte

  /** Unchecked: follow with `valid` */
  def copyTo(i: Int, dst: Array[Byte], off: Int, n: Int): Unit

  /** The little-endian value of the 2 bytes at `i`. Unchecked: follow with `valid` */
  def shortAt(i: Int): Short

  /** The little-endian value of the 4 bytes at `i`. Unchecked: follow with `valid` */
  def intAt(i: Int): Int

  /** The little-endian value of the 8 bytes at `i`. Unchecked: follow with `valid` */
  def longAt(i: Int): Long

  /** True when the slots covering `[i, i + n)` were not freed since the block was filled. Acquire fence first, so the
    * bytes read before it are no newer than the generations read after it
    */
  def valid(i: Int, n: Int): Boolean

private[lucene] object CachedBlock:
  /** Values are read in the native order (a constant layout the JIT folds), then reversed when that is big-endian */
  val BigEndian: Boolean = ByteOrder.nativeOrder() == ByteOrder.BIG_ENDIAN

  inline def le(v: Short): Short = if BigEndian then java.lang.Short.reverseBytes(v) else v
  inline def le(v: Int): Int = if BigEndian then java.lang.Integer.reverseBytes(v) else v
  inline def le(v: Long): Long = if BigEndian then java.lang.Long.reverseBytes(v) else v

private[lucene] final class HeapBlock(val data: Array[Byte]) extends CachedBlock:
  import CachedBlock.*
  private val segment = MemorySegment.ofArray(data)
  def length: Int = data.length
  def byteAt(i: Int): Byte = data(i)
  def copyTo(i: Int, dst: Array[Byte], off: Int, n: Int): Unit = System.arraycopy(data, i, dst, off, n)
  def shortAt(i: Int): Short = le(segment.get(ValueLayout.JAVA_SHORT_UNALIGNED, i.toLong))
  def intAt(i: Int): Int = le(segment.get(ValueLayout.JAVA_INT_UNALIGNED, i.toLong))
  def longAt(i: Int): Long = le(segment.get(ValueLayout.JAVA_LONG_UNALIGNED, i.toLong))
  def valid(i: Int, n: Int): Boolean = true

/** A block held in `slots` of a `SlotMemory`, built only by it. Per slot: its slab, the offset in the slab, and the
  * generation when filled
  */
private[lucene] final class OffHeapBlock private[lucene] (
    val length: Int,
    slotShift: Int,
    private[lucene] val slots: Array[Int],
    segments: Array[MemorySegment],
    bases: Array[Long],
    filledGenerations: Array[Int],
    generations: AtomicIntegerArray
) extends CachedBlock:
  import CachedBlock.*
  private val slotMask = (1 << slotShift) - 1

  private[lucene] val freed = new AtomicBoolean

  def byteAt(i: Int): Byte =
    val k = i >>> slotShift
    segments(k).get(ValueLayout.JAVA_BYTE, bases(k) + (i & slotMask))

  def copyTo(i: Int, dst: Array[Byte], off: Int, n: Int): Unit =
    var pos = i
    var o = off
    var left = n
    while left > 0 do
      val k = pos >>> slotShift
      val inSlot = pos & slotMask
      val c = math.min(left, (1 << slotShift) - inSlot)
      MemorySegment.copy(segments(k), ValueLayout.JAVA_BYTE, bases(k) + inSlot, dst, o, c)
      pos += c
      o += c
      left -= c

  // A value within one slot is read in one access; one straddling two slots, a byte at a time
  def shortAt(i: Int): Short =
    val inSlot = i & slotMask
    if inSlot <= slotMask - 1 then
      val k = i >>> slotShift
      le(segments(k).get(ValueLayout.JAVA_SHORT_UNALIGNED, bases(k) + inSlot))
    else bytesAt(i, 2).toShort

  def intAt(i: Int): Int =
    val inSlot = i & slotMask
    if inSlot <= slotMask - 3 then
      val k = i >>> slotShift
      le(segments(k).get(ValueLayout.JAVA_INT_UNALIGNED, bases(k) + inSlot))
    else bytesAt(i, 4).toInt

  def longAt(i: Int): Long =
    val inSlot = i & slotMask
    if inSlot <= slotMask - 7 then
      val k = i >>> slotShift
      le(segments(k).get(ValueLayout.JAVA_LONG_UNALIGNED, bases(k) + inSlot))
    else bytesAt(i, 8)

  private def bytesAt(i: Int, n: Int): Long =
    var v = 0L
    var k = n - 1
    while k >= 0 do
      v = (v << 8) | (byteAt(i + k) & 0xffL)
      k -= 1
    v

  def valid(i: Int, n: Int): Boolean =
    VarHandle.acquireFence()
    if n <= 0 then
      true
    else if (i & slotMask) + n <= slotMask + 1 then // one slot, the usual case
      val k = i >>> slotShift
      generations.get(slots(k)) == filledGenerations(k)
    else
      var k = i >>> slotShift
      val last = (i + n - 1) >>> slotShift
      var ok = true
      while ok && k <= last do
        ok = generations.get(slots(k)) == filledGenerations(k)
        k += 1
      ok
