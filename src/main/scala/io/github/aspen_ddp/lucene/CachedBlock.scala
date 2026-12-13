package io.github.aspen_ddp.lucene

import java.lang.foreign.{MemorySegment, ValueLayout}
import java.lang.invoke.VarHandle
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

  /** True when the slots covering `[i, i + n)` were not freed since the block was filled. Acquire fence first, so the
    * bytes read before it are no newer than the generations read after it
    */
  def valid(i: Int, n: Int): Boolean

private[lucene] final class HeapBlock(val data: Array[Byte]) extends CachedBlock:
  def length: Int = data.length
  def byteAt(i: Int): Byte = data(i)
  def copyTo(i: Int, dst: Array[Byte], off: Int, n: Int): Unit = System.arraycopy(data, i, dst, off, n)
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

  def valid(i: Int, n: Int): Boolean =
    VarHandle.acquireFence()
    if n <= 0 then
      true
    else
      var k = i >>> slotShift
      val last = (i + n - 1) >>> slotShift
      var ok = true
      while ok && k <= last do
        ok = generations.get(slots(k)) == filledGenerations(k)
        k += 1
      ok
