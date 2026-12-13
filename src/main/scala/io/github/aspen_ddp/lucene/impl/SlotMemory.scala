package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.lucene.OffHeapBlock
import scribe.Logging

import java.lang.foreign.{Arena, MemorySegment, ValueLayout}
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicIntegerArray

/** A strictly bounded pool of off-heap slots of `slotSize` bytes, `slotSize` a power of two. Total off-heap bytes never
  * exceed `capacity`, `maxBytes` rounded down to whole slots. Memory comes in slabs allocated on demand and never
  * released while the pool lives, so the slots are reused and never unmapped. Every slot has a generation, advanced
  * when the slot is freed; a reader of an `OffHeapBlock` detects reuse by comparing generations (`valid`). A block of
  * `n` bytes takes `slotsFor(n)` slots, freed together.
  *
  * Ordering: `free` advances the generations, then pushes the slots on the free list; `fill` pops slots, then writes.
  * The list's lock orders the two, so a reader that finds a generation unchanged after reading bytes has read bytes
  * from before any reuse of the slot
  *
  * A slab that cannot be allocated (`OutOfMemoryError`) counts as no room, and growth is not tried again for 60 s
  */
private[lucene] final class SlotMemory(
    maxBytes: Long,
    val slotSize: Int,
    allocateSlab: Long => MemorySegment = n => Arena.ofAuto().allocate(n, 8),
    now: () => Long = () => System.nanoTime()
) extends Logging:
  require(slotSize > 0 && (slotSize & (slotSize - 1)) == 0, s"slotSize $slotSize is not a positive power of two")
  require(maxBytes >= 0, s"maxBytes $maxBytes is negative")
  require(maxBytes / slotSize <= Int.MaxValue,
    s"maxBytes $maxBytes is more than ${Int.MaxValue} slots of $slotSize bytes: use a larger slotSize")

  private val PauseNanos = TimeUnit.SECONDS.toNanos(60)
  private val SlabBytes = 4L << 20

  private val slotShift = Integer.numberOfTrailingZeros(slotSize)

  private val totalSlots: Int = (maxBytes / slotSize).toInt

  val capacity: Long = totalSlots.toLong * slotSize

  private val slabSlots: Int = math.max(1L, math.min(SlabBytes, capacity) / slotSize).toInt

  private val generations = new AtomicIntegerArray(totalSlots)

  // The following are guarded by `this`
  private val slotSegment = new Array[MemorySegment](totalSlots)
  private val slotBase = new Array[Long](totalSlots)
  private val freeSlots = new Array[Int](totalSlots)
  private var freeCount = 0
  private var allocatedSlots = 0
  private var growthPausedUntil = 0L
  private var paused = false
  private var lastWarn = 0L
  private var warned = false

  def slotsFor(n: Int): Int = ((n.toLong + slotSize - 1) >>> slotShift).toInt

  /** None when there are not enough free slots and no room to grow (or growth is paused) */
  def fill(data: Array[Byte]): Option[OffHeapBlock] =
    val need = slotsFor(data.length)
    if need > totalSlots then
      None
    else
      val taken = new Array[Int](need)
      val segments = new Array[MemorySegment](need)
      val bases = new Array[Long](need)
      val filled = new Array[Int](need)
      val got = synchronized {
        if freeCount < need then
          grow(need)
        if freeCount < need then
          false
        else
          var k = 0
          while k < need do
            freeCount -= 1
            val s = freeSlots(freeCount)
            taken(k) = s
            segments(k) = slotSegment(s)
            bases(k) = slotBase(s)
            k += 1
          true
      }
      if !got then
        None
      else
        var k = 0
        while k < need do
          filled(k) = generations.get(taken(k))
          val from = k << slotShift
          val n = math.min(slotSize, data.length - from)
          MemorySegment.copy(data, from, segments(k), ValueLayout.JAVA_BYTE, bases(k), n)
          k += 1
        Some(new OffHeapBlock(data.length, slotShift, taken, segments, bases, filled, generations))

  /** Advances the generation of each slot of `b`, then returns them to the free list. A second call does nothing */
  def free(b: OffHeapBlock): Unit =
    if b.freed.compareAndSet(false, true) then
      b.slots.foreach(generations.incrementAndGet)
      synchronized {
        b.slots.foreach { s =>
          freeSlots(freeCount) = s
          freeCount += 1
        }
      }

  def stats: (capacity: Long, allocated: Long, used: Long) = synchronized {
    (capacity, allocatedSlots.toLong * slotSize, (allocatedSlots - freeCount).toLong * slotSize)
  }

  /** Allocates slabs until `need` slots are free, there is no room, or an allocation fails. Holds `this` */
  private def grow(need: Int): Unit =
    val t = now()
    if !(paused && t - growthPausedUntil < 0) then
      paused = false
      var failed = false
      while !failed && freeCount < need && allocatedSlots < totalSlots do
        val n = math.min(slabSlots, totalSlots - allocatedSlots)
        try
          val slab = allocateSlab(n.toLong * slotSize)
          var k = 0
          while k < n do
            val s = allocatedSlots + k
            slotSegment(s) = slab
            slotBase(s) = k.toLong * slotSize
            freeSlots(freeCount) = s
            freeCount += 1
            k += 1
          allocatedSlots += n
        catch case e: OutOfMemoryError =>
          failed = true
          paused = true
          growthPausedUntil = t + PauseNanos
          if !warned || t - lastWarn >= PauseNanos then
            warned = true
            lastWarn = t
            logger.warn(
              s"Off-heap block cache: allocating a ${n.toLong * slotSize} byte slab failed with " +
                s"${allocatedSlots.toLong * slotSize} of $capacity bytes allocated: $e; not growing for 60 s"
            )
