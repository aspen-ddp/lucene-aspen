package io.github.aspen_ddp.lucene.impl

import java.io.IOException
import java.nio.file.FileStore
import java.util.concurrent.atomic.AtomicLong

/** A download not started because the file system's usable space, less the bytes reserved by downloads in flight and
  * the file's own remaining length, would fall below the mirror's floor
  */
final class FloorHeld(val floor: Long, val usable: Long, val reserved: Long, val needed: Long)
  extends IOException(s"the free-space floor holds the download back: $usable bytes usable, $reserved reserved by " +
    s"downloads in flight, $needed needed, floor $floor")

/** Bytes still to be written by the downloads in flight, per file system, across every mirror in the JVM. A download
  * reserves its remaining length before it starts, releases it as it writes, and drops the rest when it ends, so the
  * floor check counts what concurrent downloads are about to use. Best effort: other writers to the file system are
  * not counted. Nothing persists: a crash takes the reservations with the process
  */
object DiskReservations:
  // Guarded by itself: a check and the reservation that follows it are one step
  private val byStore = new java.util.HashMap[FileStore, AtomicLong]()

  /** Bytes reserved on `store` by reservations not yet released */
  def reserved(store: FileStore): Long = byStore.synchronized:
    val r = byStore.get(store)
    if r == null then 0L else r.get

  /** Reserves `bytes` on `store`, unconditionally */
  def reserve(store: FileStore, bytes: Long): Reservation = byStore.synchronized(add(store, bytes))

  /** Reserves `bytes` on `store` if its usable space, less what is reserved and `bytes`, stays at or above `floor`;
    * otherwise fails `FloorHeld`. A floor of zero or less checks nothing (and reads no usable space)
    */
  def reserveAbove(store: FileStore, bytes: Long, floor: Long): Reservation = byStore.synchronized:
    check(store, bytes, floor)
    add(store, bytes)

  /** Fails `FloorHeld` unless `store`'s usable space, less what is reserved and `bytes`, is at or above `floor`. A
    * floor of zero or less checks nothing
    */
  def check(store: FileStore, bytes: Long, floor: Long): Unit =
    if floor > 0 then
      val usable = store.getUsableSpace
      val held = reserved(store)
      if usable - held - bytes < floor then
        throw new FloorHeld(floor, usable, held, bytes)

  // Under byStore
  private def add(store: FileStore, bytes: Long): Reservation =
    byStore.computeIfAbsent(store, _ => new AtomicLong).addAndGet(bytes)
    new Reservation(store, bytes)

  private def lower(store: FileStore, bytes: Long): Unit = byStore.synchronized:
    val r = byStore.get(store)
    if r != null && r.addAndGet(-bytes) <= 0 then
      byStore.remove(store)

  /** A reservation of bytes still to be written. Thread-safe */
  final class Reservation private[DiskReservations] (store: FileStore, bytes: Long):
    private var left = bytes

    /** `written` bytes were written: lowers the reservation by as much, never below zero */
    def release(written: Long): Unit =
      val n = synchronized:
        val n = math.min(math.max(written, 0L), left)
        left -= n
        n
      if n > 0 then lower(store, n)

    /** Drops what is left of the reservation. Idempotent */
    def close(): Unit = release(Long.MaxValue)
