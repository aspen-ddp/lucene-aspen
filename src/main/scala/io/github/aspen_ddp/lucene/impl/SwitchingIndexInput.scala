package io.github.aspen_ddp.lucene.impl

import org.apache.lucene.store.{AlreadyClosedException, IOContext, IndexInput, RandomAccessInput}
import scribe.Logging

import java.util.Optional
import java.util.concurrent.atomic.AtomicLong
import scala.util.control.NonFatal

/** What a switching master shares with its clones and slices: the remote master, and the local master once the file is
  * local and one of them has opened it. `openLocal` opens the local copy through the mirror (counted as an open local
  * input, released by that input's `close`), `None` if it fails (the mirror logs why) or the mirror has closed;
  * `onFailedOpen` and `onClose` tell the mirror to wait for the next download of the file, or to stop waiting
  */
private[impl] final class SwitchState(val name: String, val length: Long, val remote: IndexInput,
                                      @volatile var context: IOContext, openLocal: IOContext => Option[IndexInput],
                                      onFailedOpen: SwitchState => Unit, onClose: SwitchState => Unit)
  extends Logging:

  /** The times the mirror said the file is local */
  private val signals = new AtomicLong
  /** The signal the last local open was tried at: no open is tried again before the next one */
  @volatile private var triedAt = 0L
  @volatile private var localMaster: IndexInput = null
  @volatile private var closed = false

  /** The mirror's word that the file is local: the next read of each view opens it (once for all) and switches */
  def fileLocal(): Unit = signals.incrementAndGet()

  /** Whether a view not yet switched should try: the local master is open, or a signal has not been tried */
  def pending: Boolean = localMaster != null || signals.get != triedAt

  /** The local master, opened at the first call after a signal; null while there is none (no signal yet, its open
    * failed, or the master has closed)
    */
  def local(): IndexInput =
    val l = localMaster
    if l != null then l
    else synchronized:
      if localMaster != null then localMaster
      else
        val signal = signals.get
        if closed || signal == triedAt then null
        else
          triedAt = signal
          openLocal(context) match
            case Some(in) if in.length() == length =>
              localMaster = in
              in
            case Some(in) =>
              logger.warn(s"The local copy of $name has ${in.length()} bytes, not $length: reading it remotely")
              closeQuietly(in)
              null
            case None =>
              // The file may be downloaded again (it was removed): the switch waits for that download
              onFailedOpen(this)
              null

  /** Closes both masters, once */
  def close(): Unit =
    val l = synchronized:
      if closed then None
      else
        closed = true
        Some(localMaster)
    l.foreach: in =>
      onClose(this)
      try remote.close()
      finally if in != null then in.close()

  private def closeQuietly(in: IndexInput): Unit =
    try in.close()
    catch case NonFatal(e) => logger.warn(s"Closing the local copy of $name failed: $e")

/** An input of a mirror directory opened remotely, for a file not local when it was opened. Once the mirror reports the
  * file local, the master, each clone and each slice opens (lazily, at its next read) a view of the local copy at its
  * own offset and position, and reads it thereafter; the remote view is dropped. The file is immutable, so both sources
  * agree, and a view that has not switched yet keeps reading remotely. The local copy is opened once, with the master's
  * `IOContext`, and counted as an open local input until the master closes. A failed local open leaves every view
  * remote. It is a plain `IndexInput` and `RandomAccessInput`, never a `MemorySegmentAccessInput`: Lucene decides on
  * those paths when an input is opened. See "Local mirror mode" in docs/Design.md
  */
final class SwitchingIndexInput private (desc: String, state: SwitchState, private var current: IndexInput,
                                         offset: Long, len: Long, isMaster: Boolean, private var switched: Boolean)
  extends IndexInput(desc) with RandomAccessInput with Logging:

  /** The positional reads of `current`: itself, or a random-access slice of it when it is not one */
  private var random: RandomAccessInput = null
  /** Set once a local view could not be made from an open local copy: this view stays remote */
  private var stuck = false

  /** Tests: whether this view reads the local copy */
  private[lucene] def readsLocally: Boolean = switched

  /** The input to read: switched first, if the file has become local since */
  private inline def in: IndexInput =
    if !switched && !stuck && state.pending then switchNow()
    current

  private def switchNow(): Unit =
    val l = state.local()
    if l != null then
      try
        val view = l.slice(desc, offset, len)
        view.seek(current.getFilePointer)
        current = view
        random = null
        switched = true
      catch
        case e: AlreadyClosedException =>
          stuck = true
          logger.debug(s"$this: the local copy closed before the switch, reading remotely: $e")
        case NonFatal(e) =>
          stuck = true
          logger.warn(s"$this: could not switch to the local copy, reading remotely: $e")

  private def randomAccess: RandomAccessInput =
    val c = in
    if random == null then
      random = c match
        case r: RandomAccessInput => r
        case other => other.randomAccessSlice(0, len)
    random

  override def length(): Long = len

  override def getFilePointer: Long = current.getFilePointer

  override def seek(pos: Long): Unit = in.seek(pos)

  override def readByte(): Byte = in.readByte()

  override def readBytes(b: Array[Byte], off: Int, n: Int): Unit = in.readBytes(b, off, n)

  override def readBytes(b: Array[Byte], off: Int, n: Int, useBuffer: Boolean): Unit =
    in.readBytes(b, off, n, useBuffer)

  override def skipBytes(n: Long): Unit = in.skipBytes(n)

  override def readShort(): Short = in.readShort()

  override def readInt(): Int = in.readInt()

  override def readLong(): Long = in.readLong()

  override def readVInt(): Int = in.readVInt()

  override def readVLong(): Long = in.readVLong()

  override def readZInt(): Int = in.readZInt()

  override def readZLong(): Long = in.readZLong()

  override def readInts(dst: Array[Int], off: Int, n: Int): Unit = in.readInts(dst, off, n)

  override def readLongs(dst: Array[Long], off: Int, n: Int): Unit = in.readLongs(dst, off, n)

  override def readFloats(dst: Array[Float], off: Int, n: Int): Unit = in.readFloats(dst, off, n)

  // ---- RandomAccessInput: positions relative to this input, the file pointer unchanged ----

  override def readByte(pos: Long): Byte = randomAccess.readByte(pos)

  override def readBytes(pos: Long, b: Array[Byte], off: Int, n: Int): Unit = randomAccess.readBytes(pos, b, off, n)

  override def readShort(pos: Long): Short = randomAccess.readShort(pos)

  override def readInt(pos: Long): Int = randomAccess.readInt(pos)

  override def readLong(pos: Long): Long = randomAccess.readLong(pos)

  // ---- Views and hints ----

  /** Does not switch this input: Lucene clones a master from several threads at once. The clone switches on its own */
  override def clone(): SwitchingIndexInput =
    new SwitchingIndexInput(desc, state, current.clone(), offset, len, isMaster = false, switched)

  override def slice(sliceDescription: String, off: Long, length: Long): IndexInput =
    checkSlice(sliceDescription, off, length)
    new SwitchingIndexInput(getFullSliceDescription(sliceDescription), state,
      current.slice(sliceDescription, off, length), offset + off, length, isMaster = false, switched)

  override def slice(sliceDescription: String, off: Long, length: Long, context: IOContext): IndexInput =
    checkSlice(sliceDescription, off, length)
    new SwitchingIndexInput(getFullSliceDescription(sliceDescription), state,
      current.slice(sliceDescription, off, length, context), offset + off, length, isMaster = false, switched)

  private def checkSlice(sliceDescription: String, off: Long, length: Long): Unit =
    if off < 0 || length < 0 || off > len - length then
      throw new IllegalArgumentException(s"slice() $sliceDescription out of bounds: offset=$off, length=$length, " +
        s"fileLength=$len: $this")

  override def prefetch(off: Long, length: Long): Unit = in.prefetch(off, length)

  /** Also the context a later local open uses */
  override def updateIOContext(context: IOContext): Unit =
    state.context = context
    current.updateIOContext(context)

  override def isEfficientFor(context: IOContext): Boolean = current.isEfficientFor(context)

  override def isLoaded(): Optional[java.lang.Boolean] = Optional.empty()

  /** The master closes the remote input and the local copy, releasing the mirror's count of it; clones and slices
    * close nothing
    */
  override def close(): Unit =
    if isMaster then state.close()

object SwitchingIndexInput:
  /** The master over `state`'s remote master */
  private[impl] def master(state: SwitchState): SwitchingIndexInput =
    new SwitchingIndexInput(state.remote.toString, state, state.remote, 0L, state.length, isMaster = true,
      switched = false)
