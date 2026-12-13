package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.lucene.AspenDirectory
import org.apache.lucene.store.{Directory, IOContext, IndexInput, IndexOutput, Lock}

import java.nio.file.NoSuchFileException
import java.util.concurrent.ConcurrentHashMap
import java.util.{Collection, Collections, Set as JSet}
import scala.collection.mutable
import scala.jdk.CollectionConverters.*

/** A read-only `Directory` over the files of the NRT checkpoints of one writer epoch: each name resolves to the entry a
  * checkpoint recorded, opened by that entry, so a file deleted or renamed since in the index is still read (until it
  * is reclaimed) and a newer file of the same name is never read in its place.
  *
  * One view serves every checkpoint of its epoch, so the segments of successive checkpoints share one `Directory`, as
  * Lucene requires of a segment reader it reopens with new deletes. Within one writer's life a name is never reused, so
  * the names of the epoch's checkpoints form one map. A name resolves while it is held: readers may open files lazily,
  * so the manager holds each segment reader's files until that reader is closed. Holds live in memory only, and
  * `close` does nothing
  */
final class CheckpointView(private[lucene] val directory: AspenDirectory, val epoch: Long) extends Directory:

  private val files = new ConcurrentHashMap[String, FileEntry]()
  /** How many holds each name in `files` has. Guarded by `this` */
  private val holds = mutable.HashMap.empty[String, Int]

  /** Holds the names of `entries`; `IllegalStateException`, holding nothing, if a held name has another file */
  def hold(entries: Iterable[(String, FileEntry)]): Unit = synchronized:
    entries.foreach: (name, entry) =>
      val held = files.get(name)
      if held != null && held.fileId != entry.fileId then
        throw new IllegalStateException(
          s"$name names file ${entry.fileId}, but file ${held.fileId} in the NRT view of epoch $epoch of $directory")
    entries.foreach: (name, entry) =>
      files.putIfAbsent(name, entry)
      holds(name) = holds.getOrElse(name, 0) + 1

  /** Releases one hold of each of `names`; true if the view then holds nothing */
  def release(names: Iterable[String]): Boolean = synchronized:
    names.foreach: name =>
      holds.get(name).foreach: n =>
        if n > 1 then holds(name) = n - 1
        else
          holds.remove(name)
          files.remove(name)
    holds.isEmpty

  private def entry(name: String): FileEntry =
    val e = files.get(name)
    if e == null then throw new NoSuchFileException(s"$name is not a file of an NRT checkpoint of epoch $epoch")
    e

  override def listAll(): Array[String] = files.keySet().asScala.toArray.sorted

  override def fileLength(name: String): Long = entry(name).length

  override def openInput(name: String, context: IOContext): IndexInput =
    directory.openEntry(name, entry(name), context)

  private def readOnly(what: String): Nothing =
    throw new UnsupportedOperationException(s"An NRT checkpoint view of $directory is read-only: $what")

  override def deleteFile(name: String): Unit = readOnly(s"deleting $name")

  override def createOutput(name: String, context: IOContext): IndexOutput = readOnly(s"creating $name")

  override def createTempOutput(prefix: String, suffix: String, context: IOContext): IndexOutput =
    readOnly(s"creating a temporary file $prefix*$suffix")

  override def sync(names: Collection[String]): Unit = readOnly("sync")

  override def syncMetaData(): Unit = readOnly("syncMetaData")

  override def rename(source: String, dest: String): Unit = readOnly(s"renaming $source to $dest")

  override def obtainLock(name: String): Lock = readOnly(s"obtaining lock $name")

  override def getPendingDeletions(): JSet[String] = Collections.emptySet()

  override def close(): Unit = ()

  override def toString: String = s"CheckpointView($directory, epoch $epoch)"
