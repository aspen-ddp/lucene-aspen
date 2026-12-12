package io.github.aspen_ddp.lucene.impl

import io.github.aspen_ddp.lucene.AspenDirectory
import org.apache.lucene.store.{Directory, IOContext, IndexInput, IndexOutput, Lock}

import java.nio.file.NoSuchFileException
import java.util.{Collection, Collections, Set as JSet}

/** A read-only `Directory` over the files of an NRT checkpoint: each name resolves to the entry the checkpoint records,
  * opened by that entry, so a file deleted or renamed since in the index is still read (until it is reclaimed) and a
  * newer file of the same name is never read in its place. Its readers may open files lazily, so it resolves for as
  * long as they live; it holds nothing, and `close` does nothing
  */
final class CheckpointView(directory: AspenDirectory, files: Map[String, FileEntry]) extends Directory:

  private def entry(name: String): FileEntry =
    files.getOrElse(name, throw new NoSuchFileException(s"$name is not a file of the NRT checkpoint"))

  override def listAll(): Array[String] = files.keys.toArray.sorted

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

  override def toString: String = s"CheckpointView($directory, ${files.size} files)"
