package org.apache.lucene.index

import org.apache.lucene.store.Directory

import java.util.concurrent.ExecutorService

/** A `DirectoryReader` that is not a `StandardDirectoryReader`, with no segments. In Lucene's package because
  * `DirectoryReader`'s reopen methods are package-private to it
  */
final class NotStandardDirectoryReader(directory: Directory)
  extends DirectoryReader(directory, Array.empty[LeafReader], null):
  override protected def doOpenIfChanged(): DirectoryReader = null
  override protected def doOpenIfChanged(commit: IndexCommit): DirectoryReader = null
  override protected def doOpenIfChanged(writer: IndexWriter, applyAllDeletes: Boolean): DirectoryReader = null
  override protected def doOpenIfChanged(executor: ExecutorService): DirectoryReader = null
  override protected def doOpenIfChanged(commit: IndexCommit, executor: ExecutorService): DirectoryReader = null
  override protected def doOpenIfChanged(writer: IndexWriter, applyAllDeletes: Boolean,
                                         executor: ExecutorService): DirectoryReader = null
  override def getVersion: Long = 0L
  override def isCurrent: Boolean = true
  override def getIndexCommit: IndexCommit = null
  override protected def doClose(): Unit = ()
  override def getReaderCacheHelper: IndexReader.CacheHelper = null
