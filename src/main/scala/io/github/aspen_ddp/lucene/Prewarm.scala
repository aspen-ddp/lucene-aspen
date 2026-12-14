package io.github.aspen_ddp.lucene

import io.github.aspen_ddp.lucene.impl.{AspenIndexInput, CheckpointView, SwitchingIndexInput}
import org.apache.lucene.index.{DirectoryReader, FilterLeafReader, IndexFileNames, SegmentCommitInfo, SegmentReader}
import org.apache.lucene.store.{AlreadyClosedException, Directory, FilterDirectory, IOContext}
import org.apache.lucene.util.StringHelper
import scribe.Logging

import java.io.Closeable
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{ConcurrentLinkedDeque, Executors, TimeoutException}
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.jdk.CollectionConverters.*
import scala.util.Failure
import scala.util.control.NonFatal

/** What one warm did: the files it prefetched (sub-file names for compound segments), in order, and the bytes asked
  * for; how many files it skipped because they would have been read remotely (mirror mode); whether it outlived its time
  * limit. `finished` completes once the warm has closed every input it opened
  */
private[lucene] final case class WarmReport(files: Vector[String], bytes: Long, skippedRemote: Int, timedOut: Boolean,
                                            finished: Future[Unit])

private[lucene] object WarmReport:
  val empty: WarmReport = WarmReport(Vector.empty, 0L, 0, timedOut = false, Future.unit)

/** Warms a new reader before it is shown: prefetches the files its new segments use (the previous reader's leaves did
  * not), of the extensions of `PrewarmOptions` in priority order, within its byte budget and time limit. Remote inputs
  * are waited for; others (local, or of another `Directory`) are prefetched and not waited for. In mirror mode a file
  * that is not local is skipped. Warming never fails, except with `AlreadyClosedException` if the directory is closed
  * within the time limit: other failures are logged and swallowed.
  *
  * The warm runs on a JVM-wide daemon pool, not the directory's `ExecutionContext`, as it blocks on Aspen reads whose
  * callbacks may need that context. A warm that outlives its time limit starts nothing new, waits for the loads already
  * started, then closes what it opened
  */
object Prewarm extends Logging:
  private val threadNumber = new AtomicInteger(0)

  private given pool: ExecutionContext = ExecutionContext.fromExecutor(
    Executors.newCachedThreadPool: r =>
      val t = new Thread(r, s"lucene-aspen-prewarm-${threadNumber.incrementAndGet()}")
      t.setDaemon(true)
      t,
    e => logger.warn("A prewarm task failed", e))

  /** Warms the files of `reader`'s segments that `previous` did not use, as `options` bound it. Call it after opening
    * a reader and before showing it; it returns within about `options.timeout`. Do not call it from a thread of the
    * directory's bounded `ExecutionContext`: the loads it waits for complete there
    */
  def warm(reader: DirectoryReader, previous: Option[DirectoryReader], options: PrewarmOptions): Unit =
    run(reader, previous, options)

  /** `warm`, reporting what it did. `beforeOpen` runs before each file is opened (tests delay or fail opens there) */
  private[lucene] def run(reader: DirectoryReader, previous: Option[DirectoryReader], options: PrewarmOptions,
                          beforeOpen: String => Unit = _ => ()): WarmReport =
    if !options.enabled then WarmReport.empty
    else
      val warm = new Warm(reader, previous, options, beforeOpen)
      val work = Future(warm.prefetchAll()).transformWith(r => warm.loaded().transform(_ => r))
      val finished = work.transformWith(_ => Future(warm.closeAll()))
      try
        Await.ready(work, options.timeout)
        work.value match
          case Some(Failure(e: AlreadyClosedException)) => throw e
          case _ => warm.report(timedOut = false, finished)
      catch
        case _: TimeoutException =>
          warm.stop()
          warm.report(timedOut = true, finished)
        case e: Throwable =>
          if !work.isCompleted then warm.stop()
          if e.isInstanceOf[InterruptedException] then Thread.currentThread().interrupt()
          throw e

  /** A file to warm: `name` in `source` (the segment's directory, or its compound reader) */
  private final case class Candidate(name: String, source: Directory, segment: String, maxDoc: Int, mirrored: Boolean)

  private def extension(name: String): String = Option(IndexFileNames.getExtension(name)).getOrElse("")

  private def segmentReaders(reader: DirectoryReader): Vector[SegmentReader] =
    reader.leaves().asScala.toVector.map(c => FilterLeafReader.unwrap(c.reader())).collect:
      case s: SegmentReader => s

  /** The segment's files, each with the segment's id: names are write-once within one writer, the id tells a name
    * reused after a takeover
    */
  private def keyed(sci: SegmentCommitInfo): Iterable[(String, String)] =
    val id = StringHelper.idToString(sci.info.getId)
    sci.files().asScala.map(id -> _)

  /** Whether `dir` is a mirror-mode `AspenDirectory` (or an NRT view of one) */
  private def mirrored(dir: Directory): Boolean = FilterDirectory.unwrap(dir) match
    case d: AspenDirectory => d.options.mirror.isDefined
    case v: CheckpointView => v.directory.options.mirror.isDefined
    case _ => false

  private def closeQuietly(c: Closeable): Unit =
    try c.close()
    catch case NonFatal(e) => logger.warn(s"Closing $c after prewarming failed", e)

  private final class Warm(reader: DirectoryReader, previous: Option[DirectoryReader], options: PrewarmOptions,
                           beforeOpen: String => Unit):
    @volatile private var stopped = false
    /** The inputs and compound readers opened, in order */
    private val opened = new ConcurrentLinkedDeque[Closeable]()
    private val loads = new ConcurrentLinkedDeque[Future[Unit]]()
    // Guarded by `this`
    private var files = Vector.empty[String]
    private var bytes = 0L
    private var skipped = 0

    def stop(): Unit = stopped = true

    def report(timedOut: Boolean, finished: Future[Unit]): WarmReport = synchronized:
      WarmReport(files, bytes, skipped, timedOut, finished)

    /** Opens and prefetches the candidates in order while the budget lasts and the warm is not stopped */
    def prefetchAll(): Unit =
      try
        var remaining = options.maxBytes
        val it = candidates().iterator
        while !stopped && remaining > 0 && it.hasNext do
          remaining -= prefetch(it.next(), remaining)
      catch
        case e: AlreadyClosedException => throw e
        case NonFatal(e) => logger.warn(s"Prewarming $reader failed", e)

    /** Completes once every load started has, whether or not it failed */
    def loaded(): Future[Unit] =
      Future.traverse(loads.asScala.toVector): f =>
        f.recover:
          case NonFatal(e) => logger.warn(s"A prewarm load of $reader failed", e)
      .map(_ => ())

    /** Closes what was opened, the last first (inputs of a compound reader before it) */
    def closeAll(): Unit = opened.descendingIterator().asScala.foreach(closeQuietly)

    /** The files to warm, in extension priority, then smallest segment first */
    private def candidates(): Vector[Candidate] =
      val (previousLeaves, previousFiles) =
        try
          val leaves = previous.fold(Vector.empty[SegmentReader])(segmentReaders)
          (leaves, leaves.flatMap(l => keyed(l.getSegmentInfo)).toSet)
        catch case _: AlreadyClosedException => (Vector.empty, Set.empty[(String, String)])
      val wanted = (name: String) => options.extensions.contains(extension(name))
      segmentReaders(reader).filterNot(l => previousLeaves.exists(_ eq l)).flatMap: leaf =>
        val sci = leaf.getSegmentInfo
        val dir = sci.info.dir
        def candidate(name: String, source: Directory) =
          Candidate(name, source, sci.info.name, leaf.maxDoc(), mirrored(dir))
        keyed(sci).filterNot(previousFiles).map(_._2).toVector.sorted.flatMap: name =>
          if extension(name) == "cfs" then
            compoundReader(sci).toVector.flatMap: cr =>
              cr.listAll().toVector.sorted.filter(wanted).map(candidate(_, cr))
          else if wanted(name) then Vector(candidate(name, dir))
          else Vector.empty
      .sortBy(c => (options.extensions.indexOf(extension(c.name)), c.maxDoc))

    /** The segment's compound reader, opened; none if stopped or it fails */
    private def compoundReader(sci: SegmentCommitInfo): Option[Directory] =
      if stopped then None
      else
        try
          val cr = sci.info.getCodec.compoundFormat().getCompoundReader(sci.info.dir, sci.info)
          opened.add(cr)
          Some(cr)
        catch
          case e: AlreadyClosedException => throw e
          case NonFatal(e) =>
            logger.warn(s"Opening the compound file of segment ${sci.info.name} to prewarm failed", e)
            None

    /** Opens and prefetches `c`, at most `remaining` bytes of it; the bytes asked for */
    private def prefetch(c: Candidate, remaining: Long): Long =
      try
        beforeOpen(c.name)
        val in = c.source.openInput(c.name, IOContext.DEFAULT)
        val remote = c.mirrored && (in match
          case _: AspenIndexInput => true
          case s: SwitchingIndexInput => !s.readsLocally
          case _ => false)
        if stopped || remote then
          closeQuietly(in)
          if remote then synchronized(skipped += 1)
          0L
        else
          opened.add(in)
          val n = math.min(in.length(), remaining)
          in match
            case a: AspenIndexInput => loads.add(a.prefetchLoaded(0, n))
            case other => other.prefetch(0, n)
          synchronized:
            files :+= c.name
            bytes += n
          n
      catch
        case e: AlreadyClosedException => throw e
        case NonFatal(e) =>
          logger.warn(s"Prewarming ${c.name} of segment ${c.segment} failed", e)
          0L
