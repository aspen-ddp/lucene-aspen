# lucene-aspen

lucene-aspen stores [Apache Lucene](https://lucene.apache.org) indexes in [Aspen](https://github.com/aspen-ddp/aspen),
a distributed transactional object store. It is a Scala 3 library for Lucene 10.x. An index lives in Aspen rather than
on a local disk: one writer, on any host, and any number of readers on any hosts, which see each commit when they
reopen, or each refresh of the writer with near-real-time readers. The index is as durable as the Aspen pools it is
stored in, and a writer can move to another host.

[The design document](docs/Design.md) explains how it works and what it suits and does not suit.

## Using it

Open an `AspenDirectory` where you would open an `FSDirectory`. Everything else in Lucene is unchanged:

```scala
val dir = AspenDirectory.open(index)   // instead of FSDirectory.open(path)
```

An index is created once, by name, and opened by that name from any host. Its configuration names the Aspen allocators
for metadata and for file content (the content allocator's IDA must be Replication or RandomAccessReedSolomon) and the
chunk size (default 8 MiB):

```scala
import io.github.aspen_ddp.aspen.client.{AspenClient, PoolObjectAllocatorId}
import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, DirectoryOptions, IndexConfig}
import scala.concurrent.Await
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration.*

val client: AspenClient = ???                     // connected to your Aspen system
val pool = PoolObjectAllocatorId(poolId)          // a pool of that system

Await.result(AspenIndex.create(client, "products", IndexConfig(pool, pool)), 1.minute)

val index = Await.result(AspenIndex.open(client, "products"), 1.minute)
```

`AspenIndex.delete(client, name)` deletes an index and frees all it holds. It refuses with `IndexInUse` while any
directory has the index open, unless `force = true`. Once a deletion has begun the index refuses new opens; if it was
interrupted, call `delete` again to finish it. That call too fails `IndexInUse`, freeing nothing, while a directory
still has the index open.

### A writer and a reader

```scala
import org.apache.lucene.analysis.standard.StandardAnalyzer
import org.apache.lucene.document.{Document, Field, TextField}
import org.apache.lucene.index.{DirectoryReader, IndexWriter, IndexWriterConfig, Term}
import org.apache.lucene.search.{IndexSearcher, TermQuery}

val dir = AspenDirectory.open(index)
val writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))
val doc = new Document()
doc.add(new TextField("title", "aspen trees grow in clonal colonies", Field.Store.YES))
writer.addDocument(doc)
writer.commit()
writer.close()

// On any host, with its own directory on the same index
val readerDir = AspenDirectory.open(index)
val reader = DirectoryReader.open(readerDir)
val hits = new IndexSearcher(reader).search(new TermQuery(new Term("title", "aspen")), 10)
reader.close()
readerDir.close()
dir.close()
```

Refresh a reader with `DirectoryReader.openIfChanged` as usual.

### Near-real-time readers

To show readers on other hosts the writer's uncommitted documents, publish the writer's point with an
`AspenNrtPublisher` and read through an `AspenNrtReaderManager`, a `ReferenceManager` used like a `SearcherManager`:

```scala
import io.github.aspen_ddp.lucene.{AspenNrtPublisher, AspenNrtReaderManager}

// On the writer's host, at each refresh (every second, say)
val publisher = new AspenNrtPublisher(writer, dir)
writer.addDocument(doc)
publisher.publish()          // one small transaction; nothing is copied

// On any host
val manager = new AspenNrtReaderManager(readerDir)
manager.maybeRefresh()       // shows the newer of the latest published point and the latest commit
val reader = manager.acquire()
try new IndexSearcher(reader).search(new TermQuery(new Term("title", "aspen")), 10)
finally manager.release(reader)
```

Only commits survive a writer crash: documents readers saw only in a published point disappear if the writer crashes
before committing them.

### Options

`AspenDirectory.open(index, DirectoryOptions(...))` tunes a directory. The defaults suit most uses:

| Option | Default | |
|---|---|---|
| `leaseRenewInterval` | 5 s | how often the directory renews its lease |
| `leaseExpiry` | 30 s | when an unrenewed lease of this directory counts as expired (see below) |
| `reclaimInterval` | 10 s | how often the writer frees deleted files no reader has open |
| `reclaimBatch` | 64 | objects freed per transaction |
| `reclaimGrace` | 60 s | how long a deleted file is kept before the writer may free it (NRT readers rely on it) |
| `writeBufferSize` | 1 MiB | bytes an output buffers before appending to Aspen |
| `blockSize` | 64 KiB | unit of reading and caching |
| `readAheadBlocks` | 8 | blocks loaded ahead of sequential and merge reads |
| `blockCache` | `BlockCache.shared` (256 MiB per JVM) | the cache of blocks read; `BlockCache(maxBytes, Some(DiskCacheOptions(path, maxBytes)))` adds an on-disk tier |
| `ioTimeout` | 60 s | the bound on each Aspen step before it fails with an `IOException` (see below) |
| `holder` | the host name | names the instance in its lease, for operators |
| `mirror` | `None` (remote mode) | `Some(MirrorOptions(path))` reads a local copy of each commit under `path` |

Remote mode reads from Aspen through the block cache; mirror mode keeps a local copy of the whole index. A block cache
built with `DiskCacheOptions` adds an on-disk tier below its memory tier, bounded by size and kept across restarts, for
hosts whose disk cannot hold the whole index: build one such cache per JVM and pass it as `blockCache` to every
directory. It was chosen over a hybrid mode, a size-limited mirror that keeps its highest-priority files local and
reads the rest remotely, because it is simpler to build and gives most of the benefit. It does not rule that hybrid
out: it could be added later, on top of the disk tier, should the need arise.

Once a directory's lease has expired, the write lock of a crashed writer can be taken and the files a crashed reader
had open can be freed. `leaseExpiry` is stored in the lease and must exceed `leaseRenewInterval`. A call made of several
Aspen steps waits a small multiple of `ioTimeout`.

Each lease is judged by the `leaseExpiry` its own directory stored in it, so directories of one index may use
different expiries, and `AspenIndex.delete` judges them the same way whatever its `options`. Hosts' clocks must agree
within `leaseExpiry - leaseRenewInterval`; see "Operational requirements" in the design document.

## Building

Aspen is not published to a public repository yet: run `sbt publishLocal` in a checkout of it first, and again after
any change to it. Then `sbt compile` here. `sbt test` runs the tests, against an Aspen system in memory, and
`sbt conformance/test` runs Lucene's own `BaseDirectoryTestCase` against `AspenDirectory`.
