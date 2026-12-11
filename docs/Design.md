# lucene-aspen Design

This document describes lucene-aspen as it is implemented: how it stores Lucene indexes in Aspen, how commits and
deletions work, the trade-offs behind those choices, the workloads it suits, and the ones it does not. It is kept up to
date with the code (see `CLAUDE.md`). The dated specs in `docs/superpowers/specs/` record how each part was decided;
where they and this document differ, this document and the code are current.

**Status:** nothing is implemented yet. Every section below describes the approved design
(`docs/superpowers/specs/2026-12-11-lucene-aspen-design.md`) and is marked *(planned)* until its part is built.

## What it is

A Lucene `Directory` implementation backed by Aspen, a distributed transactional object store, used as a Scala 3
library with Lucene 10.x. Lucene files are immutable once written, so the library needs only appends, byte-range reads
and atomic metadata changes, all of which Aspen provides. One writer per index, on any host; any number of readers on
any hosts, seeing changes at each commit.

Not included: sharding (one index per `Directory`; the application shards), a zero-code drop-in (Lucene has no
`Directory` SPI), near-real-time visibility for remote readers (kept possible), multiple writers per index.

## Storage model *(planned)*

### Indexes

Each index is named, registered in Aspen's registry, and has a root KeyValue object on the index's metadata allocator.
Its configuration, fixed at creation, names a metadata allocator and a content allocator (RandomAccessReedSolomon or
Replication) and a chunk size (default 8 MiB, never more than the content allocator's object size limit, about 10 MiB in Aspen). Separate
allocators let file metadata and file content live on different hosts or media.

### Files and chunks

A file's content is a sequence of chunk DataObjects on the content allocator. Metadata, on the metadata allocator:

| Structure | Key | Value |
|---|---|---|
| root `fence` | | pointer to the fence DataObject (epoch, owner, released) |
| root `writer-heartbeat` | | owner id, last-renewed HLC |
| file table | file name | file id, state (`Writing`/`Complete`), length, chunk size, chunk count |
| chunk map | file id + chunk index | chunk pointer |
| pending deletions | deletion HLC + file id | the deleted file entry |
| leases | instance id | holder, last-renewed HLC, oldest-open stamp |

## Writing and committing *(planned)*

- `createOutput` inserts a `Writing` entry (must not exist). Writes are buffered (1 MiB) and appended to the current
  chunk; a new chunk is allocated in the transaction that adds it to the chunk map. `close` marks the entry `Complete`,
  after which the file is durable and readable everywhere, so `sync` only waits and `syncMetaData` is a no-op.
- The writer lock is a fence object, as in amoeba-disk: taking it bumps the epoch; a heartbeat key is renewed every
  5 s, and a takeover is allowed once it is 30 s old or the fence is released. Every metadata-changing writer
  transaction takes a shared revision lock on the fence, so a writer that lost the lock can change nothing. Data
  appends are not fenced; they are harmless since only a fenced `close` makes a file visible.
- `rename` is one transaction, so a Lucene commit (`pending_segments_N` to `segments_N`) is one atomic Aspen
  transaction.

## Reading *(planned)*

- **Remote mode:** inputs read byte ranges from Aspen through a per-JVM block cache (64 KiB blocks, bounded by bytes),
  honouring `prefetch` and `ReadAdvice`. Files never change, so cached blocks never need invalidation.
- **Local mirror mode:** a reader downloads a commit's files to local disk before `listAll` reveals that commit, then
  reads them through `MMapDirectory`. The writer writes through to its local copy.
- Readers refresh with Lucene's normal `DirectoryReader.openIfChanged`.

## Deletion and reader leases *(planned)*

`deleteFile` removes the name at once and moves the entry to pending deletions. Every directory instance holds a lease
(renewed every 5 s, expiring after 30 s) reporting the oldest open stamp of its open inputs (downloads included),
taken before the entry is read with a settled read. The writer's reclaimer frees a deleted file's chunks once every
lease has expired or has been renewed past the deletion time plus a 20 s margin with nothing open from before it. A
reader whose lease expired reports reads of reclaimed chunks as errors, never as other data.

## Key trade-offs

*(Filled in as parts are implemented.)*

## Ideal use cases

*(Filled in as parts are implemented.)*

## Where it is not appropriate

*(Filled in as parts are implemented.)*

## Operational requirements

*(Filled in as parts are implemented.)*

## Open work

- Near-real-time publishing of flushed segments to remote readers.
- Solr `DirectoryFactory` / OpenSearch store plugin adapters.
- Off-heap block cache.
