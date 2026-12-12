# Near-real-time visibility for remote readers: design

Item 1 of `Todo.txt` (now removed from it). Status: implemented; `docs/Design.md` describes what was built.

## Intent

Readers on other hosts see a writer's changes only at each commit today. OpenSearch's segment replication shows a
primary's flushed segments on replicas at each refresh (about a second); this closes that gap. It is cheaper here than in
OpenSearch: a flushed file is durable and readable from every host once its output closes, so publishing a refresh
costs one small fenced transaction, not an upload.

Who uses it: applications that run an `IndexWriter` on one host and search on others, and later the Solr and OpenSearch
adapters (Todo item 5), whose refresh hooks would drive the two classes below.

## Goals

- A writer-side publisher that, at each refresh, makes the writer's current point-in-time (`SegmentInfos`) visible to
  readers on any host, in remote and mirror mode.
- A reader-side `ReferenceManager[DirectoryReader]` that applications refresh as they refresh a `SearcherManager`,
  showing the newest of the latest checkpoint and the latest commit.
- Readers never read wrong bytes, even across writer failover and segment-name reuse.
- Readers that fall behind (paused, slow downloads) catch up; they are never stuck on a checkpoint whose files are
  gone.

## Non-goals

- Durability of uncommitted data. Only commits survive a writer crash (that is Todo item 2, the translog). A
  checkpoint's documents that were never committed disappear from readers once a new writer publishes or commits.
- Showing checkpoints through plain `DirectoryReader.open`/`openIfChanged` on the directory (decided against: a
  synthetic `segments_N` would take generations the writer will use and confuse `listCommits` and any `IndexWriter`).
- Faster writer failover (Todo item 3), prewarming (item 4).

## Anti-goals

- A reader reading another file's bytes because a crashed writer's successor reused a segment name.
- A slow or paused reader keeping deleted storage pinned forever, or blocking the writer.
- A fenced (taken-over) writer publishing.
- Publishing turning into a transaction storm, or a collision hotspot with lease and file-table writes.

## Constraints

Everything in `CLAUDE.md` and Aspen's invariants: each publish transaction updates each object once, has a pin, stores
the pointer of anything it allocates, and takes the shared revision lock on the `write.lock` fence. The new record is
in `lucene_aspen.proto`, versioned. Crash-only: nothing depends on the publisher or the manager closing. `docs/Design.md`
is updated in the same change (NRT moves from "kept possible" to implemented; the reclaim grace, the new root key,
index deletion and the mirror's held files are described; the "not appropriate" and trade-off entries about
commit-level visibility are revised).

## Approaches considered (retention of a checkpoint's files)

The writer may delete a checkpoint's files (merges, newer flushes) right after publishing it, and its reclaimer frees a
deleted file on its next pass (every `reclaimInterval`, 10 s) once no registration holds it. A reader must register
before that.

1. **Readers retry only.** A reader that finds a file gone re-reads the newest checkpoint and starts again. No writer
   change, but under heavy merging a slow reader (a mirror downloading large files) can keep losing the race.
2. **Writer holds the files** (`writer.incRefDeleter(infos)` until a time or a number of later checkpoints passes), as
   Lucene's replicator does. Ties retention to the publisher's process and timers.
3. **Reclaim grace plus retry (chosen by the user).** The reclaimer frees no pending entry younger than `reclaimGrace`;
   readers keep the retry of (1) for pauses longer than that. A few lines in one place, crash-only by construction
   (the age is in the pending key), and it narrows the same race for commit readers. Cost: deleted files occupy
   storage about one grace longer.

The reader side was also decided: a separate reader manager (user's choice), not a directory that shows checkpoints as
commits.

## The design

### Checkpoint record

New proto message (field numbers are the builder's):

```
message NrtCheckpoint {
  uint32 format_version = 1;
  uint64 epoch = 2;              // the write.lock fence epoch of the publishing writer
  uint64 version = 3;            // SegmentInfos.getVersion()
  int64 base_generation = 4;     // SegmentInfos.getLastGeneration(): the newest commit this point builds on (0: none yet)
  bytes segment_infos = 5;       // SegmentInfos.write(IndexOutput) bytes
  repeated NamedFile files = 6;  // every file of SegmentInfos.files(true) except the segments file
  int64 generation = 7;          // SegmentInfos.getGeneration() when written: readers pass it to readCommit
}
message NamedFile { string name = 1; FileEntry entry = 2; }
```

Each file carries its full `FileEntry` (file id, length, chunk count, readers object), so readers open files by id
(`AspenIndexInput.openEntry`), never by name. A file the writer deleted keeps its entry in pending deletions and its
readers object until reclaimed, so a reader can register on it after the name is gone; a name reused by a later
writer is a different file id and is never confused with it.

Storage: one DataObject on the metadata allocator, its pointer under a new root key `nrt`. The first publish allocates
it and inserts the pointer (`requireDoesNotExist`, fenced, like a lock's first use; a racing first publish re-reads and
uses the winner's). Later publishes overwrite the object at the revision read, under the fence guard. So the root is
written once, and publishes do not collide with lease inserts. A record larger than the allocator's `maxObjectSize`
fails the publish with an `IOException` (roughly 100 bytes per file: tens of thousands of files fit).

### Writer side: `AspenNrtPublisher`

Constructed from the `IndexWriter` and the `AspenDirectory` it writes to (which must hold `write.lock`).

- It owns the writer's NRT reader: each `publish()` (or `maybeRefresh`) opens or refreshes it with
  `DirectoryReader.open(writer, applyAllDeletes = true, writeAllDeletes = true)` / `openIfChanged(old, writer, true)`,
  so deletions are written to `.liv` files in Aspen, not held in memory. It may expose that reader (for example as a
  `ReferenceManager`) so the writer's host searches the same point; the builder decides the exact shape.
- It holds the files of the last point it published with `writer.incRefDeleter(infos)`, and releases them only once
  a newer point's record has committed (taking the new point's hold before building its list). So the latest published
  checkpoint's files are never deleted while its writer lives, even if the application stops publishing while merges
  continue (as Lucene's `PrimaryNode` holds its current point). The cost is only that files superseded since the last
  publish wait for the next one. Retention of older checkpoints' files, for readers still switching to them, is the
  reclaim grace's job. If the writer crashes the hold vanishes with it.
- It reads the `FileEntry` of every file (all `Complete`; one is not, or missing, fails the publish) and writes the
  record in one fenced transaction. A fenced writer fails `WriterFenced`.
- API and rate: `publish()` blocks until the record commits (or fails), like `SearcherManager.maybeRefreshBlocking`.
  Calls run one at a time; a caller arriving while one runs waits, then publishes the newest point. A point whose
  version equals the last published one is not published again. There is no timer: the application's refresh cadence
  (or an adapter's refresh hook) bounds the publish rate, as it bounds `SearcherManager` refreshes. A failure,
  `WriterFenced` included, is thrown to the caller.
- A commit needs no publish: readers see commits directly (below). The publisher runs nothing on its own after the
  application stops calling it; nothing depends on its close.

### Reclaimer: `reclaimGrace`

New `DirectoryOptions.reclaimGrace` (default 60 s, at least 0). A pass takes only pending entries whose deletion HLC is
older than its start time minus the grace (pending keys sort by deletion HLC, so it stops at the first younger one).
Entries already in `Freeing` are always continued. Applies to every writer, NRT or not. It must exceed the time a
reader needs to go from reading a checkpoint to registering its files (milliseconds for remote readers; for mirror
readers, until each file's download begins, which `downloadParallelism` and the checkpoint's size bound).

### Reader side: `AspenNrtReaderManager`

A `ReferenceManager[DirectoryReader]` over an `AspenDirectory` (remote or mirror). `refreshIfNeeded`:

1. Reads the newest commit (its `segments_N`, as `DirectoryReader` finds it) and the checkpoint record (the `nrt`
   pointer is read once and cached; then one object read per refresh).
2. Chooses the newer: the checkpoint wins iff its `base_generation` is at least the newest commit's generation (no
   commit counts as -1; `getLastGeneration()` is 0 before a writer's first commit, so its checkpoints win), it differs from
   what is shown, and it is not *skipped* (step 4); otherwise the commit wins if newer than what is shown. A record
   whose `format_version` this build does not know is logged and ignored (the commit is used). In mirror mode the
   newest commit is the table's newest `segments_N`, read through a new mirror accessor, not the commit the mirror
   shows: a checkpoint built on commit N does not beat commit N+1 just because N+1 is still downloading. The winner is
   shown only once it is local; until then the current reader stays. So a writer's commit after a
   checkpoint replaces it (the commit has everything the checkpoint had), and after a takeover the old writer's
   checkpoint is shown until the new writer commits or publishes. Among checkpoints, `(epoch, version)` orders them.
3. Opens it with `StandardDirectoryReader.open(view, infos, oldLeaves, null, executor)` so unchanged segments' readers
   are reused. `infos` comes from `SegmentInfos.readCommit` over the record's bytes (checkpoint) or the directory
   (commit). For a checkpoint, `view` is a read-only `Directory` that resolves names through the record's entries and
   opens them by entry; for a commit, the directory itself.
4. If a checkpoint's file is gone (`NoSuchFileException`), that checkpoint is *skipped*: remembered by
   `(epoch, version)` and never chosen again, and the refresh starts again from step 1, which now picks a newer
   checkpoint if one appeared or else the newest commit. With the publisher's hold this happens only to a checkpoint
   that is no longer the newest (a reader paused past the grace) or to the last checkpoint of a writer that was taken
   over (whose successor deleted its uncommitted files); in the latter case readers fall back to the last commit,
   losing the uncommitted documents, as the non-goals accept. A gone file of a commit restarts from step 1 as
   well; a second gone file in one refresh keeps the current reader and returns `null`, so the next refresh retries.
   The constructor does the same with no current reader: if nothing can be opened it fails, `IndexNotFoundException`
   on an index with neither a commit nor a usable checkpoint. Other failures propagate as `IOException`, as
   `SearcherManager`'s do.

The view must keep resolving the shown checkpoint's names while its reader is open (segment readers may open files
lazily). Each input registers as today, so files an open reader uses stay pinned regardless of the grace.

### Mirror readers

The manager calls the mirror's `Downloader.ensureLocal` on the checkpoint's entries before switching (step 3 waits for
it), then opens local copies by file id through the mirror's `MMapDirectory`, falling back to remote reads as the mirror
does. The mirror gains a set of *held* file ids, which its sweep and `deleteFile` treat like the shown commit's, whether or
not the directory holds `write.lock` (a general mirror feature, so a manager over the writer host's own mirror
directory works too): the
manager holds the files of the checkpoint being downloaded and of every checkpoint reader still open, and releases them
when that reader is closed (its last reference released). A newer checkpoint arriving mid-download does not cancel it
(the builder may add cancellation like the mirror's target). Mirror readers that use commits go through the mirror's
existing shown-commit path.

### Index deletion

`AspenIndex.delete` frees the checkpoint object along with the other objects (step 3) and the `nrt` root key goes with
the root.

### Testing

- Unit/integration (in-memory Aspen): publish and read a checkpoint in remote and mirror mode; a reader sees
  uncommitted documents; a commit after a checkpoint supersedes it; a fenced writer's publish fails `WriterFenced`;
  reclaim grace keeps a deleted checkpoint file until the grace passes, then frees it; a reader whose checkpoint files
  were freed retries on the newest and ends up current; segment-name reuse after takeover: a reader holding the old
  writer's checkpoint never reads the new writer's same-named file; concurrent `publish()` calls; a publisher that stops publishing while merges continue keeps its last checkpoint readable.
- End-to-end in `EndToEndSuite`: a writer indexing and publishing every few hundred ms, with merges, while remote and
  mirror readers refresh and check counts monotonically within one writer epoch.
- `BaseDirectoryTestCase` must still pass in both modes (the reclaim grace must not break it; set it to 0 there if
  needed).

## Left to the builder

Class and package placement; exact proto field numbers; whether the publisher exposes the writer-side reader as a
`ReferenceManager`; the view `Directory`'s handling of `listAll`/`fileLength`; logging; cancellation of superseded
mirror checkpoint downloads.

## Calls made in this design (not decided by the user)

- Checkpoint files are named by full `FileEntry` and opened by id.
- The record lives in its own DataObject behind a root key, overwritten in place.
- `reclaimGrace` default 60 s, applying to all writers.
- `publish()` blocks, runs one at a time, has no timer; the application's cadence bounds the rate.
- The publisher holds the last published point's files until a newer one commits.
- A checkpoint with a gone file is skipped for good; readers fall back to a newer checkpoint or the newest commit.
- In mirror mode, comparison uses the table's newest commit; the winner is shown once local.
- No commit counts as generation -1; an unknown record version is ignored.
- The mirror's held set applies with or without `write.lock`.
- Ordering: checkpoint vs commit by `base_generation`; among checkpoints by `(epoch, version)`.
- On a gone file the manager retries once per refresh, then keeps the current reader.
