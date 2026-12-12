# Local mirror reader mode: design

Date: 2026-12-11. Item 1 of `Todo.txt`. Builds on `2026-12-11-lucene-aspen-design.md` ("Local mirror mode (built
second)") and `docs/Design.md`; where this document and the earlier spec differ, this one is current.

## Intent

In remote mode every block missing from the block cache is an Aspen range read. Search over an index much larger than
the cache is then bounded by Aspen's read latency, which is the main gap with OpenSearch's hot tier: there, primaries
and replicas search local copies and fetch new segments from the remote store. Mirror mode closes that gap. A directory
in mirror mode keeps a full local copy of the index and serves reads from it through Lucene's `MMapDirectory`. It costs
local disk (about the size of the index) and the time to download each commit's new files. Remote mode stays as the
counterpart of the warm tier. The application picks a mode for each directory.

## Goals

- A reader in mirror mode makes a commit visible only once all its files are on local disk. Until then it keeps
  serving the commit it has. Lucene's normal refresh (`DirectoryReader.openIfChanged`) needs no change: it simply
  never sees a commit that isn't fully local.
- `AspenDirectory.open` in mirror mode **blocks until the latest commit is local** (decided). A fresh reader never sees
  an empty index or reads a commit remotely.
- Local files **are kept across restarts** (decided). They are keyed by file id, and file contents never change, so
  after a restart only the missing files are downloaded.
- A writer in mirror mode writes each file through to its local copy as well as to Aspen, so merges and its own
  readers read local files.
- A local file is removed once the index no longer has it (its file id is gone from the file table), it is not part
  of the commit the directory is showing, and no input of this directory has it open.
- The download step is a separate internal component that takes a set of files, so NRT (Todo item 2) can reuse it
  for checkpoints.

## Non-goals

- A size limit on local disk, eviction, or a partial local cache. That is the on-disk tier of Todo item 5. Mirror mode
  needs about the size of the live index, plus the files of older commits that open readers still hold, plus the next
  commit's new files while they download.
- Sharing one local copy among several directories at once (decided). One directory per (path, index) at a time, even
  within one JVM. An application that opens its writer and its readers as separate `AspenDirectory` instances gives
  each its own mirror path, and pays for the disk twice. The usual Lucene setup, where the writer and its readers share
  one directory, is unaffected.
- Cleaning up the local files of indexes that were deleted, or that this host no longer opens. That is left to the
  operator.
- NRT visibility. This design keeps it possible, nothing more.

## Anti-goals (would make it a failure even if it works)

- A writer that ever fails to see the index's latest commit. Hiding a commit from an `IndexWriter` can make it start a
  new index, and its `IndexFileDeleter` would then delete every file of the real commit.
- A local disk problem (full, I/O error) that fails a write to Aspen, or makes a reader serve wrong bytes. Local
  failures degrade to remote reads or to a commit staying hidden. They are logged, never thrown into the write path.
- A crash that leaves a partly written local file which a restart takes for a complete one.
- A refresh that throws `IndexNotFoundException` because the commit the reader shows was deleted remotely while the
  next one is still downloading.

## Constraints

- Lucene's `Directory` contract (javadoc and `BaseDirectoryTestCase`) holds in mirror mode as in remote mode.
- Crash-only: nothing depends on `close`. Local files left by a crash are either complete (their final name) or
  temporary (removed at the next open).
- Lease and deletion rules are unchanged. A download registers in the file's readers object for as long as it runs,
  exactly like an open input. A file that is fully local needs no registration: the directory reads its own copy, so
  readers of old commits in mirror mode do not hold files back from the reclaimer. This is better than remote mode.
- Persisted formats live in the library's own `.proto`, carry a version number, and never import Aspen's
  `codec.proto`.
- Local filesystem work uses os-lib. Caches use Scaffeine.
- The supported OS is Linux, where an mmapped file can be unlinked safely. The removal rule (no open input) also keeps
  it correct where it cannot be.

## Approaches considered

- **A. A gate inside `AspenDirectory` (chosen).** Mirror mode is a `DirectoryOptions` setting. `listAll` hides a
  `segments_N` whose files are not all local and starts downloading them. `openInput` serves local files through an
  internal `MMapDirectory` and falls back to remote reads for anything else. Hiding stops while the directory holds
  `write.lock`. Applications change nothing beyond the option.
- **B. The same behaviour in a wrapper `Directory`.** Keeps the concerns apart, but needs file ids and file-table access
  that are internal, and cannot easily reach into the write path for write-through. It ends up as A with an extra
  layer.
- **C. An explicit sync call instead of hiding.** `listAll` stays truthful, and the application syncs before opening a
  reader. That avoids the writer risk and is closer to NRT's reader-side manager, but every application changes how it
  refreshes, and a plain `openIfChanged` would quietly read remotely.

The user chose A. It keeps "construct it where you would construct an `FSDirectory`" true for mirror readers. The
writer risk is handled by one rule (no hiding under `write.lock`), and the separate download component keeps C's style
available for NRT.

## Design

### Configuration

`DirectoryOptions.mirror: Option[MirrorOptions] = None`. `None` is remote mode, unchanged.
`MirrorOptions(path: os.Path, downloadParallelism: Int = 4)`, validated like the other options. *Builder's call:* the
exact name and default of the parallelism knob, and whether any further knobs are needed.

### Local layout

- `path` may serve several indexes. Each index has its own subdirectory named by the index's registry UUID (the id
  `AspenIndex.create` registers), so two indexes never mix and a deleted and re-created name gets a fresh directory.
- In that subdirectory:
  - `mirror.lock`: a file whose OS file lock (`FileChannel.tryLock`) the directory holds while open. The OS drops the
    lock when the process dies, which suits crash-only. If the lock is held (another process, or another directory in
    the same JVM), `open` fails with a new `MirrorInUse` `IOException`.
  - `manifest`: a `MirrorManifest` record in `lucene_aspen.proto` (`format_version`, index UUID), written once when the
    subdirectory is created. A version this build does not know, or a UUID that doesn't match, fails `open` rather than
    trusting the files.
  - Complete files, named by file id (the UUID's canonical string).
  - Temporary files, named `<fileId>.<random>.tmp`.
- A file gets its final name only after its bytes are written and fsynced, by an atomic rename, followed by an fsync of
  the directory. So a final name always means a complete file, even after a power loss.
- At `open`: delete every `.tmp` file. A complete file whose id is in the file table but whose length differs from the
  entry's is deleted and downloaded again. Files whose ids are not in the table are removed by the sweep (below).

### The mirror component (`impl.LocalMirror`)

It is internal and owned by `AspenDirectory` in mirror mode. Its surface, in outline (*builder's call*: exact
signatures):

- `isLocal(fileId)`, and opening a local file as an `IndexInput` through an internal `MMapDirectory` over the
  subdirectory, passing the `IOContext` on.
- `ensureLocal(files: Seq[(name, FileEntry)]): Future[Unit]`: downloads every file not already local, at most
  `downloadParallelism` at a time, and completes once all are local. This is the call NRT will reuse.
- A write-through sink for outputs (below).
- The sweep (below).

**Downloading one file:** register in its readers object (`LeaseManager.register`, as an input does), read its chunk
pointers, read each chunk whole from Aspen (bypassing the block cache, so a download never evicts the hot set), and
write the bytes in order to a temp file. Compute the CRC32 as the bytes are written. If the file ends with a Lucene
codec footer, check the CRC against the footer's checksum (as `CodecUtil.retrieveChecksum` reads it). Then fsync,
rename, and unregister (best effort, as an input's close is). A registration that fails `NoSuchFileException` (the file
was deleted and reclaimed), an entry that is not `Complete`, or a bad checksum fails that file. Every Aspen step is
bounded by `ioTimeout`. A whole download is not bounded while it keeps making progress.

### Readers: which commit is shown

The directory keeps a **shown commit**: the name of the newest `segments_N` it has made visible, and the name-to-file-id
map of that commit's files (from `SegmentInfos.files(true)`, `segments_N` included).

- **Which commits are complete.** A `segments_N` is *complete locally* when it and every file it names are local.
  At every `listAll`, the newest `segments_N` in the table that is complete locally and newer than the shown commit
  becomes the shown commit at once, with no download. This is what gives read-your-writes: a commit made by this
  directory's own writer is complete locally through write-through, so a `DirectoryReader.open` right after
  `writer.close()` sees it, even on an index that was empty at `open`. *(Our call, from the builder check.)*
- **Parsing a commit.** `SegmentInfos.readCommit` opens the `segments_N` and every segment's `.si` file through the
  directory it is given. It runs against an internal parse view whose `openInput` first downloads the requested file
  (`ensureLocal` on that one file), then opens the local copy. A commit's `.si` files are needed locally anyway, so
  nothing is read twice. A file that is deleted during the parse (`NoSuchFileException`) abandons that commit, as a
  failed download does. *(Our call, from the builder check.)*
- **`open`.** List the file table and take the newest `segments_N`. If there is none (an empty index), return at once.
  Otherwise parse it through the parse view, call `ensureLocal` on its files, record it as the shown commit, and
  return. If the commit fails because a file was deleted meanwhile (the writer moved on), start again with the
  then-newest commit. Any other failure fails `open`.
- **`listAll` (when `write.lock` is not held).** List the file table. Exactly one `segments_N` is visible: the shown
  commit. Every other `segments_N` is hidden, older ones included, so `DirectoryReader.listCommits` sees one commit.
  Readers run no deletion policy, so nothing depends on older ones. *(Our call, from the builder check.)* If the newest
  `segments_N` in the table is newer than the shown commit and not complete locally, it becomes the download *target*,
  and its download starts in the background if it isn't already running. When a target's download completes, it
  becomes the shown commit and appears in the next `listAll`. The shown commit's names are always listed, **even if
  they are gone from the table**. So a reader whose writer deleted the shown commit, while the next one is still
  downloading, keeps seeing a valid commit instead of no commit at all.
- **One target at a time.** If a newer commit appears while a target downloads, the target switches to it once the
  files in flight finish. Files already downloaded are kept (commits share most of their files), and those the new
  target doesn't need are removed by the sweep. Under commits that arrive faster than their new files can be
  downloaded, a reader can fall behind indefinitely. This is inherent to the mode and documented as an unsuitable
  workload.
- A target that fails is logged and dropped, and the next `listAll` picks the newest commit again. The reader keeps
  serving the shown commit throughout.
- Downloads are started only by `open` and `listAll`. Readers refresh by polling `openIfChanged`, which calls `listAll`,
  so no separate poller is needed. *Builder's call* whether a parsed commit's file list is cached by its `segments_N`
  file id, so `listAll` doesn't re-read it.

### Opening inputs

- While `write.lock` is not held, a name in the shown commit's map resolves through that map with no Aspen access, and
  opens the local file. This is what makes the shown commit usable after it was deleted remotely. While the lock is
  held the map is not consulted, so it can never shadow a name the writer has since deleted or recreated.
- Any other name is looked up in the file table, as today. If its file id is local, the local file is opened.
  Otherwise the read goes remote through `AspenIndexInput`, unchanged. Examples: `pending_segments_N`, files of a commit
  not yet shown, and a writer reading a file whose write-through failed.
- The directory counts open local inputs per file id. The master input's `close` decrements the count. Clones and
  slices share the master's, as they do in remote mode.

### Writers

- **No hiding and no extra names while `write.lock` is held.** `listAll` returns the file table as is, so an
  `IndexWriter` (which obtains the lock before it reads the commit) always sees the latest commit. Files of that commit
  that are not local are read remotely. Normally all are local, because `open` blocked on the latest commit.
- **Mirroring continues under the lock.** The shown commit and the target are still tracked, and each `listAll` still
  starts the newest commit's download if it isn't complete locally. A directory that was a lagging mirror reader and
  takes the lock on failover thus fills in its local copy in the background, reading remotely meanwhile, and the
  sweep keeps its rule. Once the lock is released, hiding resumes with the shown commit already at the writer's last
  commit (complete locally through write-through). *(Our call, from the builder check.)*
- **Write-through.** In mirror mode `AspenIndexOutput` also writes each flush to a local temp file for its file id.
  After `close` has completed the entry in Aspen, it fsyncs and renames the temp file to its final name. A local failure
  (disk full, I/O error) is logged, and the temp file is deleted. The output carries on remote-only, and the file is
  read remotely until some later download fetches it. A failure in Aspen behaves as today, and the temp file is
  deleted.
- `deleteFile` deletes the local copy too, unless an input has it open (then the sweep removes it later).

### The sweep

It runs after each `listAll` and at `open`. It removes a local file only when all of these hold:

1. Its id was seen on disk **before** the file-table listing it compares against began. This rules out a file that a
   write-through or download completed after that listing.
2. Its id is not in that listing.
3. It is not in the shown commit or the current target.
4. No input of this directory has it open.

Temp files are never touched by the sweep, except at `open`.

### Failure and crash behaviour

- A crash during a download or write-through leaves only temp files, which the next `open` deletes.
- A crash leaves `mirror.lock` free (the OS drops the lock) and leaves the complete files, which the next `open`
  checks and reuses.
- A full disk shows up as a hidden commit that is retried on later `listAll` calls, and as remote reads for write-through
  files. It is logged on every failure. *Builder's call*: log rate limiting.

## Docs to update in the same change

`docs/Design.md`: replace "Local mirror mode *(planned)*" with the mode as built, update the Status line, Key
trade-offs (remote reads, deferred reclamation: old mirror readers no longer hold files), Ideal use cases, Where it is
not appropriate (commits faster than downloads), Operational requirements (local disk, Linux, one directory per path and
index, operator cleanup of unused index subdirectories), and Open work. `Todo.txt`: remove item 1.

## Testing

- **Unit:** download, checksum failure, rename only when complete, temp cleanup and length checks at open, the sweep's
  four conditions (including a file completed after the listing began), `MirrorInUse`, manifest mismatch.
- **End to end** (`EndToEndSuite` style, on one in-memory Aspen):
  - a mirror reader never sees a commit before all its files are local;
  - `open` blocks until the latest commit is local, and returns at once on an empty index;
  - a restart downloads only the missing files;
  - the shown commit stays visible and readable after the writer deletes it while the next one downloads;
  - a commit whose file is deleted mid-download is abandoned, and a newer one is shown;
  - a mirror writer always sees the latest commit and its merges read local files;
  - a write-through that fails locally still commits;
  - old mirror readers don't keep files pinned remotely;
  - local files of dropped commits are removed once their inputs close.
- **Conformance:** `sbt conformance/test` passes with mirror mode on, as well as in remote mode.

## Left to the builder

The calls marked *builder's call* above, how `LocalMirror` is split into classes, the thread pool for downloads (it
must not block the Aspen client's threads), and how the test fixtures fake a full disk or a slow download.
