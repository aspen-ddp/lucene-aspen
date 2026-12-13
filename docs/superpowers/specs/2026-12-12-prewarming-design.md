# Prewarming new segments, and per-call download cancellation: design

Item 1 of `Todo.txt`. Status: implemented; docs/Design.md describes what was built.

## Intent

When a reader moves to a newly visible commit or NRT checkpoint, its first searches on each new segment miss the block
cache (remote mode) or the OS page cache (mirror mode), so a refresh is followed by a burst of slow queries. Users that
refresh often, such as replicas showing a primary's refresh about every second, pay this at every refresh. This change
loads the parts of each new segment that searches touch first before the reader is handed out.

Separately, a mirror NRT checkpoint download can fail `Cancelled` because of an unrelated commit: `Downloader.cancelPending()`
cancels every `ensureLocal` call made so far, from any caller, so when a newer commit cancels the mirror's running target
it also cancels the reader manager's checkpoint download. Under frequent commits a refresh then keeps its old reader
again and again (files already local are kept, so it eventually gets through, but late). This change gives each
download call its own cancellation.

## Goals

- `AspenNrtReaderManager` warms the new segments of every reader it opens (commit or checkpoint, constructor included)
  before that reader becomes current.
- A public helper does the same for applications that reopen readers themselves (`DirectoryReader.openIfChanged`, a
  `SearcherManager` with a `SearcherFactory`).
- Warming is bounded in bytes and time, and never fails or indefinitely delays a refresh.
- A mirror NRT checkpoint download is cancelled only by the directory's close, never by a mirror commit target.

## Non-goals

- Superseding a checkpoint download by a newer checkpoint. Decided: the refresh keeps blocking until its checkpoint is
  local, then shows it; the next refresh fetches only what differs. "A newer checkpoint arriving mid-download does not
  cancel it" stays true in `docs/Design.md`.
- Background (non-blocking) checkpoint downloads.
- Adaptive warming from recorded access patterns.
- On-disk or off-heap caching (Todo items 2 and 3).

## Anti-goals

- Warming that evicts the working set: the default budget is a fraction of the default block cache.
- A refresh that fails, or blocks past the time limit, because of warming. Warming errors are logged and the reader is
  shown anyway.
- Anything specific to one user project (CLAUDE.md: stay agnostic).

## Constraints

- Crash-only: nothing warming starts may need cleanup on close; loads left running when the time limit passes complete
  into the cache on their own, each bounded by `ioTimeout` as every block load is.
- Warming must not leak inputs: every input it opens is closed before it returns, including on timeout.
- Segment readers reused from the old reader are not warmed (their files are unchanged and already warm, or were
  evicted by use the warmer should not override).
- Lucene 10.x conventions for file extensions; the list is data, so a codec change is an edit to a default.

## Approaches considered

For download cancellation:

- **A. Keep the blocking refresh, give each download call its own cancellation (picked).** Fixes the problem the Todo
  describes; always makes progress; simplest. A merge-heavy publish stream may download a checkpoint that is already
  stale when it lands.
- B. Background checkpoint downloads, as the mirror does for commits, with a newer checkpoint cancelling an older one's
  pending files. Readers never wait, but a returned refresh no longer means the newest checkpoint is visible.
- C. Blocking refresh that watches for newer checkpoints while waiting and switches. Saves bandwidth only when merges
  replace segments; more machinery.

For what to warm:

- **1. By file type (picked).** For each new segment, whole files of the types first searches hit, in priority order,
  within the budget, reaching into compound files. Puts the budget where first queries go.
- 2. Whole new segments, smallest first. Simpler, but spends the budget on stored fields and postings.
- 3. Replay the old reader's observed access proportions. Adaptive, but needs tracking, and new segments have no
  history.

## The design as decided

### Per-call cancellation in `Downloader`

- `ensureLocal` gives the caller a way to cancel that call alone (e.g. returns a handle with the `Future` and a
  `cancel()`, or takes a cancellation token). Cancelling stops that call's files that have not begun; files in flight
  finish; the call then fails `Cancelled`. Other calls are unaffected.
- A file downloading for one call and requested by another is shared as today. If the call that started it is
  cancelled before the file begins, each other call waiting on it starts it itself unless that call is cancelled too,
  in which case it fails `Cancelled` (today's `recoverWith` on `Cancelled`, keyed on the waiting call's own
  cancellation rather than a global watermark).
- `LocalMirror.Target.cancel()` cancels only the calls that target made. The mirror's `close()` cancels everything
  (keep a cancel-all for close).
- The reader manager's checkpoint downloads (`AspenDirectory.ensureLocal` → `LocalMirror.ensureLocal`) are never
  cancelled but by close. `Cancelled` from close still surfaces as today (refresh keeps its reader;
  `AlreadyClosedException` as Lucene expects).

### Warming

- **When.** In `AspenNrtReaderManager`, after a reader is opened (commit or checkpoint, in `openNewest`) and before it
  is returned / becomes `current`; also in the constructor (all segments are new there). The public helper is called by
  applications between opening a reader and publishing it, the same place Lucene's `SearcherFactory.newSearcher` runs.
- **What.** For each leaf that is a `SegmentReader`, the files it uses that the previous reader's leaves did not use,
  compared by file name together with the segment's id (names are write-once within one writer; the id guards against a
  name reused after a takeover). So a segment that only gained deletes is not warmed again, and
  the budget goes to new files. Of those files, the ones whose
  extension is in the priority list, in list order across all new segments (all `.tip` first, then all `.kdi`, ...),
  smallest segment first within one type is acceptable. Default list: `tip` (terms index), `kdi` (points index), `nvd`
  (norms), `tim` (terms dictionary). (`liv` was in this list and was dropped after review: Lucene reads live docs
  onto the heap when a `SegmentReader` opens, so warming them afterwards gains nothing and costs a lookup, a
  registration and an unregistration per file in remote mode.) A file is warmed whole (`IndexInput.prefetch(0, length)`), or
  the part of it that fits in the remaining budget.
- **Compound segments.** A segment stored in a `.cfs` has its sub-files warmed through the codec's compound reader
  (`codec.compoundFormat().getCompoundReader(dir, si)`), whose inputs are slices of the `.cfs` input, so a prefetch on
  the slice loads the right range of the `.cfs`.
- **Remote inputs.** `AspenIndexInput` (and its slices) gets an internal prefetch that returns a `Future` completing
  when the blocks are loaded (built on `ChunkReader.fetch(..., onlyMissing = true)`); warming waits on all of them
  together up to the time limit.
- **Local inputs (mirror mode).** `IndexInput.prefetch` on the mmap-backed input (`madvise WILLNEED`); nothing to wait
  for. In mirror mode a file that is not local is skipped (decided: the mirror is downloading it whole, and warming it
  remotely would double the transfer and fill the block cache, which mirror mode avoids). So the mirror-mode
  constructor warms only what is already local.
- **Other directories.** The helper works on any `DirectoryReader`: inputs it cannot wait on are prefetched and not
  waited for.
- **Bounds.** A byte budget per warm call (default 64 MiB, a quarter of the default 256 MiB block cache) counted in
  file bytes asked for, whether or not their blocks are already cached (deliberate: simple, and with only new files
  warmed, little of it is cached), and a time limit (default 5 s) for the whole call: opening inputs (in remote mode a
  file-table lookup, a lease registration and a chunk-pointer read each), compound readers, and waiting for loads.
  So warming runs as a task on the directory's `ExecutionContext` and the caller waits for it up to the limit. When
  the limit passes, the reader is shown and the task carries on: it starts no new opens or loads, waits for those
  already started, then closes every input it opened. Either limit set to zero disables warming.
- **Cost accepted.** In remote mode each warmed file is opened by the warmer as well as by the segment reader, so a
  refresh registers one more read per warmed file (one Aspen transaction each, plus its unregistration on close). With
  five extensions this is a handful of transactions per new segment, judged acceptable; reusing the segment reader's
  own inputs is not possible through Lucene's API.
- **Failures.** Any exception while warming is logged (warn, with the segment) and swallowed; the reader is shown. That
  includes a gone file (`NoSuchFileException` from a reclaim race), which must not trigger the manager's skip-checkpoint
  path: the reader is already open and holds its files. `AlreadyClosedException` from the directory's close propagates
  as today's refresh does.
- **Placement in the manager.** Warming runs after the reader opens and before `track` and before it is returned,
  inside the existing failure handling so that if warming propagates (`AlreadyClosedException`) the opened reader is
  closed and a checkpoint's local hold released, as for any other failure after opening.

### Configuration and API

- `DirectoryOptions` gains, as its last parameter (source-compatible with positional callers), `prewarm: PrewarmOptions` with `maxBytes: Long = 64 MiB`, `timeout: FiniteDuration = 5.seconds`,
  `extensions: Vector[String] = Vector("tip", "kdi", "nvd", "tim")`, validated (non-negative). The manager uses
  its directory's options.
- A public helper (name and shape the builder's call, e.g. `object Prewarm { def warm(reader: DirectoryReader,
  previous: Option[DirectoryReader], options: PrewarmOptions): Unit }`) that the manager also uses. It warms the
  leaves of `reader` that are not leaves of `previous` (by identity).
- No change to the stored format.

### Docs

- `docs/Design.md`: describe warming (reader modes and caching, the manager's refresh, defaults and limits) and
  per-call cancellation (the mirror's target and the manager's downloads); remove the planned-work bullet at the end
  for this item, and fix the sentence saying a newer commit cancels the files of "the running target" so it is clear
  only that target's calls are affected.
- Remove item 1 from `Todo.txt` and renumber.

### Tests

- Downloader: cancelling one call does not fail a concurrent call, including one sharing a file the cancelled call
  started; close cancels all.
- Mirror + manager: a checkpoint download running while a newer commit cancels the mirror's target completes, and the
  refresh shows the checkpoint.
- Warming, remote mode: after a refresh to a commit and to a checkpoint, the blocks of the new segments' listed files
  are cached before the reader is returned; reused segments are not re-warmed; the byte budget is respected; a slow
  load (injected delay) makes the refresh return at about the time limit, not later; a failing load does not fail the
  refresh; compound segments are warmed; zero disables.
- Warming, mirror mode: refresh works and does not throw (prefetch is advisory; no stronger assertion needed).
- The helper on a plain `DirectoryReader.openIfChanged`.

## Left to the builder

- The exact shape of the per-call cancellation API in `Downloader` and of the waitable prefetch on `AspenIndexInput`.
- The helper's name and signature, and whether to also ship a `SearcherFactory` adapter.
- Ordering within one extension, and how a partly-fitting file is trimmed.
- Test hooks for injecting slow or failing block loads.
- Log levels beyond "warn on failure".
