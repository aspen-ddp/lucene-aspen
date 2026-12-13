# On-disk block cache tier for remote mode: design

Item 1 of `Todo.txt`. Status: implemented; docs/Design.md describes what was built.

## Intent

In remote mode every block that is not in the in-memory `BlockCache` (256 MiB per JVM by default) is an Aspen range
read: a network round trip and an IDA decode. A working set larger than memory but smaller than local disk is read
from Aspen again on every miss. This change adds a second cache tier on local disk, below the in-memory one and bounded
by size, so such a working set stays local. It sits between today's remote mode (nothing on disk) and mirror mode (the
whole index on disk), and is the library's counterpart of a search engine's "warm tier": remote data cached on local
disk. The disk tier survives restarts, so a restarted remote reader starts with what it had cached.

## Goals

- An opt-in on-disk tier of the block cache, under a configured path, bounded by a configured size, evicting by size.
- Blocks loaded from Aspen (reads, read-ahead, `prefetch`, warming) are written to the disk tier; a memory miss that the
  disk tier holds is served from disk, not Aspen, and the block is put in the memory tier.
- The tier survives process restarts and crashes, and is usable at once after a restart.
- A block read from disk is never wrong bytes, whatever crash or power loss preceded it.
- A disk failure (full disk, I/O error, corrupt file) never fails a read: it falls back to Aspen.

## Non-goals

- **A size limit or partial local copy for mirror mode.** Decided: mirror mode stays "the whole index or nothing".
  A Lucene reader keeps every file of its segments open for its life and the mirror cannot evict an mmapped file, so a
  size-limited mirror could only choose, per file, at open time, whether to read it locally, and would read the rest
  remotely through this tier. That is close to remote mode with a large disk tier, and would be a third set of read
  behaviour to build and test. Where local disk cannot hold the index, use remote mode with a disk tier. This
  was chosen for simplicity of implementation and most benefit for the work; it does not preclude a hybrid mode
  (local files for the highest-priority files, the rest remote through this tier), which could be added later on top
  of this tier should the need arise.
- Off-heap memory tier (Todo item 2).
- Writing outputs' bytes into the disk tier (write-through of files being written). Only blocks read are cached.
- Removing the blocks of deleted index files eagerly. They are never asked for again and size eviction removes them.
- Durability of cached blocks: a block lost in a crash is simply loaded again.
- Platforms other than Linux (as for mirror mode).

## Anti-goals

- A disk tier that slows the read path: no fsync per block, disk writes off the caller's thread, the caller never
  waits for a disk write.
- A cache that can return wrong bytes after a crash, power loss, a truncated or zero-filled file, or a file from
  another block.
- A read that fails because of the disk tier.
- Anything specific to one user project (CLAUDE.md: stay agnostic).

## Constraints

- Crash-only: no clean shutdown. A crash at any point leaves the tier usable at the next open; temporary files left
  behind are deleted then.
- os-lib for local filesystem work (java.nio only where os-lib has no equivalent: file locks), Scaffeine for the index.
- Persisted formats are in the library's own `.proto`, versioned (CLAUDE.md).
- The memory tier's behaviour is unchanged when no disk tier is configured.
- One process (and one tier instance in a JVM) per disk-tier path at a time.

## Approaches considered

Storage layout of the tier:

- **A. One file per block (picked).** Each block is its own file named by its key, spread over subdirectories. An
  in-memory Scaffeine index weighted by size decides eviction, which deletes the file. At open the index is rebuilt by
  listing the directory, in the background. Simplest, uses os-lib throughout, evicts per block, so a large `.tim`
  keeps only its hot parts. Cost: file count (100 GiB of 64 KiB blocks is about 1.6 million files: fine on ext4/XFS,
  some seconds to list at open).
- B. One sparse local file per Aspen file, blocks written at their offsets, with a sidecar of present blocks and their
  checksums. Far fewer files, but eviction is per Aspen file (Java cannot punch holes), which defeats a warm tier that
  should keep only the hot parts of large files.
- C. Slab files: large preallocated files cut into slots, with a journal mapping keys to slots. Fewest files and fastest
  I/O, but much the most complex: the journal must stay consistent across crashes, and slots waste space on short last
  blocks and mixed block sizes.

Crash safety of a block file:

- **Temp file, rename, no fsync; a header with the block's key and a CRC32C checksum, verified on every read
  (picked).** A cache needs a block never to be wrong, not to survive. A rename without fsync can leave, after a power
  loss, a zero-length or garbage file under the final name; the header check catches it, and the file is deleted and
  the block loaded from Aspen. Costs nothing at write time.
- Aspen's `server.DurableFiles.write` (temp, fsync, rename, fsync of the directory): right for files that must not be
  lost, but two fsyncs per 64 KiB block put disk-flush latency on every fill; its temp name is fixed per target, so
  concurrent writers of one name collide. Aspen's `common.util.atomicWrite` takes only `String` content and gives no
  protection after a power loss. Neither is used.

## Design

### Configuration

- New `DiskCacheOptions(path: os.Path, maxBytes: Long)` (public, in package `io.github.aspen_ddp.lucene`), validated:
  `maxBytes > 0`.
- The disk tier belongs to a `BlockCache`, not to a directory: `BlockCache(maxBytes: Long, disk: Option[DiskCacheOptions]
  = None)`. An application that wants a disk tier constructs one `BlockCache` with it (normally one per JVM) and passes
  it in `DirectoryOptions.blockCache` to every directory, as it would pass any non-default cache today.
  `BlockCache.shared` stays memory-only. No new `DirectoryOptions` field.
- Builder's call: whether the disk tier is a separate public class (`DiskBlockCache`) that `BlockCache` takes, or
  internal and built from `DiskCacheOptions`. Prefer whichever keeps `BlockCache`'s public surface smallest.
- Mirror mode's remote fallback inputs read through `options.blockCache` already, so a disk tier configured there
  applies to them too; nothing mirror-specific is added.

### Lookup and fill

For a key, `BlockCache.get(key, load)`:

1. Memory hit (cached or loading): as today.
2. Memory miss: the memory tier's load function first asks the disk tier. If the disk index has the key, the block is
   read from disk on the disk-tier pool (below) and verified; on success that is the block (and it is now in the memory
   tier, as any loaded block is). A disk-tier hit counts as a memory miss and a disk hit.
3. Disk miss, or a disk read that fails or fails verification (the file is deleted and its index entry removed): `load`
   is evaluated (Aspen), as today. Once it succeeds, the block is handed to the disk tier to write, asynchronously; the
   caller's future completes with the Aspen bytes without waiting for the write.

A memory hit also touches the key's entry in the disk index (an in-memory `getIfPresent`, no disk access), so a block
kept hot in memory does not age out of the disk tier and is still there after a restart (my call).

Concurrent misses of one key still share one load (Caffeine's async cache), so they share one disk read or one Aspen
read. Failed loads are still removed before any caller sees them.

`ChunkReader` batches the blocks of one chunk that miss into one `readRanges`. With a disk tier, "missing" must mean
"in neither tier": a block on disk is read from disk, never fetched from Aspen in a batch. `prefetch` (and so warming
and read-ahead) of a block that is on disk but not in memory reads it from disk into memory; of a block in memory does
nothing. So `BlockCache` gives `ChunkReader` two predicates: in memory (or loading), and on disk. Builder's call: the
exact API, as long as the batch covers only blocks in neither tier, and a disk-resident block in a batch range is served
by the disk tier.

### Layout on disk

Under `path`:

- `manifest`: a `DiskCacheManifest` (`format_version`), written at first open (temp, fsync, rename, fsync of the
  directory, as the mirror's manifest is). An unknown version fails open with an `IOException` naming the path; the
  library never deletes a directory it does not recognise. Builder's call: whether a non-empty directory with no
  manifest is refused or adopted; refusing is safer against a mistyped path.
- `cache.lock`: held with `FileChannel.tryLock` while the tier is open, dropped by the OS when the process dies. A
  JVM-wide registry keyed on the real path rejects a second tier on the same path before it opens the lock file (as
  `LocalStore` does, for the same reason: closing any channel on the file would drop the holder's lock). A path in use
  fails with a new `DiskCacheInUse` exception.
- `blocks/<xx>/<fileId>.<chunk>.<offset>.<length>`: one file per block, `<xx>` the first two hex digits of the file
  id (256 subdirectories). Temporary files are `<same>.<random>.tmp` in the same subdirectory.

Each block file is a header followed by the block's bytes. The header is a `DiskBlockHeader` message in
`lucene_aspen.proto`, length-prefixed (builder's call: varint or fixed prefix): `format_version`, the key (file id as
16 bytes, chunk, offset, length), and the CRC32C of the data. A read is valid only if the header parses, its version is
known, its key equals the key asked for, the data's length equals the key's length and the file has nothing past it,
and the CRC32C matches. Anything else: the file is deleted and treated as a miss.

### Writing a block

On the disk-tier pool: if the key is already in the index, nothing. Else write header and data to a fresh temp file
(os-lib), rename it atomically to the block's name, then add the key to the index with its weight. No fsync. A write
that fails (disk full, I/O error) deletes its temp file, adds nothing, and is logged at warn, rate-limited (builder's
call: at most one warn per interval, with a count). Writes are best effort: when the pool's queue is long, a write may
be dropped rather than queued without bound (builder's call: a bounded queue, dropping the newest).

### The index and eviction

- A Scaffeine cache `BlockKey -> weight` with `maximumWeight(maxBytes)`, the weight being the block file's size on
  disk (header plus data). Filesystem allocation overhead is not counted; `Design.md` says so.
- On eviction by size (not on explicit removal or replacement) a removal listener deletes the file, on the disk-tier
  pool. A delete that finds the file gone is fine; a failed delete is logged.
- Races must never yield wrong bytes or lose the index's bound for long. The rules the builder must keep: an entry is
  added only after its file is in place; a reader that finds the file gone (evicted meanwhile) treats it as a miss; an
  eviction's delete must not delete a newer file of the same key written after it (builder's call how: e.g. the
  listener deletes only if the index has no entry for the key when it runs, under a per-key lock or a striped lock
  shared with writes).

### Open and restart

`BlockCache` construction with a disk tier opens it: creates `path` and `blocks/` if absent, takes the lock, checks or
writes the manifest, and starts a background scan; construction does not wait for the scan.

The scan lists `blocks/*/`: deletes `.tmp` files and files whose names do not parse as block keys, and adds every block
file to the index with its size as weight (adding beyond `maxBytes` evicts, as usual; Caffeine's choice of victim at
that point is arbitrary, which is acceptable). It does not read or verify files: verification happens on read.

While the scan runs, a lookup of a key not yet in the index checks whether the block's file exists (one `stat`), and if
so reads it and, if valid, adds it to the index. Once the scan completes, the index alone is consulted. Builder's call:
the exact hand-off, as long as a block the scan has not reached yet is still served from disk and nothing is counted
twice in the index.

Close: the `BlockCache` gains `close()` that stops the disk tier's background work and releases the lock (and registry
entry). Crash-only: nothing depends on it; a process that dies releases the OS lock, and the next open's scan removes
temp files. Directories do not close the cache they were given (it is shared). After `close()` the
`BlockCache` keeps working as a memory-only cache: lookups skip the disk tier, writes queued or offered later are
dropped, and no call fails because of the close (my call: a shared cache closed early must not break readers).

### Threads

Disk reads, writes and deletes run on a pool of daemon threads owned by the tier, named `lucene-aspen-disk-cache-N`,
never on the caller's thread or on Aspen's callback threads. Builder's call: pool size (a small fixed number, e.g. 4)
and the scan's thread.

### Statistics

`BlockCache.stats` gains disk hits and disk misses (lookups that reached the disk tier and found, or did not find, a
valid block), and the bytes currently in the disk index. Existing `hits`/`misses` keep their meaning (memory tier).

### Failure summary

| Event | Effect |
|---|---|
| Disk read fails, file missing, or verification fails | File deleted (if present), entry removed, block loaded from Aspen |
| Disk write fails (full, I/O error) | Temp deleted, logged (rate-limited), block not cached on disk |
| Write queue full | Write dropped |
| Eviction delete fails | Logged; the file stays unindexed until the next open's scan reindexes it |
| Crash or power loss | Next open: temps deleted, other files indexed; any bad one is caught on read |
| Unknown manifest version, path in use | Opening the `BlockCache` fails (`IOException`, `DiskCacheInUse`) |

## Testing

- Unit suite for the disk tier: write and read back; restart reuses blocks (a new `BlockCache` on the same path serves
  them without Aspen loads); eviction by size deletes files and keeps the total under `maxBytes`; corrupted, truncated,
  zero-filled, wrong-key and leftover temp files are caught (deleted, reloaded) and never returned; a failing write
  (e.g. a read-only or full directory, or an injected failure) never fails a read; second open on the same path fails
  `DiskCacheInUse`, in the same JVM and through a symlink; unknown manifest version fails; lookups during the scan are
  served from disk.
- `ChunkReader`/input level: a read whose blocks are partly in memory, partly on disk and partly in neither fetches only
  the last from Aspen (count Aspen reads); `prefetch` promotes disk blocks into memory without Aspen reads.
- Conformance: a third `BaseDirectoryTestCase` subclass, remote mode with a disk tier (small memory tier so the disk
  tier is exercised), passing with the same two skips as today.
- An end-to-end scenario: a remote reader searching an index larger than its memory tier, restarted on the same disk
  path, finds its blocks on disk (disk hits, few Aspen reads after restart).

## Documentation

- `docs/Design.md`: the disk tier in Reading (remote mode), Key trade-offs, Ideal use cases and "Where it is not
  appropriate" (remove "mirror mode has no size limit or partial cache" as a gap to fill, and point to remote mode with
  a disk tier for hosts without disk for the index), Operational requirements (local disk for the tier, one process per
  path, Linux, the operator removes a tier's directory no longer used), Open work.
- `Todo.txt`: item 1 removed when it lands; the mirror size limit recorded as decided against (Non-goals above).

## Calls made in writing this up

Not discussed explicitly, settled here: the disk tier belongs to a `BlockCache` passed in `DirectoryOptions.blockCache`,
with `BlockCache.shared` memory-only; an unknown manifest version fails rather than wipes; a write queue that drops when
full; memory hits touch the disk index's recency; disk access (the scan-time `stat` included) only on the tier's pool;
a closed `BlockCache` degrades to memory-only.

## Left to the builder

The calls marked "builder's call" above: the disk tier's public surface, the `ChunkReader` predicates' API, the header's
length prefix, refusing or adopting a manifest-less directory, the write queue bound and log rate limit, the eviction
race mechanism, the scan hand-off, pool sizes.
