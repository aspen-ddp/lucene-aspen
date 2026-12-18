## Project Overview

lucene-aspen is a library that stores Apache Lucene indexes in Aspen, written in Scala 3. Applications use it by
constructing an `AspenDirectory` where they would construct an `FSDirectory`. `docs/Design.md` describes the design as
implemented: the storage model, commits and the writer fence, deletion and reader leases, the reader modes, key
trade-offs, the workloads it suits and those it does not. The dated specs in `docs/superpowers/specs/` record how each
part was decided.

**Keep `docs/Design.md` current.** Every important design decision, and every change that affects what it describes
(the stored format, commit and fencing behaviour, deletion and lease rules, reader modes and caching, limits and
defaults, trade-offs, suitable and unsuitable workloads, operational requirements), updates `docs/Design.md` in the same
change. A part that is designed but not yet built is marked as planned there; mark it implemented when it lands.

**Stay agnostic of users.** This library knows nothing of the projects that use it: no code, docs or Todo items
specific to one (OpenSearch's lives in `../lucene-aspen-opensearch`, which consumes this library through
`sbt publishLocal`). When a user project needs something from this library, add it here as a general library feature,
with its own tests and `docs/Design.md` update, when that project needs it; then rerun `sbt publishLocal`.

## Aspen
- Aspen is a library here: `sbt publishLocal` in an Aspen checkout (normally `../aspen`) publishes its classes and its test
  fixtures. **Rerun it after every Aspen change**, or this repository keeps building against the old jars
- This is an ordinary user of Aspen, with no special access to its internals. If something needed is `private[aspen]`, it
  has to become public API in Aspen (adding it is in scope for this project); after such a change, run `sbt test` in
  AmoebaFS, amoebadisk and amoebagraph as Aspen's rules require. amoebagraph is under active development: test it
  from a separate, clean branch (a git worktree of its main line), never its working checkout. Do not put code in a package under
  `io.github.aspen_ddp.aspen`
- Aspen's invariants apply to every transaction. Read its root `CLAUDE.md` first (the pin rule, one update per object per
  transaction, storing the pointer of every object allocated), then its `client/CLAUDE.md` and `client/tkvl/CLAUDE.md`
- The writer fence follows amoebadisk (`../amoebadisk`, `Fence.scala`, `OwnerLease.scala`, `BlockCommitter.scala`)
- Shared libraries (scaffeine, scribe, os-lib) come with Aspen, in its versions. `build.sbt` lists only what Aspen does not
  use

## Lucene
- Targets Lucene 10.x; a checkout of the latest is at `../lucene` for reference (`lucene/core/.../store` for the
  `Directory` contract, `lucene/test-framework` for `BaseDirectoryTestCase`)
- The `Directory` contract is defined by its javadoc and by `BaseDirectoryTestCase`; both must hold
- Builds against Lucene 10.6.1 and runs on 10.5 and later: use no API newer than 10.5 without a fallback, and run
  `sbt -Dlucene.test.version=10.5.2 test` as well as `sbt test` after a change that touches Lucene APIs
  (`docs/Design.md`, "Operational requirements")

## Building and Testing
- `sbt test`, or `sbt 'testOnly *TestName -- -z "test substring"'` for one test
- `sbt conformance/test` runs Lucene's `BaseDirectoryTestCase` against `AspenDirectory` (subproject `conformance/`, a
  JUnit suite run by Lucene's randomizedtesting in a forked JVM). `sbt test` does not include it
- Tests run a whole Aspen system in memory with Aspen's fixtures (`IntegrationTestSuite`, `TestNetwork`), which come from
  its test jar

## Development Rules
- Prefer Scala 3 "quiet mode" syntax. Braces should still be used when they clearly enhance readability
- Prefer indented if/then/else syntax. Avoid single lines e.g. "if a == 1 then value" unless it enhances readability
- Use Scaffeine for caching and os-lib for local filesystem work
- Crash-only: there is no clean shutdown process. Anything released on close must also expire on its own
- Persisted formats are in the library's own `.proto`, which must not import Aspen's `codec.proto`. Aspen values in them
  are bytes in the encodings Aspen defines. Formats carry a version number
- Every Aspen transaction updates each object at most once, contains a pin, and stores the pointer of every object it
  allocates. Every writer transaction that changes metadata takes the shared revision lock on the fence
