package io.github.aspen_ddp.lucene.impl

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class NrtChoiceSuite extends AnyFunSuite with Matchers:
  import Shown.*

  private val none = Set.empty[(Long, Long)]

  test("with no checkpoint the newest commit is shown once"):
    NrtChoice.choose(None, 3, None, none) should be (Some(Commit(3)))
    NrtChoice.choose(Some(Commit(3)), 3, None, none) should be (None)
    NrtChoice.choose(Some(Commit(3)), 4, None, none) should be (Some(Commit(4)))

  test("a checkpoint built on the newest commit wins; a commit after it wins over it"):
    val c = Some(CheckpointMeta(1, 7, 3))
    NrtChoice.choose(None, 3, c, none) should be (Some(Checkpoint(1, 7, 3)))
    NrtChoice.choose(Some(Commit(3)), 3, c, none) should be (Some(Checkpoint(1, 7, 3)))
    NrtChoice.choose(None, 4, c, none) should be (Some(Commit(4)))
    NrtChoice.choose(Some(Checkpoint(1, 7, 3)), 4, c, none) should be (Some(Commit(4)))

  test("a checkpoint of a writer that never committed (base 0) wins over no commit (-1)"):
    NrtChoice.choose(None, -1, Some(CheckpointMeta(1, 2, 0)), none) should be (Some(Checkpoint(1, 2, 0)))

  test("a skipped checkpoint is never chosen: the newest commit is, if newer than what is shown"):
    val c = Some(CheckpointMeta(1, 7, 3))
    val skipped = Set((1L, 7L))
    NrtChoice.choose(None, 3, c, skipped) should be (Some(Commit(3)))
    NrtChoice.choose(Some(Commit(2)), 3, c, skipped) should be (Some(Commit(3)))
    NrtChoice.choose(Some(Commit(3)), 3, c, skipped) should be (None)
    // A checkpoint shown holds everything of its base commit, and more
    NrtChoice.choose(Some(Checkpoint(1, 5, 3)), 3, c, skipped) should be (None)
    NrtChoice.choose(Some(Checkpoint(1, 5, 2)), 3, c, skipped) should be (Some(Commit(3)))

  test("the checkpoint shown is kept; a newer record replaces it"):
    NrtChoice.choose(Some(Checkpoint(1, 7, 3)), 3, Some(CheckpointMeta(1, 7, 3)), none) should be (None)
    NrtChoice.choose(Some(Checkpoint(1, 7, 3)), 3, Some(CheckpointMeta(2, 1, 3)), none) should be (Some(Checkpoint(2, 1, 3)))
    NrtChoice.choose(Some(Checkpoint(1, 7, 3)), 3, Some(CheckpointMeta(1, 8, 3)), none) should be (Some(Checkpoint(1, 8, 3)))
    // Checkpoints are ordered by (epoch, version): an older record never replaces a newer one
    NrtChoice.choose(Some(Checkpoint(2, 1, 3)), 3, Some(CheckpointMeta(1, 9, 3)), none) should be (None)

  test("with neither commit nor checkpoint nothing is shown"):
    NrtChoice.choose(None, -1, None, none) should be (None)

  test("a checkpoint built on a commit older than the one shown never wins, even if the listing is stale"):
    // An unsettled listing may briefly report an older newest commit; the reader must not move backwards
    NrtChoice.choose(Some(Commit(7)), 6, Some(CheckpointMeta(1, 2, 6)), none) should be (None)
    NrtChoice.choose(Some(Commit(7)), 7, Some(CheckpointMeta(1, 2, 7)), none) should be (Some(Checkpoint(1, 2, 7)))
