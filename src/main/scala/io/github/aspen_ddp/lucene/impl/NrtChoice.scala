package io.github.aspen_ddp.lucene.impl

/** The source of a reader the NRT reader manager shows: a commit, or a checkpoint built on commit `baseGeneration` */
enum Shown:
  case Commit(generation: Long)
  case Checkpoint(epoch: Long, version: Long, baseGeneration: Long)

/** What the choice needs of a checkpoint record */
final case class CheckpointMeta(epoch: Long, version: Long, baseGeneration: Long)

object NrtChoice:
  /** What to show next, or `None` to keep the current reader. `newestCommit` is -1 if there is no commit.
    *
    * The checkpoint wins iff its base is at least the newest commit and at least a commit shown (an unsettled listing
    * can briefly report an older newest commit, which must not move the reader backwards), it is not `skipped` (by
    * `(epoch, version)`), and it is newer than a checkpoint shown (checkpoints are ordered by `(epoch, version)`).
    * Otherwise the newest commit wins if it is newer than what is shown: than a commit shown, or than the base of a
    * checkpoint shown, which holds everything its base commit holds
    */
  def choose(shown: Option[Shown], newestCommit: Long, checkpoint: Option[CheckpointMeta],
             skipped: Set[(Long, Long)]): Option[Shown] =
    checkpoint.filter(c => c.baseGeneration >= newestCommit && !skipped.contains((c.epoch, c.version))) match
      case Some(c) =>
        shown match
          case Some(Shown.Checkpoint(e, v, _)) if !Ordering[(Long, Long)].lt((e, v), (c.epoch, c.version)) => None
          case Some(Shown.Commit(g)) if c.baseGeneration < g => None
          case _ => Some(Shown.Checkpoint(c.epoch, c.version, c.baseGeneration))
      case None =>
        val newer = shown match
          case None => newestCommit >= 0
          case Some(Shown.Commit(g)) => newestCommit > g
          case Some(Shown.Checkpoint(_, _, base)) => newestCommit > base
        if newer then Some(Shown.Commit(newestCommit)) else None
