package com.sageserpent.plutonium

import com.sageserpent.americium.Trials
import com.sageserpent.americium.Trials.api
import com.sageserpent.americium.junit5.{DynamicTests, Syntax}
import com.sageserpent.plutonium.utilities.ExpectyFlavouredAssert.{
  assert,
  withClue
}
import com.sageserpent.plutonium.utilities.{Finite, PositiveInfinity, Unbounded}
import org.junit.jupiter.api.TestFactory

import java.time.Instant
import scala.util.Using

object ExperimentalWorldBehaviours {
  sealed trait ForkPlan
  case object DirectFork extends ForkPlan
  case class IntermediateFork(
      whenOffsetSeconds: Long,
      asOfOffsetSeconds: Long
  ) extends ForkPlan

  case class ChunkedHistory(
      recordingsGroupedById: Seq[WorldBehavioursSupport.RecordingsForAnId],
      chunks: Vector[Vector[((Unbounded[Instant], Event), Int)]]
  ) {
    def allEventIds: Vector[Int] = chunks.flatMap(_.map(_._2))

    def annulmentsGalore: List[Vector[(Option[(Unbounded[Instant], Event)], Int)]] =
      List(allEventIds.map(None -> _))
  }

  case class ReflectScopeTestCase(
      history: ChunkedHistory,
      asOfs: List[Instant],
      forkAsOf: Instant,
      forkWhen: Unbounded[Instant],
      forkPlan: ForkPlan
  )

  case class ContainedQueryTestCase(
      history: ChunkedHistory,
      asOfs: List[Instant],
      forkAsOf: Instant,
      forkWhen: Unbounded[Instant],
      queryAsOfNoLaterThanFork: Instant,
      queryWhen: Unbounded[Instant],
      forkPlan: ForkPlan
  )

  case class BaseWorldRevisedTestCase(
      baseHistory: ChunkedHistory,
      followingHistory: ChunkedHistory,
      baseAsOfs: List[Instant],
      annulmentAsOfs: List[Instant],
      rewritingAsOfs: List[Instant],
      forkAsOf: Instant,
      forkWhen: Unbounded[Instant],
      queryAsOf: Instant,
      queryWhen: Unbounded[Instant],
      forkPlan: ForkPlan
  )

  case class BeyondForkWhenTestCase(
      history: ChunkedHistory,
      asOfs: List[Instant],
      forkAsOf: Instant,
      forkWhen: Unbounded[Instant],
      queryAsOfNoLaterThanFork: Instant,
      queryWhenAfterFork: Unbounded[Instant],
      forkPlan: ForkPlan
  )

  case class IndependentWorldTestCase(
      baseHistory: ChunkedHistory,
      followingHistory: ChunkedHistory,
      baseAsOfs: List[Instant],
      annulmentAsOfs: List[Instant],
      rewritingAsOfs: List[Instant],
      forkAsOf: Instant,
      forkWhen: Unbounded[Instant],
      queryWhen: Unbounded[Instant],
      forkPlan: ForkPlan
  )

  case class ExperimentalWorldRevisedTestCase(
      history: ChunkedHistory,
      baseAsOfs: List[Instant],
      annulmentAsOfs: List[Instant],
      forkAsOf: Instant,
      forkWhen: Unbounded[Instant],
      queryWhen: Unbounded[Instant],
      forkPlan: ForkPlan
  )

  private def safePlusSeconds(instant: Instant, offsetSeconds: Long): Instant = {
    val maxAllowedOffset = Instant.MAX.getEpochSecond - instant.getEpochSecond
    instant.plusSeconds(offsetSeconds min maxAllowedOffset)
  }
}

trait ExperimentalWorldBehaviours extends WorldBehavioursSupport {
  this: WorldResource =>

  import ExperimentalWorldBehaviours._

  private val forkPlanTrials: Trials[ForkPlan] = api.alternate(
    api.only(DirectFork),
    for {
      whenOffsetSeconds <- api.longs(0L, 999999L)
      asOfOffsetSeconds <- api.longs(0L, 999999L)
    } yield IntermediateFork(whenOffsetSeconds, asOfOffsetSeconds)
  )

  private val chunkedHistoryTrials: Trials[ChunkedHistory] = for {
    recordingsGroupedById <- recordingsGroupedByIdTrials(
      forbidAnnihilations = false
    )
    shuffled <- shuffleRecordingsPreservingRelativeOrderOfEventsAtTheSameWhen(
      recordingsGroupedById
    )
    chunks <- api
      .splitsIntoNonEmptyPieces(shuffled.zipWithIndex)
      .map(_.map(_.toVector).toVector)
  } yield ChunkedHistory(recordingsGroupedById, chunks)

  private def asOfOrBoundaryTrials(asOfs: Seq[Instant]): Trials[Instant] =
    if (asOfs.isEmpty) instantTrials
    else
      api.alternateWithWeights(
        1 -> api.choose(asOfs),
        3 -> instantTrials
      )

  private def orderedAsOfPairTrials(
      asOfs: Seq[Instant]
  ): Trials[(Instant, Instant)] =
    for {
      a <- asOfOrBoundaryTrials(asOfs)
      b <- asOfOrBoundaryTrials(asOfs)
    } yield if (a.isBefore(b)) a -> b else b -> a

  private val orderedUnboundedPairTrials
      : Trials[(Unbounded[Instant], Unbounded[Instant])] =
    for {
      a <- unboundedInstantTrials
      b <- unboundedInstantTrials
    } yield if (a <= b) a -> b else b -> a

  private val strictlyOrderedUnboundedPairTrials
      : Trials[(Unbounded[Instant], Unbounded[Instant])] =
    for {
      a <- unboundedInstantTrials
      b <- unboundedInstantTrials
      if a != b
    } yield if (a < b) a -> b else b -> a

  private def scopeAndExperimentalWorldFor(
      baseWorld: World,
      forkWhen: Unbounded[Instant],
      forkAsOf: Instant,
      forkPlan: ForkPlan
  )(implicit manager: Using.Manager): (Scope, World) =
    forkPlan match {
      case DirectFork =>
        val scopeToDefineFork = baseWorld.scopeFor(forkWhen, forkAsOf)
        scopeToDefineFork -> manager(
          baseWorld.forkExperimentalWorld(scopeToDefineFork)
        )

      case IntermediateFork(whenOffsetSeconds, asOfOffsetSeconds) =>
        val intermediateWhen = forkWhen match {
          case Finite(when) =>
            Finite(safePlusSeconds(when, whenOffsetSeconds))
          case unbounded => unbounded
        }
        val scopeToDefineIntermediateFork = baseWorld.scopeFor(
          intermediateWhen,
          safePlusSeconds(forkAsOf, asOfOffsetSeconds)
        )
        val intermediateExperimentalWorld = manager(
          baseWorld.forkExperimentalWorld(scopeToDefineIntermediateFork)
        )
        val scopeToDefineFork =
          intermediateExperimentalWorld.scopeFor(forkWhen, forkAsOf)
        val experimentalWorld = manager(
          intermediateExperimentalWorld
            .forkExperimentalWorld(scopeToDefineFork)
        )
        scopeToDefineFork -> experimentalWorld
    }

  private def verifyRecordingsAtScope(
      recordingsGroupedById: Seq[WorldBehavioursSupport.RecordingsForAnId],
      scope: Scope,
      queryWhen: Unbounded[Instant]
  ): Unit = {
    for (
      RecordingsNoLaterThan(
        historyId,
        historiesFrom,
        pertinentRecordings,
        _,
        _
      ) <- recordingsGroupedById.flatMap(_.thePartNoLaterThan(queryWhen))
    ) {
      val histories = historiesFrom(scope)
      withClue(s"For existing id: $historyId at queryWhen: $queryWhen") {
        assert(histories.size == 1)
        assert(histories.head.datums == pertinentRecordings.map(_._1))
      }
    }

    for (
      NonExistentRecordings(historyId, historiesFrom, _) <-
        recordingsGroupedById.flatMap(_.doesNotExistAt(queryWhen))
    ) {
      withClue(s"For non-existent id: $historyId at queryWhen: $queryWhen") {
        assert(historiesFrom(scope).isEmpty)
      }
    }
  }

  private def verifyContainedScopeQuery(
      testCase: ContainedQueryTestCase
  ): Unit = {
    val ContainedQueryTestCase(
      history,
      asOfs,
      forkAsOf,
      forkWhen,
      queryAsOfNoLaterThanFork,
      queryWhen,
      forkPlan
    ) = testCase

    Using.resource(makeWorld()) { baseWorld =>
      Using.Manager { implicit manager =>
        recordEventsInWorld(liftRecordings(history.chunks), asOfs, baseWorld)

        val (_, experimentalWorld) = scopeAndExperimentalWorldFor(
          baseWorld,
          forkWhen,
          forkAsOf,
          forkPlan
        )

        val scopeFromBaseWorld =
          baseWorld.scopeFor(queryWhen, queryAsOfNoLaterThanFork)
        val scopeFromExperimentalWorld =
          experimentalWorld.scopeFor(queryWhen, queryAsOfNoLaterThanFork)

        val baseWorldHistory =
          historyFrom(baseWorld, history.recordingsGroupedById)(
            scopeFromBaseWorld
          )
        val experimentalWorldHistory =
          historyFrom(experimentalWorld, history.recordingsGroupedById)(
            scopeFromExperimentalWorld
          )

        assert(baseWorldHistory == experimentalWorldHistory)
      }.get
    }
  }

  @TestFactory
  def anExperimentalWorldShouldReflectTheScopeUsedToDefineIt(): DynamicTests = {
    val testCaseTrials: Trials[ReflectScopeTestCase] = for {
      history  <- chunkedHistoryTrials
      asOfs    <- instantTrials.listsOfSize(history.chunks.length).map(_.sorted)
      forkAsOf <- asOfOrBoundaryTrials(asOfs)
      forkWhen <- unboundedInstantTrials
      forkPlan <- forkPlanTrials
    } yield ReflectScopeTestCase(history, asOfs, forkAsOf, forkWhen, forkPlan)

    testCaseTrials.withLimit(100).dynamicTests {
      case ReflectScopeTestCase(history, asOfs, forkAsOf, forkWhen, forkPlan) =>
        Using.resource(makeWorld()) { baseWorld =>
          Using.Manager { implicit manager =>
            recordEventsInWorld(
              liftRecordings(history.chunks),
              asOfs,
              baseWorld
            )

            val (scopeToDefineFork, experimentalWorld) =
              scopeAndExperimentalWorldFor(
                baseWorld,
                forkWhen,
                forkAsOf,
                forkPlan
              )

            val filteredRevisionsFromBaseWorld =
              baseWorld.revisionAsOfs.takeWhile(revisionAsOf =>
                !forkAsOf.isBefore(revisionAsOf)
              )

            assert(
              scopeToDefineFork.nextRevision == experimentalWorld.nextRevision
            )
            assert(
              filteredRevisionsFromBaseWorld.toList == experimentalWorld.revisionAsOfs.toList
            )
          }.get
        }
    }
  }

  @TestFactory
  def anExperimentalWorldShouldMatchBaseWorldForQueriesWithinDefiningScope()
      : DynamicTests = {
    val testCaseTrials: Trials[ContainedQueryTestCase] = for {
      history <- chunkedHistoryTrials
      asOfs   <- instantTrials.listsOfSize(history.chunks.length).map(_.sorted)
      (queryAsOfNoLaterThanFork, forkAsOf) <- orderedAsOfPairTrials(asOfs)
      (queryWhenNoLaterThanFork, forkWhen) <- orderedUnboundedPairTrials
      forkPlan                             <- forkPlanTrials
    } yield ContainedQueryTestCase(
      history,
      asOfs,
      forkAsOf,
      forkWhen,
      queryAsOfNoLaterThanFork,
      queryWhenNoLaterThanFork,
      forkPlan
    )

    testCaseTrials.withLimit(100).dynamicTests(verifyContainedScopeQuery)
  }

  @TestFactory
  def anExperimentalWorldShouldMatchBaseWorldWhenDefiningScopeWhenIsPositiveInfinity()
      : DynamicTests = {
    val testCaseTrials: Trials[ContainedQueryTestCase] = for {
      history <- chunkedHistoryTrials
      asOfs   <- instantTrials.listsOfSize(history.chunks.length).map(_.sorted)
      (queryAsOfNoLaterThanFork, forkAsOf) <- orderedAsOfPairTrials(asOfs)
      queryWhen                            <- unboundedInstantTrials
      forkPlan                             <- forkPlanTrials
    } yield ContainedQueryTestCase(
      history,
      asOfs,
      forkAsOf,
      PositiveInfinity,
      queryAsOfNoLaterThanFork,
      queryWhen,
      forkPlan
    )

    testCaseTrials.withLimit(100).dynamicTests(verifyContainedScopeQuery)
  }

  @TestFactory
  def anExperimentalWorldShouldBeUnaffectedBySubsequentRevisionsOfItsBaseWorld()
      : DynamicTests = {
    val testCaseTrials: Trials[BaseWorldRevisedTestCase] = for {
      baseHistory      <- chunkedHistoryTrials
      followingHistory <- chunkedHistoryTrials
      baseLength      = baseHistory.chunks.length
      annulmentLength = baseHistory.annulmentsGalore.length
      rewritingLength = followingHistory.chunks.length
      allAsOfs <- instantTrials
        .listsOfSize(baseLength + annulmentLength + rewritingLength)
        .map(_.sorted)
      (baseAsOfs, afterBaseAsOfs)      = allAsOfs.splitAt(baseLength)
      (annulmentAsOfs, rewritingAsOfs) = afterBaseAsOfs.splitAt(annulmentLength)
      forkAsOf  <- asOfOrBoundaryTrials(allAsOfs)
      forkWhen  <- unboundedInstantTrials
      queryAsOf <- asOfOrBoundaryTrials(allAsOfs)
      queryWhen <- unboundedInstantTrials
      forkPlan  <- forkPlanTrials
    } yield BaseWorldRevisedTestCase(
      baseHistory,
      followingHistory,
      baseAsOfs,
      annulmentAsOfs,
      rewritingAsOfs,
      forkAsOf,
      forkWhen,
      queryAsOf,
      queryWhen,
      forkPlan
    )

    testCaseTrials.withLimit(100).dynamicTests {
      case BaseWorldRevisedTestCase(
            baseHistory,
            followingHistory,
            baseAsOfs,
            annulmentAsOfs,
            rewritingAsOfs,
            forkAsOf,
            forkWhen,
            queryAsOf,
            queryWhen,
            forkPlan
          ) =>
        Using.resource(makeWorld()) { baseWorld =>
          Using.Manager { implicit manager =>
            recordEventsInWorld(
              liftRecordings(baseHistory.chunks),
              baseAsOfs,
              baseWorld
            )

            val (_, experimentalWorld) = scopeAndExperimentalWorldFor(
              baseWorld,
              forkWhen,
              forkAsOf,
              forkPlan
            )

            val historyBeforeBaseWorldRevised =
              historyFrom(experimentalWorld, baseHistory.recordingsGroupedById)(
                experimentalWorld.scopeFor(queryWhen, queryAsOf)
              )

            // Even if the first following `asOf` coincides with the last
            // original `asOf`, the experimental world must remain unperturbed.
            recordEventsInWorld(
              baseHistory.annulmentsGalore,
              annulmentAsOfs,
              baseWorld
            )
            recordEventsInWorld(
              liftRecordings(followingHistory.chunks),
              rewritingAsOfs,
              baseWorld
            )

            val historyAfterBaseWorldRevised =
              historyFrom(experimentalWorld, baseHistory.recordingsGroupedById)(
                experimentalWorld.scopeFor(queryWhen, queryAsOf)
              )

            assert(
              historyBeforeBaseWorldRevised == historyAfterBaseWorldRevised
            )
          }.get
        }
    }
  }

  @TestFactory
  def anExperimentalWorldShouldNotYieldFurtherHistoryBeyondDefiningScopeWhen()
      : DynamicTests = {
    val testCaseTrials: Trials[BeyondForkWhenTestCase] = for {
      history <- chunkedHistoryTrials
      asOfs   <- instantTrials.listsOfSize(history.chunks.length).map(_.sorted)
      (queryAsOfNoLaterThanFork, forkAsOf) <- orderedAsOfPairTrials(asOfs)
      (forkWhen, queryWhenAfterFork)       <- strictlyOrderedUnboundedPairTrials
      forkPlan                             <- forkPlanTrials
    } yield BeyondForkWhenTestCase(
      history,
      asOfs,
      forkAsOf,
      forkWhen,
      queryAsOfNoLaterThanFork,
      queryWhenAfterFork,
      forkPlan
    )

    testCaseTrials.withLimit(100).dynamicTests {
      case BeyondForkWhenTestCase(
            history,
            asOfs,
            forkAsOf,
            forkWhen,
            queryAsOfNoLaterThanFork,
            queryWhenAfterFork,
            forkPlan
          ) =>
        Using.resource(makeWorld()) { baseWorld =>
          Using.Manager { implicit manager =>
            recordEventsInWorld(
              liftRecordings(history.chunks),
              asOfs,
              baseWorld
            )

            val (_, experimentalWorld) = scopeAndExperimentalWorldFor(
              baseWorld,
              forkWhen,
              forkAsOf,
              forkPlan
            )

            val historyAtForkWhen =
              historyFrom(experimentalWorld, history.recordingsGroupedById)(
                experimentalWorld.scopeFor(forkWhen, queryAsOfNoLaterThanFork)
              )
            val historyAfterForkWhen =
              historyFrom(experimentalWorld, history.recordingsGroupedById)(
                experimentalWorld.scopeFor(
                  queryWhenAfterFork,
                  queryAsOfNoLaterThanFork
                )
              )

            assert(historyAtForkWhen == historyAfterForkWhen)
          }.get
        }
    }
  }

  @TestFactory
  def anExperimentalWorldShouldBeAWorldInItsOwnRight(): DynamicTests = {
    val testCaseTrials: Trials[IndependentWorldTestCase] = for {
      baseHistory      <- chunkedHistoryTrials
      followingHistory <- chunkedHistoryTrials
      baseLength      = baseHistory.chunks.length
      annulmentLength = baseHistory.annulmentsGalore.length
      rewritingLength = followingHistory.chunks.length
      allAsOfs <- instantTrials
        .listsOfSize(baseLength + annulmentLength + rewritingLength)
        .map(_.sorted)
      (baseAsOfs, afterBaseAsOfs)      = allAsOfs.splitAt(baseLength)
      (annulmentAsOfs, rewritingAsOfs) = afterBaseAsOfs.splitAt(annulmentLength)
      forkAsOf  <- asOfOrBoundaryTrials(baseAsOfs)
      forkWhen  <- unboundedInstantTrials
      queryWhen <- unboundedInstantTrials
      forkPlan  <- forkPlanTrials
    } yield IndependentWorldTestCase(
      baseHistory,
      followingHistory,
      baseAsOfs,
      annulmentAsOfs,
      rewritingAsOfs,
      forkAsOf,
      forkWhen,
      queryWhen,
      forkPlan
    )

    testCaseTrials.withLimit(100).dynamicTests {
      case IndependentWorldTestCase(
            baseHistory,
            followingHistory,
            baseAsOfs,
            annulmentAsOfs,
            rewritingAsOfs,
            forkAsOf,
            forkWhen,
            queryWhen,
            forkPlan
          ) =>
        Using.resource(makeWorld()) { baseWorld =>
          Using.Manager { implicit manager =>
            recordEventsInWorld(
              liftRecordings(baseHistory.chunks),
              baseAsOfs,
              baseWorld
            )

            val (_, experimentalWorld) = scopeAndExperimentalWorldFor(
              baseWorld,
              forkWhen,
              forkAsOf,
              forkPlan
            )

            recordEventsInWorld(
              baseHistory.annulmentsGalore,
              annulmentAsOfs,
              experimentalWorld
            )
            recordEventsInWorld(
              liftRecordings(followingHistory.chunks),
              rewritingAsOfs,
              experimentalWorld
            )

            val scopeFromExperimentalWorld =
              experimentalWorld.scopeFor(
                queryWhen,
                experimentalWorld.nextRevision
              )

            verifyRecordingsAtScope(
              followingHistory.recordingsGroupedById,
              scopeFromExperimentalWorld,
              queryWhen
            )
          }.get
        }
    }
  }

  @TestFactory
  def anExperimentalWorldShouldNotAffectItsBaseWorldWhenItIsRevised()
      : DynamicTests = {
    val testCaseTrials: Trials[ExperimentalWorldRevisedTestCase] = for {
      history <- chunkedHistoryTrials
      baseLength      = history.chunks.length
      annulmentLength = history.annulmentsGalore.length
      allAsOfs <- instantTrials
        .listsOfSize(baseLength + annulmentLength)
        .map(_.sorted)
      (baseAsOfs, annulmentAsOfs) = allAsOfs.splitAt(baseLength)
      forkAsOf  <- asOfOrBoundaryTrials(baseAsOfs)
      forkWhen  <- unboundedInstantTrials
      queryWhen <- unboundedInstantTrials
      forkPlan  <- forkPlanTrials
    } yield ExperimentalWorldRevisedTestCase(
      history,
      baseAsOfs,
      annulmentAsOfs,
      forkAsOf,
      forkWhen,
      queryWhen,
      forkPlan
    )

    testCaseTrials.withLimit(100).dynamicTests {
      case ExperimentalWorldRevisedTestCase(
            history,
            baseAsOfs,
            annulmentAsOfs,
            forkAsOf,
            forkWhen,
            queryWhen,
            forkPlan
          ) =>
        Using.resource(makeWorld()) { baseWorld =>
          Using.Manager { implicit manager =>
            recordEventsInWorld(
              liftRecordings(history.chunks),
              baseAsOfs,
              baseWorld
            )

            val (_, experimentalWorld) = scopeAndExperimentalWorldFor(
              baseWorld,
              forkWhen,
              forkAsOf,
              forkPlan
            )

            recordEventsInWorld(
              history.annulmentsGalore,
              annulmentAsOfs,
              experimentalWorld
            )

            val scopeFromBaseWorld =
              baseWorld.scopeFor(queryWhen, baseWorld.nextRevision)

            verifyRecordingsAtScope(
              history.recordingsGroupedById,
              scopeFromBaseWorld,
              queryWhen
            )
          }.get
        }
    }
  }
}
