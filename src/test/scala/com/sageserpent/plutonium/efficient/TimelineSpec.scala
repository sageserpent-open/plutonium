package com.sageserpent.plutonium.efficient

import com.sageserpent.americium.Trials
import com.sageserpent.americium.junit5._
import com.sageserpent.plutonium.utilities.ExpectyFlavouredAssert.{assert, withClue}
import com.sageserpent.plutonium.utilities.Unbounded
import com.sageserpent.plutonium.{
  Event,
  ItemCache,
  WorldBehavioursSupport,
  intersperseObsoleteEventsAmericium
}
import org.junit.jupiter.api.TestFactory

import _root_.java.time.Instant
import scala.collection.immutable.TreeMap

object TimelineSpec {
  type SpecificEventId = intersperseObsoleteEventsAmericium.EventId

  case class BlockBookingTestCase(
      recordingsGroupedById: Seq[WorldBehavioursSupport#RecordingsForAnId],
      queryWhen: Unbounded[Instant]
  )

  case class IncrementalBookingsTestCase(
      recordingsGroupedById: Seq[WorldBehavioursSupport#RecordingsForAnId],
      severalRevisionBookings: Seq[Seq[(Option[Event], SpecificEventId)]],
      queryWhen: Unbounded[Instant]
  )
}

class TimelineSpec extends WorldBehavioursSupport {
  import TimelineSpec._

  private def eventsInOneBlockFrom(
      events: Seq[Event]
  ): Map[SpecificEventId, Some[Event]] =
    TreeMap(
      // Use `TreeMap` so key ordering is preserved and events occurring at the
      // same instant are not shuffled relative to the expected histories.
      events.zipWithIndex.map { case (event, index) =>
        index -> Some(event)
      }: _*
    )

  @TestFactory
  def bookingEventsInOneBlockRevisionShouldCaptureCorrectStateInBlobStorage()
      : DynamicTests = {
    val testCaseTrials: Trials[BlockBookingTestCase] = for {
      recordingsGroupedById <- recordingsGroupedByIdTrials(
        forbidAnnihilations = false
      )
      queryWhen <- unboundedInstantTrials
    } yield BlockBookingTestCase(recordingsGroupedById, queryWhen)

    testCaseTrials.withLimit(100).dynamicTests {
      case BlockBookingTestCase(recordingsGroupedById, queryWhen) =>
        val events = eventsInOneBlockFrom(
          recordingsGroupedById.flatMap(_.events).map(_._2)
        )

        val itemCache: ItemCache =
          ItemCacheUsingBlobStorage.itemCacheAt(
            queryWhen,
            Timeline.emptyTimeline
              .revise(events)
              .blobStorage
          )

        for {
          RecordingsNoLaterThan(
            historyId,
            historiesFrom,
            pertinentRecordings,
            _,
            _
          ) <- recordingsGroupedById.flatMap(_.thePartNoLaterThan(queryWhen))
        } {
          val histories = historiesFrom(itemCache)
          withClue(s"for id: $historyId at: $queryWhen") {
            assert(histories.size == 1)
            val actualDatums   = histories.head.datums
            val expectedDatums = pertinentRecordings.map(_._1)
            assert(actualDatums == expectedDatums)
          }
        }
    }
  }

  @TestFactory
  def bookingEventsOverSeveralRevisionsWithObsoleteEventsShouldMatchSingleBlockRevision()
      : DynamicTests = {
    val testCaseTrials: Trials[IncrementalBookingsTestCase] = for {
      recordingsGroupedById <- recordingsGroupedByIdTrials(
        forbidAnnihilations = false
      )
      obsoleteRecordingsGroupedById <- nonConflictingRecordingsGroupedByIdTrials
      events = recordingsGroupedById.flatMap(_.events).map(_._2)
      obsoleteEvents = obsoleteRecordingsGroupedById
        .flatMap(_.events)
        .map(_._2)
      severalRevisionBookings <- intersperseObsoleteEventsAmericium(
        events,
        obsoleteEvents
      )
      queryWhen <- unboundedInstantTrials
    } yield IncrementalBookingsTestCase(
      recordingsGroupedById,
      severalRevisionBookings,
      queryWhen
    )

    testCaseTrials.withLimit(100).dynamicTests {
      case IncrementalBookingsTestCase(
            recordingsGroupedById,
            severalRevisionBookings,
            queryWhen
          ) =>
        val eventsInOneBlock = eventsInOneBlockFrom(
          recordingsGroupedById.flatMap(_.events).map(_._2)
        )

        val itemCacheFromBlockBooking =
          ItemCacheUsingBlobStorage.itemCacheAt(
            queryWhen,
            Timeline.emptyTimeline
              .revise(eventsInOneBlock)
              .blobStorage
          )

        val timelineResultingFromIncrementalBookings =
          severalRevisionBookings.foldLeft(Timeline.emptyTimeline) {
            case (timeline, booking) =>
              timeline.revise(TreeMap(booking.map(_.swap): _*))
          }

        val itemCacheFromIncrementalBookings =
          ItemCacheUsingBlobStorage.itemCacheAt(
            queryWhen,
            timelineResultingFromIncrementalBookings.blobStorage
          )

        for {
          RecordingsNoLaterThan(historyId, historiesFrom, _, _, _) <-
            recordingsGroupedById.flatMap(_.thePartNoLaterThan(queryWhen))
        } {
          val historiesFromBlockBooking =
            historiesFrom(itemCacheFromBlockBooking)
          val historiesFromIncrementalBookings =
            historiesFrom(itemCacheFromIncrementalBookings)
          withClue(s"for id: $historyId at: $queryWhen") {
            assert(historiesFromBlockBooking.size == 1)
            assert(historiesFromIncrementalBookings.size == 1)
            assert(
              historiesFromIncrementalBookings.head.datums == historiesFromBlockBooking.head.datums
            )
          }
        }
    }
  }
}
