package com.sageserpent.plutonium.reference

import com.sageserpent.americium.Trials
import com.sageserpent.americium.Trials.api
import com.sageserpent.americium.junit5.{DynamicTests, Syntax}
import com.sageserpent.plutonium
import com.sageserpent.plutonium.reference.PatchRecorder.UpdateConsumer
import com.sageserpent.plutonium.utilities.ExpectyFlavouredAssert.{
  assert,
  withClue
}
import com.sageserpent.plutonium.utilities.{
  Finite,
  NegativeInfinity,
  PositiveInfinity,
  Unbounded
}
import com.sageserpent.plutonium.{
  AbstractPatch,
  Annihilation,
  FooHistory,
  UniqueItemSpecification,
  WorldBehavioursSupport
}
import org.junit.jupiter.api.TestFactory
import org.scalamock.MockFactoryBase

import java.lang.reflect.Method
import java.time.Instant
import scala.collection.mutable

object PatchRecorderSpec {
  private val fooClazz: Class[FooHistory] = classOf[FooHistory]

  sealed trait PropertyKind {
    def method: Method
  }

  case object Property1 extends PropertyKind {
    override val method: Method = fooClazz.getMethod("property1")
  }

  case object Property2 extends PropertyKind {
    override val method: Method = fooClazz.getMethod("property2")
  }

  sealed trait RecordingEvent {
    def id: FooHistory#Id
  }

  case class ChangeEvent(id: FooHistory#Id, property: PropertyKind)
      extends RecordingEvent

  case class AnnihilationEvent(id: FooHistory#Id) extends RecordingEvent

  case class TimedRecording(when: Instant, event: RecordingEvent)

  case class TestCase(
      recordings: Seq[TimedRecording],
      eventsHaveEffectNoLaterThan: Unbounded[Instant]
  )

  abstract class MockableAbstractPatch extends AbstractPatch {
    private var _method: Method                                   = scala.compiletime.uninitialized
    private var _targetItemSpecification: UniqueItemSpecification = scala.compiletime.uninitialized

    final def configure(
        targetItemSpecification: UniqueItemSpecification,
        method: Method
    ): this.type = {
      _targetItemSpecification = targetItemSpecification
      _method = method
      this
    }

    final override def method: Method = _method

    final override def targetItemSpecification: UniqueItemSpecification =
      _targetItemSpecification

    final override def argumentItemSpecifications: Seq[UniqueItemSpecification] =
      Seq.empty
  }
}

class PatchRecorderSpec extends MockFactoryBase with WorldBehavioursSupport {
  import PatchRecorderSpec._

  override type ExpectationException = AssertionError

  override protected def newExpectationException(
      message: String,
      methodName: Option[Symbol]
  ): AssertionError =
    new AssertionError(
      methodName.fold(message)(name => s"${name.name}: $message")
    )

  private def lifecycleFor(id: FooHistory#Id): Trials[Seq[RecordingEvent]] =
    for {
      property1Count <- api.integers(1, 5)
      property2Count <- api.integers(1, 5)
      interleaved <- api.pickAlternatelyFrom(
        shrinkToRoundRobin = true,
        List.fill(property1Count)(ChangeEvent(id, Property1)),
        List.fill(property2Count)(ChangeEvent(id, Property2))
      )
    } yield interleaved

  private def finiteLifecycleFor(
      id: FooHistory#Id
  ): Trials[Seq[RecordingEvent]] =
    lifecycleFor(id).map(_ :+ AnnihilationEvent(id))

  private def lifecyclesFor(id: FooHistory#Id): Trials[Seq[RecordingEvent]] =
    for {
      finiteCount             <- api.integers(0, 3)
      finiteLifecycles        <- finiteLifecycleFor(id).listsOfSize(finiteCount)
      finalUnboundedLifecycle <- lifecycleFor(id).options
    } yield finiteLifecycles.flatten ++ finalUnboundedLifecycle.getOrElse(
      Seq.empty
    )

  private val testCaseTrials: Trials[TestCase] = for {
    numberOfIds <- api.integers(1, 5)
    ids = (1 to numberOfIds).map(index => s"Name: $index").toList
    lifecyclesOverSeveralIds <- api.sequences(ids.map(lifecyclesFor))
    interleavedEvents <- api.pickAlternatelyFrom(
      shrinkToRoundRobin = true,
      lifecyclesOverSeveralIds*
    )
    recordingTimes <-
      if (interleavedEvents.isEmpty) api.only(List.empty[Instant])
      else
        listsWithATendencyToHarbourDuplicatesOfSize(
          instantTrials,
          interleavedEvents.size
        ).map(_.sorted)
    eventsHaveEffectNoLaterThan <-
      if (recordingTimes.isEmpty) unboundedInstantTrials
      else
        api.alternateWithWeights(
          1 -> api.only(NegativeInfinity),
          1 -> api.only(PositiveInfinity),
          4 -> api.choose(recordingTimes).map(Finite.apply[Instant]),
          4 -> instantTrials.map(Finite.apply[Instant])
        )
  } yield TestCase(
    recordings = (recordingTimes zip interleavedEvents).map {
      case (when, event) => TimedRecording(when, event)
    },
    eventsHaveEffectNoLaterThan = eventsHaveEffectNoLaterThan
  )

  private def mockPatchFor(
      id: FooHistory#Id,
      expectedMethod: Method
  ): MockableAbstractPatch =
    mock[MockableAbstractPatch].configure(
      UniqueItemSpecification(id, fooClazz),
      expectedMethod
    )

  @TestFactory
  def aPatchRecorderShouldApplyPatchesInOrderAndRespectEventCutoffTime()
      : DynamicTests =
    testCaseTrials.withLimit(100).dynamicTests {
      case TestCase(recordings, eventsHaveEffectNoLaterThan) =>
        withExpectations {
          val updateConsumerFromTestCase = mock[UpdateConsumer]
          val patchRecorder =
            new PatchRecorderImplementation(eventsHaveEffectNoLaterThan)
              with PatchRecorderContracts {
              override val updateConsumer: UpdateConsumer =
                updateConsumerFromTestCase
            }

          val sequenceIndicesFromAppliedPatches = mutable.ListBuffer.empty[Int]
          val rangeOfValidSequenceIndices       = 0 until recordings.size

          for (
            (TimedRecording(when, event), masterSequenceIndex) <-
              recordings.zipWithIndex
          ) {
            val eventDoesNotBreachCutoff =
              Finite(when) <= eventsHaveEffectNoLaterThan

            event match {
              case ChangeEvent(id, property) =>
                val patch = mockPatchFor(id, property.method)
                val eventId: plutonium.EventId = masterSequenceIndex

                if (eventDoesNotBreachCutoff) {
                  (patch.rewriteItemClazzes)
                    .expects(*)
                    .onCall((_: UniqueItemSpecification => Class[?]) => patch)
                    .once()
                  (updateConsumerFromTestCase.capturePatch)
                    .expects(Finite(when), eventId, patch)
                    .onCall {
                      (
                          _: Unbounded[Instant],
                          _: plutonium.EventId,
                          _: AbstractPatch
                      ) =>
                        sequenceIndicesFromAppliedPatches += masterSequenceIndex
                        ()
                    }
                    .once()
                } else {
                  (patch.rewriteItemClazzes).expects(*).never()
                  (updateConsumerFromTestCase.capturePatch)
                    .expects(*, *, patch)
                    .never()
                }

                patchRecorder.recordPatchFromChange(eventId, Finite(when), patch)

              case AnnihilationEvent(id) =>
                val annihilation =
                  Annihilation(when, UniqueItemSpecification(id, fooClazz))

                if (eventDoesNotBreachCutoff) {
                  (updateConsumerFromTestCase.captureAnnihilation)
                    .expects(masterSequenceIndex, annihilation)
                    .onCall { (_: plutonium.EventId, _: Annihilation) =>
                      sequenceIndicesFromAppliedPatches += masterSequenceIndex
                      ()
                    }
                    .once()
                } else {
                  (updateConsumerFromTestCase.captureAnnihilation)
                    .expects(masterSequenceIndex, annihilation)
                    .never()
                }

                patchRecorder.recordAnnihilation(
                  masterSequenceIndex,
                  annihilation
                )
            }
          }

          patchRecorder.noteThatThereAreNoFollowingRecordings()

          val appliedIndices = sequenceIndicesFromAppliedPatches.toList
          withClue(
            s"Applied indices $appliedIndices must be a strictly increasing subsequence of $rangeOfValidSequenceIndices"
          ) {
            assert(appliedIndices.forall(rangeOfValidSequenceIndices.contains))
            assert(
              (appliedIndices zip appliedIndices.drop(1)).forall {
                case (first, second) => first < second
              }
            )
          }
        }
    }
}
