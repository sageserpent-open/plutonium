package com.sageserpent.plutonium.storage

import com.sageserpent.americium.Trials
import com.sageserpent.americium.Trials.api
import com.sageserpent.americium.junit5.{DynamicTests, Syntax}
import com.sageserpent.plutonium.efficient.{
  BlobStorage,
  ItemStateStorage,
  ItemStateUpdateKey,
  ItemStateUpdateTime,
  LowerBoundOfTimeslice,
  Timeline,
  UpperBoundOfTimeslice
}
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
  ConnectionPoolResource,
  FooHistory,
  Thing,
  UniqueItemSpecification
}
import org.junit.jupiter.api.TestFactory
import scalikejdbc.ConnectionPool

import java.time.Instant
import java.util.UUID
import scala.collection.mutable
import scala.util.{Try, Using}

trait BlobStorageResource {
  def blobStorage(implicit manager: Using.Manager): Timeline.BlobStorage
}

trait BlobStorageOnH2DatabaseSetupResource extends ConnectionPoolResource {
  def connectionPool(implicit manager: Using.Manager): ConnectionPool = {
    val pool = createConnectionPool()
    BlobStorageOnH2.setupDatabaseTables(pool)
    pool
  }
}

object BlobStorageConformanceAgainstReferenceImplementation {
  val maximumNumberOfAlternativeBlobStorages = 10

  sealed trait Operation

  case class Revision(
      recordingDatums: Map[
        ItemStateUpdateTime,
        Map[UniqueItemSpecification, Option[ItemStateStorage.SnapshotBlob]]
      ]
  ) extends Operation

  case class Retaining(when: ItemStateUpdateTime) extends Operation

  case class Querying(
      when: ItemStateUpdateTime,
      itemSpecification: Either[UniqueItemSpecification, Class[?]],
      inclusive: Boolean
  ) extends Operation

  // `BlobStorageOnH2` unpacks finite instants via `toEpochMilli`, so generate
  // instants from epoch milliseconds, biasing toward a small range to exercise
  // exact timestamp collisions alongside arbitrary Long boundaries.
  private val instantTrials: Trials[Instant] =
    api.alternateWithWeights(
      3 -> api.integers(-10, 10).map(v => Instant.ofEpochMilli(v.toLong)),
      1 -> api.longs.map(Instant.ofEpochMilli)
    )

  private val unboundedInstantTrials: Trials[Unbounded[Instant]] =
    api.alternateWithWeights(
      1  -> api.only(NegativeInfinity),
      1  -> api.only(PositiveInfinity),
      10 -> instantTrials.map(Finite.apply[Instant])
    )

  private val smallIndexTrials: Trials[Int] =
    api.alternateWithWeights(
      3 -> api.integers(-3, 3),
      1 -> api.integers
    )

  private val itemStateUpdateKeyTrials: Trials[ItemStateUpdateKey] = for {
    eventWhen       <- unboundedInstantTrials
    eventRevision   <- smallIndexTrials
    eventTiebreaker <- smallIndexTrials
    intraEventIndex <- smallIndexTrials
  } yield ItemStateUpdateKey(
    (eventWhen, eventRevision, eventTiebreaker),
    intraEventIndex
  )

  private val itemStateUpdateTimeTrials: Trials[ItemStateUpdateTime] =
    api.alternate(
      itemStateUpdateKeyTrials,
      unboundedInstantTrials.map(LowerBoundOfTimeslice.apply),
      unboundedInstantTrials.map(UpperBoundOfTimeslice.apply)
    )

  private val idTrials: Trials[Any] =
    api.alternate(
      api.integers(1, 5).map("Name: " + _.toString),
      api.integers(-5, 5)
    )

  private val clazzTrials: Trials[Class[?]] =
    api.choose(classOf[Any], classOf[Thing], classOf[FooHistory])

  private val uniqueItemSpecificationTrials: Trials[UniqueItemSpecification] =
    for {
      id    <- idTrials
      clazz <- clazzTrials
    } yield UniqueItemSpecification(id, clazz)

  private val uuidTrials: Trials[UUID] = for {
    mostSignificantBits  <- api.longs
    leastSignificantBits <- api.longs
  } yield new UUID(mostSignificantBits, leastSignificantBits)

  private val snapshotBlobTrials: Trials[ItemStateStorage.SnapshotBlob] = for {
    payloadSize <- api.integers(0, 8)
    payload     <- api.bytes.listsOfSize(payloadSize).map(_.toArray)
    uuid        <- uuidTrials
    key         <- itemStateUpdateKeyTrials.options
  } yield ItemStateStorage.SnapshotBlob(payload, uuid, key)

  private val snapshotEntryTrials
      : Trials[(UniqueItemSpecification, Option[ItemStateStorage.SnapshotBlob])] =
    for {
      spec <- uniqueItemSpecificationTrials
      blob <- snapshotBlobTrials.options
    } yield spec -> blob

  private val snapshotMapTrials
      : Trials[Map[UniqueItemSpecification, Option[ItemStateStorage.SnapshotBlob]]] =
    for {
      size    <- api.integers(0, 5)
      entries <- snapshotEntryTrials.listsOfSize(size)
    } yield entries.toMap

  private val recordingDatumEntryTrials: Trials[
    (
        ItemStateUpdateTime,
        Map[UniqueItemSpecification, Option[ItemStateStorage.SnapshotBlob]]
    )
  ] = for {
    when      <- itemStateUpdateTimeTrials
    snapshots <- snapshotMapTrials
  } yield when -> snapshots

  private val revisionTrials: Trials[Revision] = for {
    size    <- api.integers(0, 5)
    entries <- recordingDatumEntryTrials.listsOfSize(size)
  } yield Revision(entries.toMap)

  private val queryingTrials: Trials[Querying] = for {
    when <- itemStateUpdateTimeTrials
    itemSpecification <- api.alternate(
      uniqueItemSpecificationTrials.map(Left.apply),
      clazzTrials.map(Right.apply)
    )
    inclusive <- api.booleans
  } yield Querying(when, itemSpecification, inclusive)

  val operationTrials: Trials[Operation] = api.alternateWithWeights(
    3 -> revisionTrials,
    1 -> itemStateUpdateTimeTrials.map(Retaining.apply),
    3 -> queryingTrials
  )

  val operationsTrials: Trials[List[Operation]] =
    for {
      size       <- api.integers(1, 25)
      operations <- operationTrials.listsOfSize(size)
    } yield operations

  private def multisetOf[A](elements: Seq[A]): Map[A, Int] =
    elements.groupBy(identity).view.mapValues(_.size).toMap
}

trait BlobStorageConformanceAgainstReferenceImplementation {
  this: BlobStorageResource =>

  import BlobStorageConformanceAgainstReferenceImplementation._

  @TestFactory
  def aConformingBlobStorageImplementationShouldBehaveLikeReferenceImplementation()
      : DynamicTests =
    operationsTrials.withLimit(200).dynamicTests { operations =>
      Using.Manager { manager =>
        val storage = blobStorage(using manager)
        val pairsOfTraineeAndExemplarImplementations: mutable.Queue[
          (Timeline.BlobStorage, Timeline.BlobStorage)
        ] = mutable.Queue.empty

        pairsOfTraineeAndExemplarImplementations.enqueue(
          storage -> BlobStorageReferenceImplementation.empty
        )

        def enqueueBranch(
            newPair: (Timeline.BlobStorage, Timeline.BlobStorage),
            oldPair: (Timeline.BlobStorage, Timeline.BlobStorage)
        ): Unit = {
          pairsOfTraineeAndExemplarImplementations.enqueue(newPair)
          if (
            maximumNumberOfAlternativeBlobStorages > pairsOfTraineeAndExemplarImplementations.size
          ) {
            pairsOfTraineeAndExemplarImplementations.enqueue(oldPair)
          }
        }

        def checkResults(when: ItemStateUpdateTime, inclusive: Boolean)(
            traineeResult: Seq[UniqueItemSpecification],
            traineeTimeslice: BlobStorage.Timeslice[
              ItemStateStorage.SnapshotBlob
            ]
        )(
            exemplarResult: Seq[UniqueItemSpecification],
            exemplarTimeslice: BlobStorage.Timeslice[
              ItemStateStorage.SnapshotBlob
            ]
        ): Unit = {
          val traineeMultiset  = multisetOf(traineeResult)
          val exemplarMultiset = multisetOf(exemplarResult)
          withClue(
            s"Unique item specifications mismatch at when: $when, inclusive: $inclusive " +
              s"(left diff: ${traineeMultiset.keySet.diff(exemplarMultiset.keySet)}, " +
              s"right diff: ${exemplarMultiset.keySet.diff(traineeMultiset.keySet)})"
          ) {
            assert(traineeMultiset == exemplarMultiset)
          }

          // NOTE: just use the result from the exemplar, as there is no
          // guarantee that the result contents come back in the same order
          // from the trainee and the exemplar. At this point we know both
          // contain the same unique item specifications with the same
          // multiplicities.
          exemplarResult.foreach { uniqueItemSpecification =>
            withClue(
              s"Retrieved unique item specification mismatch for: $uniqueItemSpecification"
            ) {
              assert(
                multisetOf(
                  traineeTimeslice.uniqueItemQueriesFor(uniqueItemSpecification)
                ) == multisetOf(
                  exemplarTimeslice.uniqueItemQueriesFor(
                    uniqueItemSpecification
                  )
                )
              )
            }

            withClue(
              s"Retrieved blob mismatch for: $uniqueItemSpecification"
            ) {
              // NOTE: wrap the retrievals in `Try` because sometimes
              // `uniqueItemSpecification` is too wide-ranging and would
              // match more than one snapshot.
              val traineeOutcome = Try(
                traineeTimeslice.snapshotBlobFor(uniqueItemSpecification)
              ).toEither.left.map(_.getClass)
              val exemplarOutcome = Try(
                exemplarTimeslice.snapshotBlobFor(uniqueItemSpecification)
              ).toEither.left.map(_.getClass)
              assert(traineeOutcome == exemplarOutcome)
            }
          }
        }

        for (operation <- operations) {
          val pair @ (trainee, exemplar) =
            pairsOfTraineeAndExemplarImplementations.dequeue()

          operation match {
            case Revision(recordingDatums) =>
              val builderFromTrainee  = trainee.openRevision()
              val builderFromExemplar = exemplar.openRevision()

              for ((when, snapshotBlobs) <- recordingDatums) {
                builderFromTrainee.record(when, snapshotBlobs)
                builderFromExemplar.record(when, snapshotBlobs)
              }

              enqueueBranch(
                builderFromTrainee.build() -> builderFromExemplar.build(),
                pair
              )

            case Retaining(when) =>
              enqueueBranch(
                trainee.retainUpTo(when) -> exemplar.retainUpTo(when),
                pair
              )

            case Querying(when, itemSpecification, inclusive) =>
              val traineeTimeslice  = trainee.timeSlice(when, inclusive)
              val exemplarTimeslice = exemplar.timeSlice(when, inclusive)
              val (traineeResult, exemplarResult) = itemSpecification match {
                case Left(uniqueItemSpecification) =>
                  traineeTimeslice.uniqueItemQueriesFor(
                    uniqueItemSpecification
                  ) -> exemplarTimeslice.uniqueItemQueriesFor(
                    uniqueItemSpecification
                  )
                case Right(clazz) =>
                  traineeTimeslice.uniqueItemQueriesFor(
                    clazz
                  ) -> exemplarTimeslice.uniqueItemQueriesFor(clazz)
              }

              checkResults(when, inclusive)(traineeResult, traineeTimeslice)(
                exemplarResult,
                exemplarTimeslice
              )

              pairsOfTraineeAndExemplarImplementations.enqueue(pair)
          }
        }
      }.get
    }
}

trait BlobStorageOnH2Resource
    extends BlobStorageResource
    with BlobStorageOnH2DatabaseSetupResource {
  override def blobStorage(implicit
      manager: Using.Manager
  ): Timeline.BlobStorage = {
    val pool = connectionPool
    manager(BlobStorageOnH2.empty(pool): Timeline.BlobStorage)(
      using new Using.Releasable[Timeline.BlobStorage] {
        override def release(resource: Timeline.BlobStorage): Unit = ()
      }
    )
  }
}

class BlobStorageOnH2Spec
    extends BlobStorageConformanceAgainstReferenceImplementation
    with BlobStorageOnH2Resource
