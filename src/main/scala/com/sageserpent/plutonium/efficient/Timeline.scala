package com.sageserpent.plutonium.efficient

import AllEvents.{ItemStateUpdatesDelta, noEvents}
import BlobStorage.SnapshotRetrievalApi
import ItemStateStorage.SnapshotBlob
import ItemStateUpdateKey.ordering
import com.sageserpent.plutonium.efficient.Timeline.{ItemStateUpdatesDag, PriorityQueueKey}
import com.sageserpent.plutonium.storage.BlobStorageReferenceImplementation
import com.sageserpent.plutonium.utilities.Unbounded
import com.sageserpent.plutonium.{Event, EventId, efficient, storage}
import quiver._

import java.time.Instant
import scala.annotation.tailrec
import scala.language.postfixOps

object Timeline {
  type ItemStateUpdatesDag =
    Graph[ItemStateUpdateKey, ItemStateUpdate, Unit]
  type BlobStorage =
    efficient.BlobStorage[ItemStateUpdateTime, SnapshotBlob]
  val emptyTimeline: Timeline = Timeline()

  case class PriorityQueueKey(
      itemStateUpdateKey: ItemStateUpdateKey,
      isAlreadyReferencedAsADependencyInTheDag: Boolean
  )
}

case class Timeline(
    allEvents: AllEvents = noEvents,
    itemStateUpdatesDag: ItemStateUpdatesDag = empty,
    blobStorage: Timeline.BlobStorage = BlobStorageReferenceImplementation
      .empty[ItemStateUpdateTime, SnapshotBlob]
) {
  def revise(events: collection.Map[? <: EventId, Option[Event]]): Timeline = {
    val ItemStateUpdatesDelta(
      allEventsForNewTimeline,
      itemStateUpdateKeysThatNeedToBeRevoked,
      newAndModifiedItemStateUpdates
    ) =
      allEvents.revise(events)

    case class RecalculationStep(
        itemStateUpdatesToApply: CheapKnockOffPriorityMap[
          PriorityQueueKey,
          ItemStateUpdateKey
        ],
        itemStateUpdatesDag: ItemStateUpdatesDag,
        blobStorage: Timeline.BlobStorage
    ) {
      @tailrec
      final def afterRecalculations: RecalculationStep = {
        itemStateUpdatesToApply.popMinimum() match {
          case Some(
                (
                  remaining,
                  PriorityQueueKey(
                    itemStateUpdateKey,
                    isAlreadyReferencedAsADependencyInTheDag
                  )
                )
              ) =>
            val itemStateUpdate =
              itemStateUpdatesDag.label(itemStateUpdateKey).get

            val identifiedItemAccess =
              new IdentifiedItemAccessUsingBlobStorage {
                override protected val blobStorageTimeSlice
                    : SnapshotRetrievalApi[SnapshotBlob] =
                  blobStorage.timeSlice(itemStateUpdateKey, inclusive = false)
              }

            def successorsOf(
                itemStateUpdateKey: ItemStateUpdateKey
            ): Set[ItemStateUpdateKey] =
              Set(itemStateUpdatesDag.successors(itemStateUpdateKey)*)

            itemStateUpdate match {
              case ItemStateAnnihilation(annihilation) =>
                val ancestorKey: ItemStateUpdateKey =
                  identifiedItemAccess(annihilation)

                val revisionBuilder = blobStorage.openRevision()

                revisionBuilder.record(
                  itemStateUpdateKey,
                  Map(annihilation.uniqueItemSpecification -> None)
                )

                val itemStateUpdatesDagWithUpdatedDependency =
                  itemStateUpdatesDag
                    .decomp(itemStateUpdateKey) match {
                    case Decomp(Some(context), remainder) =>
                      context
                        .copy(inAdj = Vector(() -> ancestorKey)) & remainder
                    case Decomp(None, _) =>
                      throw new IllegalStateException(
                        s"Missing DAG node for item state update key: $itemStateUpdateKey"
                      )
                  }

                val keysStartingNewLifecycleIfThisAnnihilationIsNotAlreadyADependencyInTheDag
                    : Set[ItemStateUpdateKey] =
                  if (isAlreadyReferencedAsADependencyInTheDag)
                    Set.empty[ItemStateUpdateKey]
                  else
                    successorsOf(ancestorKey).filter(successorKey =>
                      itemStateUpdatesDag.label(successorKey) match {
                        case Some(ItemStatePatch(patch)) =>
                          patch.targetItemSpecification == annihilation.uniqueItemSpecification
                        case _ => false
                      }
                    )

                keysStartingNewLifecycleIfThisAnnihilationIsNotAlreadyADependencyInTheDag
                  .foreach(key =>
                    assert(
                      Ordering[ItemStateUpdateKey].lt(itemStateUpdateKey, key),
                      s"Comparison between item state update key being recalculated and the one being scheduled: ${Ordering[ItemStateUpdateKey]
                          .compare(itemStateUpdateKey, key)}, recalculated: $itemStateUpdateKey, scheduled: $key"
                    )
                  )

                RecalculationStep(
                  remaining ++ keysStartingNewLifecycleIfThisAnnihilationIsNotAlreadyADependencyInTheDag
                    .map(key =>
                      PriorityQueueKey(
                        itemStateUpdateKey = key,
                        isAlreadyReferencedAsADependencyInTheDag = true
                      ) -> key
                    ),
                  itemStateUpdatesDagWithUpdatedDependency,
                  revisionBuilder.build()
                ).afterRecalculations

              case ItemStatePatch(patch) =>
                val (mutatedItemSnapshots, discoveredReadDependencies) =
                  identifiedItemAccess(patch, itemStateUpdateKey)

                val revisionBuilder = blobStorage.openRevision()

                revisionBuilder.record(
                  itemStateUpdateKey,
                  mutatedItemSnapshots.map { case (k, (snapshot, _)) =>
                    k -> Some(snapshot)
                  }
                )

                val ancestorItemStateUpdates = mutatedItemSnapshots.collect {
                  case (_, (_, Some(ancestorItemStateUpdateKey))) =>
                    ancestorItemStateUpdateKey
                }.toSet

                val itemStateUpdatesDagWithUpdatedDependencies =
                  itemStateUpdatesDag.decomp(itemStateUpdateKey) match {
                    case Decomp(Some(context), remainder) =>
                      context.copy(inAdj =
                        (ancestorItemStateUpdates union discoveredReadDependencies) map (() -> _) toVector
                      ) & remainder
                    case Decomp(None, _) =>
                      throw new IllegalStateException(
                        s"Missing DAG node for item state update key: $itemStateUpdateKey"
                      )
                  }

                val successorsAccordingToPreviousRevision
                    : Set[ItemStateUpdateKey] =
                  successorsOf(itemStateUpdateKey)

                val successorsTakenOverFromAnAncestorItemStateUpdate
                    : Set[ItemStateUpdateKey] =
                  ancestorItemStateUpdates.flatMap(ancestorItemStateUpdateKey =>
                    successorsOf(ancestorItemStateUpdateKey)
                      .filter(successorOfAncestor =>
                        Ordering[ItemStateUpdateKey]
                          .gt(successorOfAncestor, itemStateUpdateKey)
                      )
                  )

                val itemsNotStartingLifecyclesDueToThisPatch =
                  mutatedItemSnapshots collect {
                    case (uniqueItemIdentifier, (_, Some(_))) =>
                      uniqueItemIdentifier
                  }

                val itemsStartingLifecyclesDueToThisPatch =
                  mutatedItemSnapshots.keys.toSet -- itemsNotStartingLifecyclesDueToThisPatch

                val keysStartingLifecyclesAccordingToPreviousRevisionIfThisPatchIsNotAlreadyADependencyInTheDag
                    : Set[ItemStateUpdateKey] =
                  if (isAlreadyReferencedAsADependencyInTheDag)
                    Set.empty[ItemStateUpdateKey]
                  else
                    itemsStartingLifecyclesDueToThisPatch flatMap (
                      uniqueItemSpecification =>
                        allEvents.startOfFollowingLifecycleFor(
                          uniqueItemSpecification,
                          itemStateUpdateKey
                        )
                    ) diff itemStateUpdateKeysThatNeedToBeRevoked

                val itemStateUpdateKeysToScheduleForRecalculation =
                  successorsAccordingToPreviousRevision ++
                    successorsTakenOverFromAnAncestorItemStateUpdate ++
                    keysStartingLifecyclesAccordingToPreviousRevisionIfThisPatchIsNotAlreadyADependencyInTheDag

                itemStateUpdateKeysToScheduleForRecalculation.foreach(key =>
                  assert(
                    Ordering[ItemStateUpdateKey].lt(itemStateUpdateKey, key),
                    s"Comparison between item state update key being recalculated and the one being scheduled: ${Ordering[ItemStateUpdateKey]
                        .compare(itemStateUpdateKey, key)}, recalculated: $itemStateUpdateKey, scheduled: $key"
                  )
                )

                RecalculationStep(
                  remaining ++ (itemStateUpdateKeysToScheduleForRecalculation map (
                    key =>
                      PriorityQueueKey(
                        itemStateUpdateKey = key,
                        isAlreadyReferencedAsADependencyInTheDag = true
                      ) -> key
                  )),
                  itemStateUpdatesDagWithUpdatedDependencies,
                  revisionBuilder.build()
                ).afterRecalculations
            }

          case None =>
            this
        }
      }
    }

    val blobStorageWithRevocations = {
      val initialMicroRevisionBuilder = blobStorage.openRevision()

      for (itemStateUpdateKey <- itemStateUpdateKeysThatNeedToBeRevoked) {
        initialMicroRevisionBuilder.annul(itemStateUpdateKey)
      }
      initialMicroRevisionBuilder.build()
    }

    val baseItemStateUpdatesDagToApplyChangesTo: ItemStateUpdatesDag =
      itemStateUpdatesDag.removeNodes(
        itemStateUpdateKeysThatNeedToBeRevoked.toSeq
      )

    val itemStateUpdatesDagWithNewNodesAddedIn =
      baseItemStateUpdatesDagToApplyChangesTo.addNodes(
        newAndModifiedItemStateUpdates.toSeq map { case (key, value) =>
          LNode(key, value)
        }
      )

    val descendantsOfRevokedItemStateUpdates: Seq[ItemStateUpdateKey] =
      itemStateUpdateKeysThatNeedToBeRevoked.toSeq flatMap (
        itemStateUpdateKey =>
          itemStateUpdatesDag.label(itemStateUpdateKey).get match {
            case ItemStatePatch(_) =>
              itemStateUpdatesDag.successors(itemStateUpdateKey)
            case ItemStateAnnihilation(annihilation) =>
              allEvents
                .startOfFollowingLifecycleFor(
                  annihilation.uniqueItemSpecification,
                  itemStateUpdateKey
                )
                .toSeq
          }
      ) filterNot itemStateUpdateKeysThatNeedToBeRevoked.contains

    val itemStateUpdatesToApply
        : CheapKnockOffPriorityMap[PriorityQueueKey, ItemStateUpdateKey] =
      CheapKnockOffPriorityMap(
        descendantsOfRevokedItemStateUpdates.map(key =>
          PriorityQueueKey(
            itemStateUpdateKey = key,
            isAlreadyReferencedAsADependencyInTheDag = true
          ) -> key
        ) ++ newAndModifiedItemStateUpdates.keys
          .map(key =>
            PriorityQueueKey(
              itemStateUpdateKey = key,
              isAlreadyReferencedAsADependencyInTheDag = false
            ) -> key
          )*
      )

    if (itemStateUpdatesToApply.nonEmpty) {
      val initialState = RecalculationStep(
        itemStateUpdatesToApply,
        itemStateUpdatesDagWithNewNodesAddedIn,
        blobStorageWithRevocations
      )

      val RecalculationStep(
        _,
        itemStateUpdatesDagForNewTimeline,
        blobStorageForNewTimeline
      ) =
        initialState.afterRecalculations

      Timeline(
        allEvents = allEventsForNewTimeline,
        itemStateUpdatesDag = itemStateUpdatesDagForNewTimeline,
        blobStorage = blobStorageForNewTimeline
      )
    } else
      Timeline(
        allEvents = allEventsForNewTimeline,
        itemStateUpdatesDag = itemStateUpdatesDagWithNewNodesAddedIn,
        blobStorage = blobStorageWithRevocations
      )
  }

  def retainUpTo(when: Unbounded[Instant]): Timeline =
    Timeline(
      allEvents = this.allEvents.retainUpTo(when),
      itemStateUpdatesDag =
        this.itemStateUpdatesDag nfilter (key => when >= key.when),
      blobStorage = this.blobStorage.retainUpTo(UpperBoundOfTimeslice(when))
    )
}
