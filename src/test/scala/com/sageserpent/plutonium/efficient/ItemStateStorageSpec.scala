package com.sageserpent.plutonium.efficient

import com.sageserpent.americium.Trials
import com.sageserpent.americium.Trials.api
import com.sageserpent.americium.junit5.{DynamicTests, Syntax}
import com.sageserpent.plutonium.UniqueItemSpecification
import com.sageserpent.plutonium.utilities.ExpectyFlavouredAssert.{
  assert,
  withClue
}
import org.junit.jupiter.api.TestFactory

import java.util.UUID

object MarkSyntax {
  implicit class MarkEnrichment(val mark: Int) extends AnyVal {
    def isEven: Boolean = 0 == mark % 2
  }
}

object GraphNode {
  implicit val ordering: Ordering[GraphNode] =
    Ordering.by[GraphNode, Int](_.mark)
  val noGraphNodes: Set[GraphNode] = Set.empty[GraphNode]
}

case class Payload(x: Int, y: String)

trait GraphNode {
  import GraphNode._

  type Id

  val id: Id
  val payload: Payload                               = Payload(12345, "STUFF")
  var lifecycleUUID: UUID                            = UUID.randomUUID()
  var itemStateUpdateKey: Option[ItemStateUpdateKey] = None
  private var _referencedNodes: Set[GraphNode]       = noGraphNodes

  def referencedNodes: Set[GraphNode] = _referencedNodes

  def referencedNodes_=(value: Set[GraphNode]): Unit = {
    _referencedNodes = value
    checkInvariant()
  }

  def checkInvariant(): Unit

  def mark: Int

  override def toString: String =
    traverseGraph(noGraphNodes -> Seq.empty)._2.head

  def reachableNodes(): Set[GraphNode] =
    traverseGraph(noGraphNodes -> Seq.empty)._1

  protected def traverseGraph(
      accumulated: (Set[GraphNode], Seq[String])
  ): (Set[GraphNode], Seq[String]) = {
    val (alreadyVisited, prefixOfResult) = accumulated
    if (!alreadyVisited.contains(this)) {
      val (visited, texts) =
        referencedNodes.toSeq.sorted.foldLeft(
          (alreadyVisited + this) -> Seq.empty[String]
        ) { (accumulated, graphNodeItem) =>
          graphNodeItem.traverseGraph(accumulated)
        }
      visited ->
        (prefixOfResult :+ s"id: $id refers to: (${texts.mkString(",")}) and has a payload of $payload")
    } else alreadyVisited -> (prefixOfResult :+ s"id: $id ALREADY SEEN")
  }
}

class OddGraphNode(@transient override val id: OddGraphNode#Id)
    extends GraphNode {
  import MarkSyntax._

  override type Id = String

  override def checkInvariant(): Unit = {
    assert(!mark.isEven)
    assert(referencedNodes.forall(_.mark.isEven))
  }

  override def mark: Int = id.toInt
}

class EvenGraphNode(@transient override val id: EvenGraphNode#Id)
    extends GraphNode {
  import MarkSyntax._

  override type Id = Int

  override def checkInvariant(): Unit = {
    assert(mark.isEven)
    assert(referencedNodes.forall(!_.mark.isEven))
  }

  override def mark: Int = id
}

object ItemStateStorageSpec {
  case class RoundtripTestCase(
      markMap: Map[Int, Set[Int]],
      marksNotToBeRoundtripped: Set[Int]
  )
}

class ItemStateStorageSpec {
  import ItemStateStorage.SnapshotBlob
  import ItemStateStorageSpec._
  import MarkSyntax._

  private val oddGraphNodeClazz  = classOf[OddGraphNode]
  private val evenGraphNodeClazz = classOf[EvenGraphNode]

  private def markMapletTrials(maximumMark: Int): Trials[(Int, Set[Int])] =
    for {
      mark <- api.integers(0, maximumMark)
      neighbourOffset    = (1 + mark) % 2
      possibleNeighbours = (neighbourOffset to maximumMark by 2).toVector
      neighbours <- api.choose(possibleNeighbours).sets
    } yield mark -> neighbours

  private val markMapTrials: Trials[Map[Int, Set[Int]]] = for {
    maximumMark <- api.integers(1, 50)
    markMaplets <- markMapletTrials(maximumMark).nonEmptyLists
  } yield markMaplets.toMap.withDefaultValue(Set.empty)

  private val testCaseTrials: Trials[RoundtripTestCase] = for {
    markMap <- markMapTrials
    allMarks = (markMap.keys ++ markMap.values.flatten).toSet
    terminalMarks =
      allMarks.filter(mark => markMap(mark).isEmpty).toVector.sorted
    marksNotToBeRoundtripped <-
      if (terminalMarks.isEmpty) api.only(Set.empty[Int])
      else
        for {
          sampleSize <- api.integers(0, terminalMarks.size - 1)
          shuffled   <- api.shuffles(terminalMarks)
        } yield shuffled.take(sampleSize).toSet
  } yield RoundtripTestCase(markMap, marksNotToBeRoundtripped)

  private def buildGraphFrom(markMap: Map[Int, Set[Int]]): Seq[GraphNode] = {
    val allMarks = (markMap.keys ++ markMap.values.flatten).toSet
    val nodes = allMarks
      .map(mark =>
        mark -> (if (mark.isEven) new EvenGraphNode(mark)
                 else new OddGraphNode(mark.toString))
      )
      .toMap

    for ((mark, referencedMarks) <- markMap) {
      nodes(mark).referencedNodes ++= referencedMarks.map(nodes)
    }

    nodes.values.toSeq
  }

  private def specificationFor(node: GraphNode): UniqueItemSpecification =
    node.id match {
      case oddId: String =>
        UniqueItemSpecification(oddId, oddGraphNodeClazz)
      case evenId: Int =>
        UniqueItemSpecification(evenId, evenGraphNodeClazz)
      case unexpected =>
        throw new IllegalArgumentException(s"Unexpected node id: $unexpected")
    }

  private object itemStateStorage extends ItemStateStorage {
    override protected type ItemSuperType = GraphNode
    override protected val clazzOfItemSuperType: Class[ItemSuperType] =
      classOf[ItemSuperType]

    override protected def uniqueItemSpecification(
        item: ItemSuperType
    ): UniqueItemSpecification = specificationFor(item)

    override protected def lifecycleUUID(item: ItemSuperType): UUID =
      item.lifecycleUUID

    override protected def itemStateUpdateKey(
        item: ItemSuperType
    ): Option[ItemStateUpdateKey] =
      item.itemStateUpdateKey

    override protected def noteAnnihilationOnItem(item: ItemSuperType): Unit =
      ???
  }

  @TestFactory
  def anItemShouldBeCapableOfBeingRoundtrippedByReconstitutingItsSnapshot()
      : DynamicTests =
    testCaseTrials.withLimit(200).dynamicTests {
      case RoundtripTestCase(markMap, marksNotToBeRoundtripped) =>
        val graphNodes: Seq[GraphNode] = buildGraphFrom(markMap).sorted

        val (nodesThatAreNotToBeRoundtripped, nodesThatAreToBeRoundtripped) =
          graphNodes.partition(node =>
            marksNotToBeRoundtripped.contains(node.mark)
          )

        val snapshotBlobs: Map[UniqueItemSpecification, SnapshotBlob] =
          nodesThatAreToBeRoundtripped
            .map(node =>
              specificationFor(node) -> itemStateStorage.snapshotFor(node)
            )
            .toMap

        val stubTimeslice = new BlobStorage.Timeslice[SnapshotBlob] {
          override def uniqueItemQueriesFor[Item](
              clazz: Class[Item]
          ): LazyList[UniqueItemSpecification] =
            snapshotBlobs.keys.to(LazyList)

          override def uniqueItemQueriesFor[Item](
              uniqueItemSpecification: UniqueItemSpecification
          ): LazyList[UniqueItemSpecification] =
            snapshotBlobs.keys
              .filter(_.id == uniqueItemSpecification.id)
              .to(LazyList)

          override def snapshotBlobFor(
              uniqueItemSpecification: UniqueItemSpecification
          ): Option[SnapshotBlob] =
            snapshotBlobs.get(uniqueItemSpecification)
        }

        val reconstitutionContext =
          new itemStateStorage.ReconstitutionContext() {
            override val blobStorageTimeslice: BlobStorage.Timeslice[
              SnapshotBlob
            ] = stubTimeslice

            private val idToFallbackItemMap: Map[Any, GraphNode] =
              nodesThatAreNotToBeRoundtripped
                .map(item => (item.id: Any) -> item)
                .toMap

            override protected def fallbackItemFor[Item](
                uniqueItemSpecification: UniqueItemSpecification
            ): Item =
              idToFallbackItemMap(uniqueItemSpecification.id)
                .asInstanceOf[Item]

            override protected def fallbackAnnihilatedItemFor[Item](
                uniqueItemSpecification: UniqueItemSpecification,
                lifecycleUUID: UUID
            ): Item =
              idToFallbackItemMap(uniqueItemSpecification.id)
                .asInstanceOf[Item]

            override protected def createItemFor[Item](
                uniqueItemSpecification: UniqueItemSpecification,
                lifecycleUUID: UUID,
                itemStateUpdateKey: Option[ItemStateUpdateKey]
            ): Item = {
              val item: GraphNode = uniqueItemSpecification match {
                case UniqueItemSpecification(id: String, itemClazz)
                    if itemClazz == oddGraphNodeClazz =>
                  new OddGraphNode(id)
                case UniqueItemSpecification(id: Int, itemClazz)
                    if itemClazz == evenGraphNodeClazz =>
                  new EvenGraphNode(id)
                case unexpected =>
                  throw new IllegalArgumentException(
                    s"Unexpected item specification: $unexpected"
                  )
              }

              item.lifecycleUUID = lifecycleUUID
              item.itemStateUpdateKey = itemStateUpdateKey

              item.asInstanceOf[Item]
            }
          }

        val individuallyReconstitutedGraphNodes = graphNodes
          .map(node =>
            node.id match {
              case oddId: String =>
                reconstitutionContext.itemFor[OddGraphNode](
                  UniqueItemSpecification(oddId, oddGraphNodeClazz)
                )
              case evenId: Int =>
                reconstitutionContext.itemFor[EvenGraphNode](
                  UniqueItemSpecification(evenId, evenGraphNodeClazz)
                )
              case unexpected =>
                throw new IllegalArgumentException(
                  s"Unexpected node id: $unexpected"
                )
            }
          )
          .toList

        withClue(
          s"Expected ${graphNodes.size} reconstituted nodes, got ${individuallyReconstitutedGraphNodes.size}."
        ) {
          assert(individuallyReconstitutedGraphNodes.size == graphNodes.size)
        }

        for (
          (original, reconstituted) <-
            graphNodes zip individuallyReconstitutedGraphNodes
        ) {
          withClue(
            s"Reconstituted node: $reconstituted should have the same structure as original node: $original."
          ) {
            assert(original.toString == reconstituted.toString)
          }
        }

        val nodesReachableFromReconstitutedNodesGroupedById =
          individuallyReconstitutedGraphNodes
            .flatMap(_.reachableNodes())
            .groupBy(_.id)

        for ((id, nodes) <- nodesReachableFromReconstitutedNodesGroupedById) {
          withClue(
            s"All of: $nodes for id: $id should reference the same node instance - hash codes are: ${nodes
                .map(_.hashCode())}."
          ) {
            assert(1 == nodes.distinct.size)
          }
        }
    }
}
