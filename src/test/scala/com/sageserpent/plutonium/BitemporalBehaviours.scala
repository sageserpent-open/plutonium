package com.sageserpent.plutonium

import cats.Eq
import cats.kernel.laws.{IsEq, MonoidLaws}
import cats.laws.MonadLaws
import cats.syntax.apply._
import com.sageserpent.americium.Trials
import com.sageserpent.americium.Trials.api
import com.sageserpent.americium.junit5.{DynamicTests, Syntax}
import com.sageserpent.plutonium.utilities.ExpectyFlavouredAssert.{
  assert,
  withClue
}
import com.sageserpent.plutonium.utilities.{PositiveInfinity, Unbounded}
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.{Test, TestFactory}

import java.time.Instant
import scala.reflect.runtime.universe.TypeTag
import scala.util.Using

object BitemporalBehaviours {
  case class PopulatedScopeTestCase(
      recordingsGroupedById: Seq[WorldBehavioursSupport#RecordingsForAnId],
      bigShuffledHistoryOverLotsOfThings: Seq[
        Seq[
          (
              Option[(Unbounded[Instant], Event)],
              intersperseObsoleteEventsAmericium.EventId
          )
        ]
      ],
      asOfs: List[Instant],
      queryWhen: Unbounded[Instant]
  )

  case class AffineIntFunction(scale: Int, offset: Int) extends (Int => Int) {
    override def apply(x: Int): Int = scale * x + offset
  }

  sealed trait BitemporalRecipe {
    def build: Bitemporal[Int]
  }

  case class PureInt(value: Int) extends BitemporalRecipe {
    override def build: Bitemporal[Int] = Bitemporal(value)
  }

  case class PropertyById(id: IntegerHistory#Id) extends BitemporalRecipe {
    override def build: Bitemporal[Int] =
      Bitemporal.withId[IntegerHistory](id).map(_.integerProperty)
  }

  case class DatumsHashById(id: IntegerHistory#Id) extends BitemporalRecipe {
    override def build: Bitemporal[Int] =
      Bitemporal.withId[IntegerHistory](id).map(_.datums.hashCode())
  }

  case object WildcardProperty extends BitemporalRecipe {
    override def build: Bitemporal[Int] =
      Bitemporal.wildcard[IntegerHistory]().map(_.integerProperty)
  }

  case object WildcardDatumsHash extends BitemporalRecipe {
    override def build: Bitemporal[Int] =
      Bitemporal.wildcard[IntegerHistory]().map(_.datums.hashCode())
  }

  case object EmptyBitemporal extends BitemporalRecipe {
    override def build: Bitemporal[Int] = Bitemporal.none[Int]
  }

  case class BitemporalKleisliRecipe(
      branches: Vector[BitemporalRecipe],
      transform: AffineIntFunction
  ) extends (Int => Bitemporal[Int]) {
    require(branches.nonEmpty)

    override def apply(x: Int): Bitemporal[Int] =
      branches(math.floorMod(x, branches.size)).build.map(transform)
  }

  case class BitemporalFunctionRecipe(
      source: BitemporalRecipe,
      transform: AffineIntFunction
  ) {
    def build: Bitemporal[Int => Int] =
      source.build.map(k => (x: Int) => transform(x) + k)
  }

  case class LawsTestCase(
      scopeTestCase: PopulatedScopeTestCase,
      seedInt: Int,
      fa: BitemporalRecipe,
      fb: BitemporalRecipe,
      fc: BitemporalRecipe,
      combineAllInputs: Vector[BitemporalRecipe],
      fn1: AffineIntFunction,
      fn2: AffineIntFunction,
      kleisliF: BitemporalKleisliRecipe,
      kleisliG: BitemporalKleisliRecipe,
      kleisliH: BitemporalKleisliRecipe,
      fab: BitemporalFunctionRecipe,
      fbc: BitemporalFunctionRecipe
  )
}

trait BitemporalBehaviours extends WorldBehavioursSupport {
  this: WorldResource =>

  import BitemporalBehaviours._

  private def populatedScopeTestCaseTrials[R <: RecordingsForAnId](
      recordingsTrials: Trials[List[R]]
  ): Trials[PopulatedScopeTestCase] = for {
    recordingsGroupedById         <- recordingsTrials
    obsoleteRecordingsGroupedById <- nonConflictingRecordingsGroupedByIdTrials
    shuffledRecordings <-
      shuffleRecordingsPreservingRelativeOrderOfEventsAtTheSameWhen(
        recordingsGroupedById
      )
    shuffledObsoleteRecordings <-
      shuffleRecordingsPreservingRelativeOrderOfEventsAtTheSameWhen(
        obsoleteRecordingsGroupedById
      )
    bigShuffledHistoryOverLotsOfThings <- intersperseObsoleteEventsAmericium(
      shuffledRecordings,
      shuffledObsoleteRecordings
    )
    asOfs <- instantTrials
      .listsOfSize(bigShuffledHistoryOverLotsOfThings.length)
      .map(_.sorted)
    eventWhens = recordingsGroupedById.flatMap(_.events.map(_._1))
    queryWhen <-
      if (eventWhens.isEmpty) unboundedInstantTrials
      else
        api.alternateWithWeights(
          2 -> api.choose(eventWhens),
          3 -> unboundedInstantTrials
        )
  } yield PopulatedScopeTestCase(
    recordingsGroupedById,
    bigShuffledHistoryOverLotsOfThings,
    asOfs,
    queryWhen
  )

  private val mixedScopeTestCaseTrials: Trials[PopulatedScopeTestCase] =
    populatedScopeTestCaseTrials(
      recordingsGroupedByIdTrials(forbidAnnihilations = false)
    )

  private def withPopulatedScope(
      testCase: PopulatedScopeTestCase
  )(body: Scope => Unit): Unit =
    Using.resource(makeWorld()) { world =>
      recordEventsInWorld(
        testCase.bigShuffledHistoryOverLotsOfThings,
        testCase.asOfs,
        world
      )
      body(world.scopeFor(testCase.queryWhen, world.nextRevision))
    }

  private val affineIntFunctionTrials: Trials[AffineIntFunction] = for {
    scale  <- api.integers(-5, 5)
    offset <- api.integers(-10, 10)
  } yield AffineIntFunction(scale, offset)

  private def bitemporalRecipeTrials(
      ids: Seq[IntegerHistory#Id]
  ): Trials[BitemporalRecipe] = {
    val nonIdRecipes = Seq(
      5 -> api.integers.map(PureInt.apply),
      3 -> api.only(WildcardProperty: BitemporalRecipe),
      3 -> api.only(WildcardDatumsHash: BitemporalRecipe),
      2 -> api.only(EmptyBitemporal: BitemporalRecipe)
    )
    val idRecipes =
      if (ids.isEmpty) Seq.empty
      else
        Seq(
          10 -> api.choose(ids).map(PropertyById.apply),
          10 -> api.choose(ids).map(DatumsHashById.apply)
        )
    api.alternateWithWeights(nonIdRecipes ++ idRecipes)
  }

  private def bitemporalKleisliRecipeTrials(
      ids: Seq[IntegerHistory#Id]
  ): Trials[BitemporalKleisliRecipe] = for {
    branchCount <- api.integers(1, 3)
    branches    <- bitemporalRecipeTrials(ids).listsOfSize(branchCount)
    transform   <- affineIntFunctionTrials
  } yield BitemporalKleisliRecipe(branches.toVector, transform)

  private def bitemporalFunctionRecipeTrials(
      ids: Seq[IntegerHistory#Id]
  ): Trials[BitemporalFunctionRecipe] = for {
    source    <- bitemporalRecipeTrials(ids)
    transform <- affineIntFunctionTrials
  } yield BitemporalFunctionRecipe(source, transform)

  @TestFactory
  def bitemporalShouldObeyMonadAndMonoidLaws(): DynamicTests = {
    val lawsTestCaseTrials: Trials[LawsTestCase] = for {
      scopeTestCase <- populatedScopeTestCaseTrials(
        integerHistoryRecordingsGroupedByIdTrials
      )
      ids = scopeTestCase.recordingsGroupedById.map(
        _.historyId.asInstanceOf[IntegerHistory#Id]
      )
      recipeTrials  = bitemporalRecipeTrials(ids)
      kleisliTrials = bitemporalKleisliRecipeTrials(ids)
      fnTrials      = bitemporalFunctionRecipeTrials(ids)
      seedInt         <- api.integers
      fa              <- recipeTrials
      fb              <- recipeTrials
      fc              <- recipeTrials
      combineAllCount <- api.integers(0, 4)
      combineAllList  <- recipeTrials.listsOfSize(combineAllCount)
      fn1             <- affineIntFunctionTrials
      fn2             <- affineIntFunctionTrials
      kleisliF        <- kleisliTrials
      kleisliG        <- kleisliTrials
      kleisliH        <- kleisliTrials
      fab             <- fnTrials
      fbc             <- fnTrials
    } yield LawsTestCase(
      scopeTestCase,
      seedInt,
      fa,
      fb,
      fc,
      combineAllList.toVector,
      fn1,
      fn2,
      kleisliF,
      kleisliG,
      kleisliH,
      fab,
      fbc
    )

    lawsTestCaseTrials.withLimit(100).dynamicTests {
      case LawsTestCase(
            scopeTestCase,
            seedInt,
            faRecipe,
            fbRecipe,
            fcRecipe,
            combineAllRecipes,
            fn1,
            fn2,
            kleisliF,
            kleisliG,
            kleisliH,
            fabRecipe,
            fbcRecipe
          ) =>
        withPopulatedScope(scopeTestCase) { scope =>
          def checkBitemporalEq[X](
              lawName: String,
              isEq: IsEq[Bitemporal[X]]
          ): Unit = {
            val lhsRendered = scope.render(isEq.lhs)
            val rhsRendered = scope.render(isEq.rhs)
            withClue(s"Law '$lawName' failed") {
              assert(lhsRendered == rhsRendered)
              assert(scope.numberOf(isEq.lhs) == scope.numberOf(isEq.rhs))
            }
          }

          val bitemporalIntEq: Eq[Bitemporal[Int]] =
            (lhs: Bitemporal[Int], rhs: Bitemporal[Int]) => {
              val areEqual = scope.render(lhs) == scope.render(rhs)
              if (areEqual) {
                assert(scope.numberOf(lhs) == scope.numberOf(rhs))
              }
              areEqual
            }

          val fa         = faRecipe.build
          val fb         = fbRecipe.build
          val fc         = fcRecipe.build
          val combineAll = combineAllRecipes.map(_.build)
          val fab        = fabRecipe.build
          val fbc        = fbcRecipe.build

          val monadLaws  = MonadLaws[Bitemporal]
          val monoidLaws = MonoidLaws[Bitemporal[Int]]

          // Monad laws
          checkBitemporalEq(
            "monadLeftIdentity",
            monadLaws.monadLeftIdentity(seedInt, kleisliF)
          )
          checkBitemporalEq(
            "monadRightIdentity",
            monadLaws.monadRightIdentity(fa)
          )
          checkBitemporalEq(
            "kleisliLeftIdentity",
            monadLaws.kleisliLeftIdentity(seedInt, kleisliF)
          )
          checkBitemporalEq(
            "kleisliRightIdentity",
            monadLaws.kleisliRightIdentity(seedInt, kleisliF)
          )
          checkBitemporalEq(
            "mapFlatMapCoherence",
            monadLaws.mapFlatMapCoherence(fa, fn1)
          )

          // FlatMap laws
          checkBitemporalEq(
            "flatMapAssociativity",
            monadLaws.flatMapAssociativity(fa, kleisliF, kleisliG)
          )
          checkBitemporalEq(
            "flatMapConsistentApply",
            monadLaws.flatMapConsistentApply(fa, fab)
          )
          checkBitemporalEq(
            "kleisliAssociativity",
            monadLaws.kleisliAssociativity(
              kleisliF,
              kleisliG,
              kleisliH,
              seedInt
            )
          )
          checkBitemporalEq(
            "mproductConsistency",
            monadLaws.mproductConsistency(fa, kleisliF)
          )
          checkBitemporalEq(
            "tailRecMConsistentFlatMap",
            monadLaws.tailRecMConsistentFlatMap(seedInt, kleisliF)
          )
          checkBitemporalEq(
            "flatMapFromTailRecMConsistency",
            monadLaws.flatMapFromTailRecMConsistency(fa, kleisliF)
          )

          // Applicative, Apply, and Functor laws
          checkBitemporalEq(
            "applicativeIdentity",
            monadLaws.applicativeIdentity(fa)
          )
          checkBitemporalEq(
            "applicativeHomomorphism",
            monadLaws.applicativeHomomorphism(seedInt, fn1)
          )
          checkBitemporalEq(
            "applicativeInterchange",
            monadLaws.applicativeInterchange(seedInt, fab)
          )
          checkBitemporalEq(
            "applicativeMap",
            monadLaws.applicativeMap(fa, fn1)
          )
          checkBitemporalEq(
            "applicativeComposition",
            monadLaws.applicativeComposition(fa, fab, fbc)
          )
          checkBitemporalEq(
            "apProductConsistent",
            monadLaws.apProductConsistent(fa, fab)
          )
          checkBitemporalEq(
            "applicativeUnit",
            monadLaws.applicativeUnit(seedInt)
          )
          checkBitemporalEq(
            "covariantIdentity",
            monadLaws.covariantIdentity(fa)
          )
          checkBitemporalEq(
            "covariantComposition",
            monadLaws.covariantComposition(fa, fn1, fn2)
          )

          // Monoid and Semigroup laws
          checkBitemporalEq("monoidLeftIdentity", monoidLaws.leftIdentity(fa))
          checkBitemporalEq("monoidRightIdentity", monoidLaws.rightIdentity(fa))
          checkBitemporalEq("monoidRepeat0", monoidLaws.repeat0(fa))
          checkBitemporalEq("monoidCollect0", monoidLaws.collect0)
          checkBitemporalEq(
            "monoidCombineAll",
            monoidLaws.combineAll(combineAll)
          )
          val isIdCheck = monoidLaws.isId(fa, bitemporalIntEq)
          withClue("Law 'monoidIsId' failed") {
            assert(isIdCheck.lhs == isIdCheck.rhs)
          }
          checkBitemporalEq(
            "semigroupAssociative",
            monoidLaws.semigroupAssociative(fa, fb, fc)
          )
          checkBitemporalEq("semigroupRepeat1", monoidLaws.repeat1(fa))
          checkBitemporalEq("semigroupRepeat2", monoidLaws.repeat2(fa))
          val combineAllOptionCheck = monoidLaws.combineAllOption(combineAll)
          withClue("Law 'semigroupCombineAllOption' failed") {
            assert(
              combineAllOptionCheck.lhs.map(scope.render) ==
                combineAllOptionCheck.rhs.map(scope.render)
            )
          }
        }
    }
  }

  @Test
  def bitemporalTailRecMShouldBeStackSafe(): Unit =
    Using.resource(makeWorld()) { world =>
      val scope = world.scopeFor(PositiveInfinity, world.nextRevision)
      val isEq  = MonadLaws[Bitemporal].tailRecMStackSafety
      assert(scope.render(isEq.lhs) == scope.render(isEq.rhs))
      assert(scope.numberOf(isEq.lhs) == scope.numberOf(isEq.rhs))
    }

  @TestFactory
  def aBitemporalWildcardShouldMatchAllItemsOfCompatibleTypeRelevantToAScope()
      : DynamicTests =
    mixedScopeTestCaseTrials.withLimit(100).dynamicTests { testCase =>
      withPopulatedScope(testCase) { scope =>
        val idsInExistence =
          testCase.recordingsGroupedById
            .flatMap(_.thePartNoLaterThan(testCase.queryWhen))
            .map(_.historyId)
            .groupBy(identity)
            .view
            .mapValues(_.size)
            .toMap

        val itemsFromWildcardQuery =
          scope.render(Bitemporal.wildcard[History]()).toList

        val idsFromWildcardQuery =
          itemsFromWildcardQuery
            .map(_.id)
            .groupBy(identity)
            .view
            .mapValues(_.size)
            .toMap

        withClue(s"Items from wildcard query: $itemsFromWildcardQuery") {
          assert(idsFromWildcardQuery == idsInExistence)
        }
      }
    }

  @TestFactory
  def aBitemporalWildcardShouldYieldUniqueItems(): DynamicTests =
    mixedScopeTestCaseTrials.withLimit(100).dynamicTests { testCase =>
      withPopulatedScope(testCase) { scope =>
        val itemsFromWildcardQuery =
          scope.render(Bitemporal.wildcard[History]())

        for ((item, group) <- itemsFromWildcardQuery.groupBy(identity)) {
          withClue(
            s"More than one occurrence of item: $item with id: ${item.id}."
          ) {
            assert(1 == group.size)
          }
        }
      }
    }

  private def checkAcrossHistoryTypes(
      bodyFor: HistoryTypeCheck
  ): Unit = {
    bodyFor.apply[History]
    bodyFor.apply[BarHistory]
    bodyFor.apply[FooHistory]
    bodyFor.apply[IntegerHistory]
    bodyFor.apply[MoreSpecificFooHistory]
  }

  private trait HistoryTypeCheck {
    def apply[AHistory <: History: TypeTag]: Unit
  }

  @TestFactory
  def aBitemporalQueryUsingAnIdShouldMatchASubsetOfTheCorrespondingWildcardQuery()
      : DynamicTests =
    mixedScopeTestCaseTrials.withLimit(100).dynamicTests { testCase =>
      withPopulatedScope(testCase) { scope =>
        val allIds = testCase.recordingsGroupedById.map(_.historyId).toSet

        checkAcrossHistoryTypes(new HistoryTypeCheck {
          override def apply[AHistory <: History: TypeTag]: Unit = {
            val itemsFromWildcardQuery =
              scope.render(Bitemporal.wildcard[AHistory]()).toSet

            for (id <- allIds) {
              val itemsFromSpecificQuery =
                scope.render(Bitemporal.withId[AHistory](id)).toSet
              withClue(
                s"Specific query items ${itemsFromSpecificQuery
                    .map(_.asInstanceOf[ItemExtensionApi].uniqueItemSpecification)} " +
                  s"should be a subset of wildcard items ${itemsFromWildcardQuery
                      .map(_.asInstanceOf[ItemExtensionApi].uniqueItemSpecification)}"
              ) {
                assert(itemsFromSpecificQuery.subsetOf(itemsFromWildcardQuery))
              }
            }
          }
        })
      }
    }

  @TestFactory
  def aBitemporalQueryUsingAnIdShouldYieldItemsWhoseIdMatchesTheQuery()
      : DynamicTests =
    mixedScopeTestCaseTrials.withLimit(100).dynamicTests { testCase =>
      withPopulatedScope(testCase) { scope =>
        val idsInExistence =
          testCase.recordingsGroupedById
            .flatMap(_.thePartNoLaterThan(testCase.queryWhen))
            .map(_.historyId)
            .toSet

        checkAcrossHistoryTypes(new HistoryTypeCheck {
          override def apply[AHistory <: History: TypeTag]: Unit = {
            for (id <- idsInExistence) {
              val itemsFromSpecificQuery =
                scope.render(Bitemporal.withId[AHistory](id))
              for (item <- itemsFromSpecificQuery) {
                assert(item.id == id)
              }
            }
          }
        })
      }
    }

  @TestFactory
  def aBitemporalQueryUsingAnIdShouldYieldUniqueItems(): DynamicTests =
    mixedScopeTestCaseTrials.withLimit(100).dynamicTests { testCase =>
      withPopulatedScope(testCase) { scope =>
        val idsInExistence =
          testCase.recordingsGroupedById
            .flatMap(_.thePartNoLaterThan(testCase.queryWhen))
            .map(_.historyId)
            .toSet

        checkAcrossHistoryTypes(new HistoryTypeCheck {
          override def apply[AHistory <: History: TypeTag]: Unit = {
            for (id <- idsInExistence) {
              val itemsFromSpecificQuery =
                scope.render(Bitemporal.withId[AHistory](id))
              for ((item, group) <- itemsFromSpecificQuery.groupBy(identity)) {
                withClue(
                  s"More than one occurrence of item: $item with id: ${item.id}."
                ) {
                  assert(1 == group.size)
                }
              }
            }
          }
        })
      }
    }

  @TestFactory
  def aBitemporalQueryUsingAnIdShouldYieldTheSameIdentityWhenReplicatedInAQuery()
      : DynamicTests =
    mixedScopeTestCaseTrials.withLimit(100).dynamicTests { testCase =>
      withPopulatedScope(testCase) { scope =>
        val idsInExistence =
          testCase.recordingsGroupedById
            .flatMap(_.thePartNoLaterThan(testCase.queryWhen))
            .map(_.historyId)
            .toSet

        checkAcrossHistoryTypes(new HistoryTypeCheck {
          override def apply[AHistory <: History: TypeTag]: Unit = {
            for (id <- idsInExistence) {
              val bitemporalQueryOne = Bitemporal.withId[AHistory](id)
              val bitemporalQueryTwo = Bitemporal.withId[AHistory](id)
              val agglomeratedBitemporalQuery
                  : Bitemporal[(AHistory, AHistory)] =
                (bitemporalQueryOne, bitemporalQueryTwo)
                  .mapN((_: AHistory, _: AHistory))
              val numberOfItems =
                scope.numberOf(Bitemporal.withId[AHistory](id))
              val itemsFromAgglomeratedQuery =
                scope.render(agglomeratedBitemporalQuery).toSet
              val repeatedItemPairs =
                itemsFromAgglomeratedQuery.filter { case (lhs, rhs) =>
                  lhs eq rhs
                }
              withClue(
                s"Expected $numberOfItems repeated same-instance pairs, got: $repeatedItemPairs"
              ) {
                assert(numberOfItems == repeatedItemPairs.size)
              }
            }
          }
        })
      }
    }

  @TestFactory
  def bitemporalNumberOfShouldCountItemsYieldedByWithId(): DynamicTests =
    mixedScopeTestCaseTrials.withLimit(100).dynamicTests { testCase =>
      withPopulatedScope(testCase) { scope =>
        val allIds = testCase.recordingsGroupedById.map(_.historyId).toSet

        checkAcrossHistoryTypes(new HistoryTypeCheck {
          override def apply[AHistory <: History: TypeTag]: Unit = {
            for (id <- allIds) {
              val query = Bitemporal.withId[AHistory](id)
              assert(scope.render(query).toSet.size == scope.numberOf(query))
            }
          }
        })
      }
    }

  @TestFactory
  def bitemporalNoneShouldNotMatchAnything(): DynamicTests =
    mixedScopeTestCaseTrials.withLimit(100).dynamicTests { testCase =>
      withPopulatedScope(testCase) { scope =>
        assert(scope.render(Bitemporal.none[History]).isEmpty)
        assert(scope.numberOf(Bitemporal.none[History]) == 0)
      }
    }

  @TestFactory
  def aBitemporalQueryShouldIncludeInstancesOfSubtypes(): DynamicTests =
    mixedScopeTestCaseTrials.withLimit(100).dynamicTests { testCase =>
      withPopulatedScope(testCase) { scope =>
        def itemsFromWildcardQuery[AHistory <: History: TypeTag]: Set[AHistory] =
          scope.render(Bitemporal.wildcard[AHistory]()).toSet

        val allIds = testCase.recordingsGroupedById.map(_.historyId).toSet

        assert(
          itemsFromWildcardQuery[MoreSpecificFooHistory]
            .map(_.asInstanceOf[FooHistory])
            .subsetOf(itemsFromWildcardQuery[FooHistory])
        )
        assert(
          itemsFromWildcardQuery[FooHistory]
            .map(_.asInstanceOf[History])
            .subsetOf(itemsFromWildcardQuery[History])
        )

        for (id <- allIds) {
          def itemsFromQueryById[
              AHistory >: MoreSpecificFooHistory <: History: TypeTag
          ]: Set[AHistory] =
            scope.render(Bitemporal.withId[AHistory](id)).toSet

          assert(
            itemsFromQueryById[MoreSpecificFooHistory]
              .map(_.asInstanceOf[FooHistory])
              .subsetOf(itemsFromQueryById[FooHistory])
          )
          assert(
            itemsFromQueryById[FooHistory]
              .map(_.asInstanceOf[History])
              .subsetOf(itemsFromQueryById[History])
          )
        }
      }
    }

  @TestFactory
  def aBitemporalQueryShouldResultInReadOnlyItems(): DynamicTests =
    mixedScopeTestCaseTrials.withLimit(100).dynamicTests { testCase =>
      withPopulatedScope(testCase) { scope =>
        val allItemsFromWildcard =
          scope.render(Bitemporal.wildcard[History]()).toList
        val allIdsFromWildcard = allItemsFromWildcard.map(_.id).distinct

        def verifyReadOnly(item: History): Unit = {
          assertThrows(
            classOf[UnsupportedOperationException],
            () => item.shouldBeUnchanged = false
          )
          assertThrows(
            classOf[UnsupportedOperationException],
            () =>
              item match {
                case integerHistory: IntegerHistory =>
                  integerHistory.integerProperty =
                    integerHistory.integerProperty + 1
                case fooHistory: FooHistory =>
                  fooHistory.property1 = "Prohibited"
                case barHistory: BarHistory =>
                  barHistory.method1("No", 0)
              }
          )
          withClue(s"Item $item should remain unchanged") {
            assert(item.shouldBeUnchanged)
          }
        }

        allItemsFromWildcard.foreach(verifyReadOnly)
        for {
          id   <- allIdsFromWildcard
          item <- scope.render(Bitemporal.withId[History](id))
        } {
          verifyReadOnly(item)
        }
      }
    }
}
