package com.realityengine.models

import com.realityengine.services.{DontCareMisuse, MachineLoader}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/**
 * SURFACE_SPEC "A machine's alphabets" (RealityEngine_CI#1029): `{"value": -1}`
 * accepts every input cell before any comparator; misuse is refused like a
 * machine that is not disjoint. docs/FOLD_PLACEMENT.md: a chain fold reads each
 * contribution as the nearest member of the output alphabet
 * (RealityEngine_Machines#503).
 */
class DontCareSpec extends AnyFlatSpec with Matchers {

  // The RS flip-flop SET event with R as a don't care, under equals so that -1
  // read as a letter would never match.
  private val dontCareSet =
    """{"version": "1.0.0", "machine": {"name": "DC", "matchAlgorithm": "equals",
      |  "perceptualMapping": {"input": {"offset": 0, "length": 2}, "output": {"offset": 2, "length": 2}},
      |  "sequences": [{"id": "set", "events": [
      |    {"id": "e", "isInitial": true, "elements": [{"value": 1}, {"value": -1}],
      |     "outputEvents": [{"id": "o", "vector": [1, 0]}]}]}]}}""".stripMargin

  "A don't-care element" should "match any input value under every comparator" in {
    val m     = MachineLoader.loadFromJson(dontCareSet, Some("machine-dc"))
    val event = m.getAllSequences.head.getAllVectors.head
    event.elements(1).dontCare shouldBe true
    event.elements(0).dontCare shouldBe false
    val overrides = Seq(None, Some(ComparatorType.Equals), Some(ComparatorType.GTE),
      Some(ComparatorType.Threshold), Some(ComparatorType.Pattern))
    for (o <- overrides) {
      for (cell <- Seq(0.0, 1.0, 0.5, 7.0)) event.match_(Vector(1.0, cell), o).matched shouldBe true
      event.match_(Vector(0.0, 1.0), o).matched shouldBe false
    }
    m.outputAlphabet shouldBe Vector(0.0, 1.0)
  }

  it should "be refused when misused" in {
    val docs = Seq(
      """{"version": "1.0.0", "machine": {"name": "Bad", "sequences": [{"id": "s", "events": [{"id": "e", "isInitial": true, "elements": [{"value": -1, "threshold": 0.5}]}]}]}}""",
      """{"version": "1.0.0", "machine": {"name": "Bad", "sequences": [{"id": "s", "events": [{"id": "e", "isInitial": true, "elements": [{"value": -1, "comparatorType": "equals"}]}]}]}}""",
      """{"version": "1.0.0", "machine": {"name": "Bad", "sequences": [{"id": "s", "events": [{"id": "e", "isInitial": true, "elements": [{"value": 1}], "outputEvents": [{"id": "o", "vector": [1, -1]}]}]}]}}""")
    for (doc <- docs) {
      val refusal = intercept[DontCareMisuse](MachineLoader.loadFromJson(doc, Some("machine-bad")))
      refusal.machine shouldBe "Bad"
      refusal.events shouldBe List("e")
      refusal.error shouldBe "don't-care symbol misused"
    }
    MachineLoader.loadFromJson(
      """{"version": "1.0.0", "machine": {"name": "Ok", "sequences": [{"id": "s", "events": [{"id": "e", "isInitial": true, "elements": [{"value": -1.0, "metadata": {}}]}]}]}}""",
      Some("machine-ok"))
  }

  "A chain fold" should "read contributions as members of the output alphabet" in {
    val ifrs = Seq(0.0, 0.5, 1.0)
    OutputMergeTransformation.fold(Seq(Vector(0.5, 0, 0, 0)), "join", None, ifrs) shouldBe Some(Vector(0.5, 0, 0, 0))
    OutputMergeTransformation.fold(Seq(Vector(0.5, 0, 0, 0), Vector(0, 1.0, 0, 0)), "join", None, ifrs) shouldBe
      Some(Vector(0.5, 1.0, 0, 0))
    OutputMergeTransformation.fold(Seq(Vector(0.75)), "join", None, ifrs) shouldBe Some(Vector(1.0))
    OutputMergeTransformation.fold(Seq(Vector(1.0, 0, 2.9999999996, -1), Vector(1.0, 1, 1)), "join", None,
      Seq(0.0, 1, 2, 3)) shouldBe Some(Vector(1.0, 1, 3, 0))
  }
}
