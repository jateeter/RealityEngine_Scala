package com.realityengine.models

import com.realityengine.services.MachineLoader
import io.circe.parser.parse
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** RealityEngine_CI docs/FOLD_PLACEMENT.md "How a contribution is read", and
  * SURFACE_SPEC 1.6.0 "The comparator names, and what a load does with any
  * other".
  */
class CellReadAndComparatorNamesSpec extends AnyFlatSpec with Matchers {

  private val ifrs = Seq(0.0, 0.5, 1.0)
  private def bin(v: Seq[Vector[Double]], t: String) =
    OutputMergeTransformation.fold(v, t, None, ifrs, binary = true).get

  "The binary read" should "read 0 below 0.5 and 1 from 0.5, before every fold" in {
    bin(Seq(Vector(0.5, 0.49999, 0, 1)), "join") shouldBe Vector(1.0, 0, 0, 1)
    bin(Seq(Vector(0.5, 0, 0, 0), Vector(0, 1, 0, 0)), "join") shouldBe Vector(1.0, 1, 0, 0)
    bin(Seq(Vector(0.3, 0.5, 0, 0)), "or") shouldBe Vector(0.0, 1, 0, 0)
    bin(Seq(Vector(0.5, 0.4), Vector(1, 1)), "and") shouldBe Vector(1.0, 0)
    // NaN reads -1, the don't-care, and abstains (owner, 2026-12-14).
    bin(Seq(Vector(Double.NaN, 2)), "join") shouldBe Vector(-1.0, 1)
    bin(Seq(Vector(Double.NaN), Vector(1.0)), "and") shouldBe Vector(1.0)
    bin(Seq(Vector(Double.NaN), Vector(0.0)), "or") shouldBe Vector(0.0)
    bin(Seq(Vector(Double.NaN), Vector(Double.NaN)), "nor") shouldBe Vector(-1.0)
    OutputMergeTransformation.fold(Seq(Vector(2.0, 0)), "join", None, Seq(0.0, 2.0), binary = true).get shouldBe Vector(1.0, 0)
  }

  "The alphabet read" should "keep IFRS's three values" in {
    OutputMergeTransformation.fold(Seq(Vector(0.5, 0, 0, 0)), "join", None, ifrs).get shouldBe Vector(0.5, 0, 0, 0)
  }

  private def machine(read: String) =
    s"""{"version": "1.0.0", "machine": {"name": "R", "perceptualMapping": {"input": {"offset": 0, "length": 1}, "output": {"offset": 1, "length": 1}$read},
       |"sequences": [{"id": "s", "events": [{"id": "e", "isInitial": true, "elements": [{"value": 1}], "outputEvents": [{"id": "o", "vector": [0.5]}]}]}]}}""".stripMargin

  "outputCellRead" should "be read when declared and reported only then" in {
    val absent = MachineLoader.loadFromJson(machine(""))
    absent.perceptualMapping.get.outputCellRead shouldBe None
    absent.toJson.hcursor.downField("perceptualMapping").downField("outputCellRead").focus shouldBe None
    val binary = MachineLoader.loadFromJson(machine(""", "outputCellRead": "binary""""))
    binary.perceptualMapping.get.binaryRead shouldBe true
    binary.toJson.hcursor.downField("perceptualMapping").get[String]("outputCellRead") shouldBe Right("binary")
    binary.clone().perceptualMapping.get.binaryRead shouldBe true
    binary.deepClone().perceptualMapping.get.binaryRead shouldBe true
    val alphabet = MachineLoader.loadFromJson(machine(""", "outputCellRead": "alphabet""""))
    alphabet.perceptualMapping.get.binaryRead shouldBe false
    alphabet.toJson.hcursor.downField("perceptualMapping").get[String]("outputCellRead") shouldBe Right("alphabet")
  }

  it should "refuse any other name" in {
    for (bad <- Seq("\"Binary\"", "\"round\"", "1", "null"))
      an[IllegalArgumentException] should be thrownBy MachineLoader.loadFromJson(machine(s""", "outputCellRead": $bad"""))
  }

  "A load" should "warn once per distinct unimplemented comparator name and match an unknown one as gte" in {
    val doc = parse("""{"name": "W", "matchAlgorithm": "Custom", "sequences": [{"id": "s", "events": [
      {"id": "a", "isInitial": true, "elements": [{"value": 1, "comparatorType": "exact"}, {"value": 1, "comparatorType": "fuzzy"},
       {"value": 1, "comparatorType": "exact"}, {"value": 1, "comparatorType": "EQUALS"}]}]}]}""").toOption.get
    ComparatorType.warnings("W", doc.hcursor) shouldBe List(
      "comparator warning: machine W: matchAlgorithm \"Custom\" is not implemented; matched as equals",
      "comparator warning: machine W: comparatorType \"exact\" is unknown; matched as gte",
      "comparator warning: machine W: comparatorType \"fuzzy\" is unknown; matched as gte")
    val g = MachineLoader.loadFromJson("""{"version": "1.0.0", "machine": {"name": "G", "matchAlgorithm": "equals", "sequences": [{"id": "s", "events": [{"id": "a", "isInitial": true, "elements": [{"value": 1, "comparatorType": "fuzzy"}]}]}]}}""")
    g.getAllSequences.head.getAllVectors.head.match_(Vector(0.7)).matched shouldBe true
  }
}
