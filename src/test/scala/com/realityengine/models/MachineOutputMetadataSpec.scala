package com.realityengine.models

import io.circe.Json
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** RealityEngine_Scala#248 (owner ruling, 2026-12-03): the pick's metadata is
  * exactly what C++ and LSP emit, `arbiter`, `combinedFrom` and `sources`, and
  * the followers track it. This runtime added `descriptions` here, and its
  * engine tagged the pick with five keys more; the machine-output parity stage
  * (RealityEngine_CI#955) compares the pick's metadata field by field, so that
  * held it at 13 of 79 sequences. */
class MachineOutputMetadataSpec extends AnyFlatSpec with Matchers {

  private def out(id: String, description: String): OutputVector =
    OutputVector(id = id, vector = Vector(1.0, 0.0),
                 metadata = Map("description" -> Json.fromString(description)),
                 timestamp = 0L, provenance = List(s"in-$id"))

  private val decision = {
    val a = new OutputArbiter()
    a.setRule(ArbiterRule.PASSTHROUGH)
    a.arbitrate(Map(
      "seq-a" -> List(out("out-a", "SIGNING_COMPLETE")),
      "seq-b" -> List(out("out-b", "SIGNING_STALLED"))), totalSequences = 2)
  }

  "the arbiter's pick" should "carry exactly arbiter, combinedFrom and sources" in {
    val meta = decision.machineOutput.map(_.metadata).getOrElse(fail("no pick"))
    meta.keySet shouldBe Set("arbiter", "combinedFrom", "sources")
    meta("arbiter") shouldBe Json.True
    meta("combinedFrom") shouldBe Json.fromInt(2)
    meta("sources") shouldBe Json.arr(Json.fromString("out-a"), Json.fromString("out-b"))
  }

  it should "not fold its members' descriptions into its own metadata" in {
    decision.machineOutput.flatMap(_.metadata.get("descriptions")) shouldBe None
  }

  it should "carry every asserting member in assertedOutputs in canonical fold order (#164 Reading 2)" in {
    val members = decision.machineOutput.map(_.assertedOutputs).getOrElse(fail("no pick"))
    members.map(_.outputVectorId) shouldBe List("out-a", "out-b")
    members.map(_.vector) shouldBe List(Vector(1.0, 0.0), Vector(1.0, 0.0))
    members.map(_.provenance) shouldBe List(List("in-out-a"), List("in-out-b"))
  }
}
