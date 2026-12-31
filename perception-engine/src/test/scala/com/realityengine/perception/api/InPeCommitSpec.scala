package com.realityengine.perception.api

import io.circe.Json
import io.circe.parser.parse
import io.circe.syntax._
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

/** The in-PE Ollama and OpenAI commits (RealityEngine_CI#916,
  * RealityEngine_Scala#233 item 3). They committed with no dispatchId and no
  * clock, so a completion the PE made for a record it holds had causedBy null.
  * The commit body now names the record at the top level, where the clock
  * lookup the completions route uses reads it.
  */
class InPeCommitSpec extends AnyWordSpec with Matchers {

  private val clock  = parse("""{"instance":"0193b2c4-0000-7000-8000-000000000001","lamport":100}""").toOption.get
  private val record = parse(
    s"""{"id":"dispatch-1","status":"recorded","correlationId":"c-1","envelopeId":"e-1","clock":${clock.noSpaces}}"""
  ).toOption.get
  private val ledger = Vector(parse("""{"id":"other"}""").toOption.get, record)

  "inPeCommitBody" should {
    "name the dispatch record at the top level, with its correlation and envelope" in {
      val b = PerceptionRoutes.inPeCommitBody("ollama", "nurse", "risk", Json.arr(0.5.asJson),
        Json.obj("model" -> "m".asJson), Some(record)).hcursor
      b.get[String]("dispatchId").toOption shouldBe Some("dispatch-1")
      b.get[String]("correlationId").toOption shouldBe Some("c-1")
      b.get[String]("envelopeId").toOption shouldBe Some("e-1")
      b.get[String]("sourceMappingId").toOption shouldBe Some("risk")
    }

    "name no dispatch without a record" in {
      val b = PerceptionRoutes.inPeCommitBody("openai", "openai", "risk", Json.arr(), Json.obj(), None)
      b.hcursor.downField("dispatchId").focus shouldBe None
    }

    "be one whose clock lookup finds the dispatch's clock" in {
      val b = PerceptionRoutes.inPeCommitBody("ollama", "nurse", "risk", Json.arr(), Json.obj(), Some(record))
      PerceptionRoutes.dispatchClockFor(b, ledger) shouldBe Some(clock)
    }
  }

  "dispatchClockFor" should {
    "be empty for an unknown, empty or absent dispatchId" in {
      PerceptionRoutes.dispatchClockFor(Json.obj("dispatchId" -> "none".asJson), ledger) shouldBe None
      PerceptionRoutes.dispatchClockFor(Json.obj("dispatchId" -> "".asJson), ledger) shouldBe None
      PerceptionRoutes.dispatchClockFor(Json.obj(), ledger) shouldBe None
    }

    "not read a dispatchId nested in metadata, which is where C++, Rust and Go had it" in {
      val nested = Json.obj("metadata" -> Json.obj("dispatchId" -> "dispatch-1".asJson))
      PerceptionRoutes.dispatchClockFor(nested, ledger) shouldBe None
    }
  }
}
