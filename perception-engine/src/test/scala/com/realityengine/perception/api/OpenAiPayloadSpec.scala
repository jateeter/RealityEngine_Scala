package com.realityengine.perception.api

import io.circe.Json
import io.circe.parser.parse
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

/** SURFACE_SPEC.md § Integrations, "Structured output follows the Ollama
  * route's rule" (RealityEngine_CI#693, RealityEngine_Scala#204). The route
  * built a json_schema text format for every model, which the universe model
  * on Ollama's MLX runner refuses ("structured output is unavailable").
  */
class OpenAiPayloadSpec extends AnyWordSpec with Matchers {
  private def body(s: String): Json = parse(s).fold(throw _, identity)
  private val schema   = Json.obj("format" -> Json.obj("type" -> Json.fromString("json_schema")))
  private val contract = "\n\nRespond with ONLY one JSON object, with no prose and no markdown fences, that has exactly these keys"

  private def payload(b: String, model: String): Json =
    PerceptionRoutes.openAiPayload(body(b), model, "input", "m", "a", textFormat = schema, contract = contract)

  private def text(p: Json) = p.hcursor.downField("text").focus
  private def instructions(p: Json) = p.hcursor.get[String]("instructions").toOption.get

  "openAiPayload" should {
    "send nemotron-3-nano no text.format and the completion contract at the end of its instructions" in {
      val p = payload("{}", "nemotron-3-nano:4b-mlx")
      text(p) shouldBe None
      instructions(p) shouldBe PerceptionRoutes.OpenAiInstructions + contract
    }

    "keep the strict json_schema, and no contract, for a model that takes one" in {
      val p = payload("{}", "gemma3:4b")
      text(p) shouldBe Some(schema)
      instructions(p) shouldBe PerceptionRoutes.OpenAiInstructions
    }

    "let an explicit responseFormatMode win" in {
      text(payload("""{"responseFormatMode":"json-object"}""", "nemotron-3-nano:4b-mlx")).flatMap(
        _.hcursor.downField("format").get[String]("type").toOption) shouldBe Some("json_object")
      text(payload("""{"responseFormatMode":"json-schema"}""", "nemotron-3-nano:4b-mlx")) shouldBe Some(schema)
    }

    "let the request's own text win" in {
      text(payload("""{"text":{"format":{"type":"text"}}}""", "nemotron-3-nano:4b-mlx")) shouldBe
        Some(body("""{"format":{"type":"text"}}"""))
    }

    "append the contract to the request's own instructions" in {
      instructions(payload("""{"instructions":"Be brief."}""", "nemotron-3-nano")) shouldBe "Be brief." + contract
    }
  }
}
