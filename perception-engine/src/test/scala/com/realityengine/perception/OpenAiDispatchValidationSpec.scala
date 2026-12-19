package com.realityengine.perception

import com.realityengine.perception.api.PerceptionRoutes
import io.circe.Json
import io.circe.parser.parse
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Request validation for `POST /api/integrations/openai/dispatch`
  * (RealityEngine_Scala#262).
  *
  * Malformed or empty dispatch bodies (`{}`) must be rejected with 400 before
  * calling the upstream OpenAI provider, instead of sending an empty request
  * and answering 502 Bad Gateway.
  */
class OpenAiDispatchValidationSpec extends AnyFlatSpec with Matchers {

  private def validate(raw: String) =
    PerceptionRoutes.validateOpenAiDispatch(parse(raw).toOption.get)

  "validateOpenAiDispatch" should "reject an empty JSON object" in {
    validate("{}").isLeft shouldBe true
  }

  it should "reject non-object JSON bodies" in {
    PerceptionRoutes.validateOpenAiDispatch(Json.arr()).isLeft shouldBe true
    PerceptionRoutes.validateOpenAiDispatch(Json.fromString("hello")).isLeft shouldBe true
  }

  it should "reject blank input and prompt when no dispatchId is present" in {
    validate("""{"input": "   ", "prompt": ""}""").isLeft shouldBe true
  }

  it should "accept a non-empty dispatchId" in {
    validate("""{"dispatchId": "disp-1"}""") shouldBe Right((Some("disp-1"), None))
  }

  it should "accept a fallback id field" in {
    validate("""{"id": "disp-2"}""") shouldBe Right((Some("disp-2"), None))
  }

  it should "accept a non-empty input or prompt" in {
    validate("""{"input": "summarize sensor state"}""") shouldBe Right((None, Some("summarize sensor state")))
    validate("""{"prompt": "analyze trigger"}""") shouldBe Right((None, Some("analyze trigger")))
  }
}
