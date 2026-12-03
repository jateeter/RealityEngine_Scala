package com.realityengine

import akka.http.scaladsl.model.{ContentTypes, HttpEntity, StatusCodes}
import akka.http.scaladsl.testkit.ScalatestRouteTest
import com.realityengine.api.Routes
import com.realityengine.engine._
import com.realityengine.logging.AuditConfig
import com.realityengine.services.VectorStore
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** A body that is not valid JSON is 400 in the error envelope, not akka-http's
  * plain text (SURFACE_SPEC.md "Error envelope", RealityEngine_CI#691, #202). */
class MalformedJsonBodySpec extends AnyFlatSpec with Matchers with ScalatestRouteTest {
  private val engine     = new RealityEngine(new VectorStore())
  private val testRoutes = new Routes(engine, new PerceptualSpaceRuntime(), AuditConfig(enabled = false, level = 0, service = "malformed-json-test")).routes

  for (bad <- Seq("{nope", "[1,", "hello")) {
    s"POST /api/perceive with $bad" should "answer 400 with the error envelope" in {
      Post("/api/perceive", HttpEntity(ContentTypes.`application/json`, bad)) ~> testRoutes ~> check {
        status shouldBe StatusCodes.BadRequest
        contentType shouldBe ContentTypes.`application/json`
        responseAs[String] should startWith("{\"error\":\"invalid JSON body: ")
      }
    }
  }

  "A rejection other than a malformed body" should "keep the default answer" in {
    // akka-http's default for this request (405 here, from the method
    // rejections it collected), never the malformed-body envelope.
    Get("/api/no-such-route") ~> testRoutes ~> check {
      status should not be StatusCodes.BadRequest
      responseAs[String] should not include "invalid JSON body"
    }
  }
}
