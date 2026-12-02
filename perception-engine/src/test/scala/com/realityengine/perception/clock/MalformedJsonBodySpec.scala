package com.realityengine.perception.clock

import akka.http.scaladsl.model.{ContentTypes, HttpEntity, StatusCodes}
import akka.http.scaladsl.server.Directives._
import akka.http.scaladsl.testkit.ScalatestRouteTest
import de.heikoseeberger.akkahttpcirce.FailFastCirceSupport._
import io.circe.Json
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** The PE's server directive answers a body that is not valid JSON with 400 in
  * the error envelope (SURFACE_SPEC.md "Error envelope", RealityEngine_CI#691,
  * Scala#202). The route is shaped like the PE's: entity(as[Json]). */
class MalformedJsonBodySpec extends AnyFlatSpec with Matchers with ScalatestRouteTest {
  private val route = ParticipantClock.directive(
    path("api" / "signals") { post { entity(as[Json]) { _ => complete(Json.obj("ok" -> Json.True)) } } })

  for (bad <- Seq("{nope", "[1,", "hello")) {
    s"POST /api/signals with $bad" should "answer 400 with the error envelope" in {
      Post("/api/signals", HttpEntity(ContentTypes.`application/json`, bad)) ~> route ~> check {
        status shouldBe StatusCodes.BadRequest
        contentType shouldBe ContentTypes.`application/json`
        val body = responseAs[Json]
        body.asObject.map(_.keys.toList) shouldBe Some(List("error"))
        body.hcursor.get[String]("error").toOption.get should startWith("invalid JSON body: ")
      }
    }
  }

  "A valid body" should "still reach the route" in {
    Post("/api/signals", HttpEntity(ContentTypes.`application/json`, "{}")) ~> route ~> check {
      status shouldBe StatusCodes.OK
    }
  }
}
