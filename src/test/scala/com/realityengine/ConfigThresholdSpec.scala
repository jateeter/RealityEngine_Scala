package com.realityengine

import akka.http.scaladsl.model.StatusCodes
import akka.http.scaladsl.testkit.ScalatestRouteTest
import com.realityengine.api.Routes
import com.realityengine.engine._
import com.realityengine.logging.AuditConfig
import com.realityengine.services.VectorStore
import io.circe.parser.parse
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/**
 * SURFACE_SPEC.md § PUT /api/config/threshold and § GET /api/config
 * (RealityEngine_CI#674, RealityEngine_Scala#199). The route echoed its
 * parameter (default 0.5) and stored nothing, and GET reported a constant 0.5,
 * so a PUT then a GET read 0.5 whatever was written.
 */
class ConfigThresholdSpec extends AnyFlatSpec with Matchers with ScalatestRouteTest {

  private val auditCfg   = AuditConfig(enabled = false, level = 0, service = "config-threshold-test")
  private def freshRoutes =
    new Routes(new RealityEngine(new VectorStore()), new PerceptualSpaceRuntime(), auditCfg).routes

  private def field(body: String, key: String): Double =
    parse(body).toOption.get.hcursor.get[Double](key).toOption.get

  private def reported(r: akka.http.scaladsl.server.Route): Double =
    Get("/api/config") ~> r ~> check {
      status shouldBe StatusCodes.OK
      field(responseAs[String], "matchThreshold")
    }

  "PUT /api/config/threshold" should "store the value, and GET /api/config report it" in {
    val r = freshRoutes
    reported(r) shouldBe 0.5
    Put("/api/config/threshold?threshold=0.7") ~> r ~> check {
      status shouldBe StatusCodes.OK
      field(responseAs[String], "threshold") shouldBe 0.7
    }
    reported(r) shouldBe 0.7
  }

  it should "change nothing and answer the current value when no parameter is given" in {
    val r = freshRoutes
    Put("/api/config/threshold?threshold=0.7") ~> r ~> check { status shouldBe StatusCodes.OK }
    Put("/api/config/threshold") ~> r ~> check {
      status shouldBe StatusCodes.OK
      field(responseAs[String], "threshold") shouldBe 0.7
    }
    reported(r) shouldBe 0.7
  }

  it should "refuse a non-number with 400 {error} and change nothing" in {
    val r = freshRoutes
    Put("/api/config/threshold?threshold=0.7") ~> r ~> check { status shouldBe StatusCodes.OK }
    for (bad <- Seq("high", "0.7abc", "NaN", "Infinity", "1e999", "0x1p3", "1d")) {
      Put(s"/api/config/threshold?threshold=$bad") ~> r ~> check {
        withClue(s"threshold=$bad: ") {
          status shouldBe StatusCodes.BadRequest
          parse(responseAs[String]).toOption.get.hcursor.get[String]("error").toOption shouldBe
            Some("threshold must be a number")
        }
      }
    }
    reported(r) shouldBe 0.7
  }

  "Routes.parseFiniteNumber" should "accept decimal numbers only" in {
    Routes.parseFiniteNumber("0.7") shouldBe Some(0.7)
    Routes.parseFiniteNumber("-1e-3") shouldBe Some(-1e-3)
    Routes.parseFiniteNumber("1.") shouldBe Some(1.0)
    Seq("", " 0.7", "0.7 ", ".", "e3", "+").foreach(t => Routes.parseFiniteNumber(t) shouldBe None)
  }
}
