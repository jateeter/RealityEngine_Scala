package com.realityengine

import akka.http.scaladsl.model.StatusCodes
import akka.http.scaladsl.testkit.ScalatestRouteTest
import com.realityengine.api.Routes
import com.realityengine.engine._
import com.realityengine.logging.AuditConfig
import com.realityengine.services.VectorStore
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class CorsSpec extends AnyFlatSpec with Matchers with ScalatestRouteTest {

  // ScalatestRouteTest provides implicit system (ActorSystem) and executor (ExecutionContext).
  private val vectorStore = new VectorStore()
  private val engine      = new RealityEngine(vectorStore)
  private val spaceRuntime   = new PerceptualSpaceRuntime()
  private val auditCfg    = AuditConfig(enabled = false, level = 0, service = "cors-test")
  private val testRoutes  = new Routes(engine, spaceRuntime, auditCfg).routes

  "OPTIONS preflight" should "return 204 with CORS headers" in {
    Options("/api/engine/stats") ~> testRoutes ~> check {
      status shouldBe StatusCodes.NoContent
      header("Access-Control-Allow-Origin").map(_.value) shouldBe Some("*")
      header("Access-Control-Allow-Methods") should be(defined)
      header("Access-Control-Allow-Headers") should be(defined)
    }
  }

  it should "return 204 for any API path" in {
    Options("/api/health") ~> testRoutes ~> check {
      status shouldBe StatusCodes.NoContent
    }
  }

  "GET /api/health" should "carry CORS headers and {status, timestamp, version} on a normal response" in {
    Get("/api/health") ~> testRoutes ~> check {
      status shouldBe StatusCodes.OK
      header("Access-Control-Allow-Origin").map(_.value) shouldBe Some("*")
      header("Access-Control-Allow-Methods") should be(defined)
      header("Access-Control-Allow-Headers") should be(defined)
      val body = io.circe.parser.parse(responseAs[String]).toOption.get.hcursor
      body.get[String]("status").toOption shouldBe Some("healthy")
      body.get[Long]("timestamp").toOption.exists(_ > 0L) shouldBe true
      body.get[String]("version").toOption.exists(_.nonEmpty) shouldBe true
    }
  }

  "GET /api/engine/stats" should "carry CORS headers" in {
    Get("/api/engine/stats") ~> testRoutes ~> check {
      status shouldBe StatusCodes.OK
      header("Access-Control-Allow-Origin").map(_.value) shouldBe Some("*")
    }
  }
}
