package com.realityengine.perception.api

import akka.actor.ActorRef
import akka.http.scaladsl.model.{ContentTypes, HttpEntity, StatusCodes}
import akka.http.scaladsl.testkit.ScalatestRouteTest
import com.realityengine.perception.engine.PerceptionEngine
import com.realityengine.perception.logging.AuditConfig
import com.realityengine.perception.store.SourceStore
import io.circe.parser.parse
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.nio.file.Files

/** `POST /api/reset` with optional `clearAudit` (SURFACE_SPEC.md;
  * RealityEngine_CI#1025).
  *
  * Absent or false, the dispatch and localAI invocation ledgers survive the
  * reset. True (via query `?clearAudit=true|1` or JSON body `{"clearAudit": true}`)
  * empties both so a caller (such as a live runtime trace) gets a clean floor.
  */
class ResetClearAuditSpec extends AnyWordSpec with Matchers with ScalatestRouteTest {

  private def buildRoutes(): PerceptionRoutes = {
    val tmpDir = Files.createTempDirectory("pe-reset-clear-audit-")
    val store = new SourceStore(tmpDir.resolve("sources.json").toString)
    val engine = new PerceptionEngine(64)
    val audit = AuditConfig(enabled = false, level = 0, service = "perception-engine")
    new PerceptionRoutes(
      engine = engine,
      store = store,
      broadcastActor = system.deadLetters,
      realityEngineUrl = "https://127.0.0.1:1",
      auditCfg = audit,
    )
  }

  private def jsonOf(raw: String) = parse(raw).toOption.get

  "POST /api/reset" should {
    "preserve ledgers by default and empty them when clearAudit=true" in {
      val routes = buildRoutes().routes

      // Refused localAI invoke populates GET /api/integrations/localai/ledger
      // without requiring an upstream provider.
      Post(
        "/api/integrations/localai/invoke",
        HttpEntity(ContentTypes.`application/json`, """{"endpoint":"/v1/models","method":"GET"}"""),
      ) ~> routes ~> check {
        status shouldBe StatusCodes.Forbidden
      }

      Get("/api/integrations/localai/ledger") ~> routes ~> check {
        status shouldBe StatusCodes.OK
        jsonOf(responseAs[String]).hcursor.downField("records").as[List[io.circe.Json]].toOption.get should have size 1
      }

      // Plain reset (no body) preserves ledgers and reports auditCleared=false.
      Post("/api/reset") ~> routes ~> check {
        status shouldBe StatusCodes.OK
        val c = jsonOf(responseAs[String]).hcursor
        c.get[Boolean]("success") shouldBe Right(true)
        c.get[Boolean]("auditCleared") shouldBe Right(false)
      }

      Get("/api/integrations/localai/ledger") ~> routes ~> check {
        status shouldBe StatusCodes.OK
        jsonOf(responseAs[String]).hcursor.downField("records").as[List[io.circe.Json]].toOption.get should have size 1
      }

      // Query clearAudit=true empties both ledgers.
      Post("/api/reset?clearAudit=true") ~> routes ~> check {
        status shouldBe StatusCodes.OK
        val c = jsonOf(responseAs[String]).hcursor
        c.get[Boolean]("success") shouldBe Right(true)
        c.get[Boolean]("auditCleared") shouldBe Right(true)
      }

      Get("/api/integrations/localai/ledger") ~> routes ~> check {
        status shouldBe StatusCodes.OK
        jsonOf(responseAs[String]).hcursor.downField("records").as[List[io.circe.Json]].toOption.get shouldBe empty
      }

      Get("/api/dispatch/ledger") ~> routes ~> check {
        status shouldBe StatusCodes.OK
        jsonOf(responseAs[String]).hcursor.downField("records").as[List[io.circe.Json]].toOption.get shouldBe empty
      }

      // JSON body {"clearAudit": true} clears as well.
      Post(
        "/api/integrations/localai/invoke",
        HttpEntity(ContentTypes.`application/json`, """{"endpoint":"/v1/models","method":"GET"}"""),
      ) ~> routes ~> check {
        status shouldBe StatusCodes.Forbidden
      }

      Post(
        "/api/reset",
        HttpEntity(ContentTypes.`application/json`, """{"clearAudit":true}"""),
      ) ~> routes ~> check {
        status shouldBe StatusCodes.OK
        val c = jsonOf(responseAs[String]).hcursor
        c.get[Boolean]("auditCleared") shouldBe Right(true)
      }

      Get("/api/integrations/localai/ledger") ~> routes ~> check {
        status shouldBe StatusCodes.OK
        jsonOf(responseAs[String]).hcursor.downField("records").as[List[io.circe.Json]].toOption.get shouldBe empty
      }
    }
  }
}
