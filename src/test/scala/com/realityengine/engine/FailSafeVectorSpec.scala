package com.realityengine.engine

import akka.http.scaladsl.model.{ContentTypes, HttpEntity, StatusCodes}
import akka.http.scaladsl.testkit.ScalatestRouteTest
import com.realityengine.api.Routes
import com.realityengine.logging.AuditConfig
import com.realityengine.services.VectorStore
import io.circe.parser.parse
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class FailSafeVectorSpec extends AnyFlatSpec with Matchers with ScalatestRouteTest {

  private def fixture = {
    val vectorStore  = new VectorStore()
    val engine       = new RealityEngine(vectorStore)
    val spaceRuntime = new PerceptualSpaceRuntime(32)
    val auditCfg     = AuditConfig(enabled = false, level = 0, service = "failsafe-test")
    (engine, spaceRuntime, new Routes(engine, spaceRuntime, auditCfg).routes)
  }

  private def jsonEntity(raw: String) = HttpEntity(ContentTypes.`application/json`, raw)

  "GOV-R25 s_safe failsafe routes" should "configure, auto-trigger, override OSRE, release, and reset" in {
    val (_, _, routes) = fixture

    // 1. Default unconfigured state.
    Get("/api/engine/failsafe") ~> routes ~> check {
      status shouldBe StatusCodes.OK
      val doc = parse(responseAs[String]).toOption.get.hcursor
      doc.get[Boolean]("configured").toOption shouldBe Some(false)
      doc.get[Boolean]("active").toOption shouldBe Some(false)
      doc.get[Boolean]("engineFailSafeVectorAsserted").toOption shouldBe Some(false)
    }

    // 2. Activating unconfigured returns 409.
    Post("/api/engine/failsafe/activate") ~> routes ~> check {
      status shouldBe StatusCodes.Conflict
    }

    // 3. Invalid key returns 400.
    Put("/api/engine/failsafe", jsonEntity("""{"failSafeVector":{"bad":1.0}}""")) ~> routes ~> check {
      status shouldBe StatusCodes.BadRequest
    }

    // 4. Register trigger machine: input cell 0 == 1.0 -> outputs [1.0, 1.0] at cells 10..11.
    val machineJson =
      """{
        |  "version": "1.0.0",
        |  "machine": {
        |    "id": "M_TRIG", "name": "M_TRIG", "arbiterRule": "PASSTHROUGH",
        |    "matchAlgorithm": "equals", "outputMergeTransformation": "or",
        |    "perceptualMapping": {
        |      "input": { "offset": 0, "length": 1 },
        |      "output": { "offset": 10, "length": 2 }
        |    },
        |    "sequences": [{
        |      "id": "s1", "name": "s1", "schemaVersion": "1.0",
        |      "events": [{
        |        "id": "e0", "isInitial": true,
        |        "elements": [{ "value": 1.0, "comparatorType": "equals" }],
        |        "nextEventIds": [],
        |        "outputEvents": [{ "id": "o0", "vector": [1.0, 1.0] }]
        |      }]
        |    }]
        |  }
        |}""".stripMargin
    Post("/api/machines", jsonEntity(machineJson)) ~> routes ~> check {
      assert(status == StatusCodes.OK || status == StatusCodes.Created)
    }

    // 5. Configure s_safe: trigger cell 10, override cell 11 = 0.0, assert cell 20 = 1.0.
    Put("/api/engine/failsafe", jsonEntity("""{"triggerCells":[10,10],"failSafeVector":{"11":0.0,"20":1.0}}""")) ~> routes ~> check {
      status shouldBe StatusCodes.OK
      val doc = parse(responseAs[String]).toOption.get.hcursor
      doc.get[Boolean]("configured").toOption shouldBe Some(true)
      doc.get[Boolean]("active").toOption shouldBe Some(false)
      doc.get[Vector[Int]]("triggerCells").toOption shouldBe Some(Vector(10))
    }

    // 6. Step 0 triggers cell 10 -> auto-activates s_safe -> OSRE(0) has cell 10=1, cell 20=1, NOT cell 11!
    Post("/api/perceive", jsonEntity("""{"vector":[1.0]}""")) ~> routes ~> check {
      status shouldBe StatusCodes.OK
    }
    Get("/api/engine/failsafe") ~> routes ~> check {
      status shouldBe StatusCodes.OK
      val doc = parse(responseAs[String]).toOption.get.hcursor
      doc.get[Boolean]("active").toOption shouldBe Some(true)
      doc.get[String]("reason").toOption shouldBe Some("trigger-cell:10")
      doc.get[Int]("activatedAtStep").toOption shouldBe Some(0)
      doc.get[Boolean]("engineFailSafeVectorAsserted").toOption shouldBe Some(true)
    }
    Get("/api/engine/steps/0/pair") ~> routes ~> check {
      status shouldBe StatusCodes.OK
      val doc = parse(responseAs[String]).toOption.get.hcursor
      val nonZero = doc.downField("osre").downField("nonZero").as[Vector[io.circe.Json]].toOption.get
      val map = nonZero.map { j =>
        j.hcursor.get[Int]("index").toOption.get -> j.hcursor.get[Double]("value").toOption.get
      }.toMap
      map.get(10) shouldBe Some(1.0)
      map.get(11) shouldBe None
      map.get(20) shouldBe Some(1.0)
    }

    // 7. Release deactivates while preserving config.
    Post("/api/engine/failsafe/release") ~> routes ~> check {
      status shouldBe StatusCodes.OK
      val doc = parse(responseAs[String]).toOption.get.hcursor
      doc.get[Boolean]("active").toOption shouldBe Some(false)
      doc.get[Boolean]("configured").toOption shouldBe Some(true)
    }

    // 8. Manual activate + reset deactivates while preserving config.
    Post("/api/engine/failsafe/activate", jsonEntity("""{"reason":"operator"}""")) ~> routes ~> check {
      status shouldBe StatusCodes.OK
      val doc = parse(responseAs[String]).toOption.get.hcursor
      doc.get[Boolean]("active").toOption shouldBe Some(true)
      doc.get[String]("reason").toOption shouldBe Some("operator")
    }
    Post("/api/engine/reset") ~> routes ~> check {
      status shouldBe StatusCodes.OK
    }
    Get("/api/engine/failsafe") ~> routes ~> check {
      status shouldBe StatusCodes.OK
      val doc = parse(responseAs[String]).toOption.get.hcursor
      doc.get[Boolean]("active").toOption shouldBe Some(false)
      doc.get[Boolean]("configured").toOption shouldBe Some(true)
    }
  }
}
