package com.realityengine.perception.api

import akka.http.scaladsl.model.{ContentTypes, HttpEntity, StatusCodes}
import akka.http.scaladsl.server.Route
import akka.http.scaladsl.testkit.ScalatestRouteTest
import com.realityengine.perception.engine.PerceptionEngine
import com.realityengine.perception.logging.AuditConfig
import com.realityengine.perception.store.SourceStore
import io.circe.Json
import io.circe.parser.parse
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import sttp.client3.testing.SttpBackendStub

import java.nio.file.Files

/** The Ollama and OpenAI dispatch routes, end to end through HTTP
  * (RealityEngine_CI#916). The providers are sttp's in-memory stub, so nothing
  * listens and nothing leaves the process; the source mapping comes from a
  * temporary integrations file.
  */
class InPeCommitRoutesSpec extends AnyWordSpec with Matchers with ScalatestRouteTest {

  private val provider = SttpBackendStub.synchronous
    .whenRequestMatches(_.uri.path.endsWith(List("api", "chat")))
    .thenRespond("""{"created_at":"2026-12-30T00:00:00Z","message":{"role":"assistant","content":"{\"risk\": 0.3}"}}""")
    .whenRequestMatches(_.uri.path.endsWith(List("responses")))
    .thenRespond("""{"id":"resp_1","status":"completed","output_text":"{\"risk\": 0.8}"}""")

  private def build(engine: PerceptionEngine = new PerceptionEngine(16)): (PerceptionRoutes, Route, Json) = {
    val tmp = Files.createTempDirectory("pe-in-pe-commit-routes-")
    val cfg = tmp.resolve("integrations.json")
    Files.writeString(cfg,
      """{"sourceMappings":[{"id":"agent-completion-risk","sensorIdTemplate":"agent.{agent}.completion",
        |"region":{"offset":0,"length":1},"extract":{"type":"json","pointers":["/risk"]}},
        |{"id":"no-region","sensorId":"agent.undeclared.completion","extract":{"type":"json","pointers":["/risk"]}}]}""".stripMargin)
    val r = new PerceptionRoutes(
      engine = engine,
      store = new SourceStore(tmp.resolve("sources.json").toString),
      broadcastActor = system.deadLetters,
      realityEngineUrl = "https://127.0.0.1:1",
      auditCfg = AuditConfig(enabled = false, level = 0, service = "perception-engine"),
      integrationsConfig = Some(cfg.toString),
      outboundBackend = Some(provider),
    )
    // A record as trigger dispatch stores it: the PE's own clock when it did.
    val clock  = com.realityengine.perception.clock.ParticipantClock.event()
    val record = parse(s"""{"id":"dispatch-1","status":"recorded","target":"nurse","correlationId":"c-1",
      |"envelopeId":"e-1","envelope":{},"clock":${clock.noSpaces}}""".stripMargin).toOption.get
    r.holdDispatchRecord(record)
    (r, r.routes, clock)
  }

  private def post(path: String, body: String) =
    Post(path, HttpEntity(ContentTypes.`application/json`, body))

  private def json(s: String) = parse(s).toOption.get

  "POST /api/integrations/{ollama,openai}/dispatch" should {
    for ((route, idKey) <- Seq("ollama" -> "dispatchId", "openai" -> "dispatchId", "ollama" -> "id", "openai" -> "id")) {
      s"commit $route's completion caused by the record named by $idKey" in {
        val (_, routes, clock) = build()
        post(s"/api/integrations/$route/dispatch", s"""{"$idKey":" dispatch-1 ","values":[0.5]}""") ~> routes ~> check {
          status shouldBe StatusCodes.OK
          val c = json(responseAs[String]).hcursor
          c.get[Boolean]("completionCommitted") shouldBe Right(true)
          val completion = c.downField("completion").downField("completion")
          completion.downField("causedBy").focus shouldBe Some(clock)
          completion.downField("clock").get[Long]("lamport").toOption.get should be >
            clock.hcursor.get[Long]("lamport").toOption.get
          completion.get[String]("correlationId") shouldBe Right("c-1")
          c.downField("record").downField("body").get[Vector[Double]]("values") shouldBe Right(Vector(0.5))
          // The record's target names the sensor, as on C++, not the provider.
          c.downField("record").get[String]("sensorId") shouldBe Right("agent.nurse.completion")
        }
      }
    }

    "refuse an unknown source mapping, 404, before the provider and whatever commitCompletion says" in {
      val (_, routes, _) = build()
      for (route <- Seq("ollama", "openai"); commit <- Seq("true", "false"))
        post(s"/api/integrations/$route/dispatch",
          s"""{"dispatchId":"dispatch-1","sourceMappingId":"nope","commitCompletion":$commit}""") ~> routes ~> check {
          status shouldBe StatusCodes.NotFound
          responseAs[String] should include("Unknown sourceMappingId")
        }
    }

    "fail the dispatch when the commit would write nothing, as C++ ingest_signal refuses it" in {
      val (_, routes, _) = build()
      for (route <- Seq("ollama", "openai")) {
        post(s"/api/integrations/$route/dispatch", """{"dispatchId":"dispatch-1","values":[]}""") ~> routes ~> check {
          status shouldBe StatusCodes.BadGateway
          responseAs[String] should include("non-empty")
        }
        post(s"/api/integrations/$route/dispatch",
          """{"dispatchId":"dispatch-1","sourceMappingId":"no-region","values":[0.5]}""") ~> routes ~> check {
          status shouldBe StatusCodes.BadGateway
          responseAs[String] should include("no sensor agent.undeclared.completion")
        }
      }
    }

    "fail the dispatch when another kind of source holds the sensor's id, so nothing was written" in {
      import com.realityengine.perception.models.{Region, SimPattern, SimulatedSourceConfig}
      val engine = new PerceptionEngine(16)
      engine.addSource(SimulatedSourceConfig("agent.nurse.completion", "squatter", Region(0, 1), active = true,
        SimPattern.Sine, 1.0, 1.0, 0.0))
      val (_, routes, _) = build(engine)
      for (route <- Seq("ollama", "openai"))
        post(s"/api/integrations/$route/dispatch", """{"dispatchId":"dispatch-1","values":[0.5]}""") ~> routes ~> check {
          status shouldBe StatusCodes.BadGateway
          responseAs[String] should include("was not written")
        }
    }

    "refuse a named record the ledger does not hold even when OpenAI is given its own input" in {
      val (_, routes, _) = build()
      post("/api/integrations/openai/dispatch", """{"dispatchId":"missing","input":"classify","values":[0.5]}""") ~> routes ~> check {
        status shouldBe StatusCodes.NotFound
      }
    }

    "read the provider's content when values is not an array, as C++" in {
      val (_, routes, _) = build()
      post("/api/integrations/ollama/dispatch", """{"dispatchId":"dispatch-1","values":null}""") ~> routes ~> check {
        status shouldBe StatusCodes.OK
        json(responseAs[String]).hcursor.downField("record").downField("body")
          .get[Vector[Double]]("values") shouldBe Right(Vector(0.3))
      }
    }

    "commit nothing on commitCompletion false" in {
      val (_, routes, _) = build()
      for (route <- Seq("ollama", "openai"))
        post(s"/api/integrations/$route/dispatch", """{"dispatchId":"dispatch-1","commitCompletion":false}""") ~> routes ~> check {
          status shouldBe StatusCodes.OK
          val c = json(responseAs[String]).hcursor
          c.get[Boolean]("completionCommitted") shouldBe Right(false)
          c.downField("completion").focus shouldBe Some(Json.Null)
        }
    }

    "fail the dispatch on values that are not finite numbers" in {
      val (_, routes, _) = build()
      for (route <- Seq("ollama", "openai"))
        post(s"/api/integrations/$route/dispatch", """{"dispatchId":"dispatch-1","values":[false,"x"]}""") ~> routes ~> check {
          status shouldBe StatusCodes.BadGateway
        }
    }

    "refuse a named record the ledger does not hold, 404, as C++" in {
      val (_, routes, _) = build()
      for (route <- Seq("ollama", "openai"))
        post(s"/api/integrations/$route/dispatch", """{"dispatchId":"none"}""") ~> routes ~> check {
          status shouldBe StatusCodes.NotFound
        }
    }
  }
}
