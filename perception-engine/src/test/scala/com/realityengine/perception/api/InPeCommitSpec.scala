package com.realityengine.perception.api

import akka.http.scaladsl.testkit.ScalatestRouteTest
import com.realityengine.perception.engine.PerceptionEngine
import com.realityengine.perception.logging.AuditConfig
import com.realityengine.perception.store.SourceStore
import io.circe.Json
import io.circe.parser.parse
import io.circe.syntax._
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.nio.file.Files

/** The in-PE Ollama and OpenAI commits (RealityEngine_CI#916,
  * RealityEngine_Scala#233 item 3). They committed with no dispatchId and no
  * clock, so a completion the PE made for a record it holds had causedBy null.
  * The commit now names the record the route resolved and carries its clock.
  */
class InPeCommitSpec extends AnyWordSpec with Matchers with ScalatestRouteTest {

  // Minted by the PE's own clock, as a stored dispatch record's clock is.
  private val clock  = com.realityengine.perception.clock.ParticipantClock.event()
  private val record = parse(
    s"""{"id":"dispatch-1","status":"recorded","correlationId":"c-1","envelopeId":"e-1","clock":${clock.noSpaces}}"""
  ).toOption.get
  private val ledger  = Vector(parse("""{"id":"other"}""").toOption.get, record)
  private val mapping = parse(
    """{"sensorId":"agent.nurse.completion","region":{"offset":0,"length":1},"extract":{"type":"json","pointers":["/risk"]}}"""
  ).toOption.get
  private val resolve: Json => Either[String, CompletionResolution.Target] =
    CompletionResolution.resolve(_, Map("risk" -> mapping).get)

  private def routes(): PerceptionRoutes = {
    val tmp = Files.createTempDirectory("pe-in-pe-commit-")
    new PerceptionRoutes(
      engine = new PerceptionEngine(16),
      store = new SourceStore(tmp.resolve("sources.json").toString),
      broadcastActor = system.deadLetters,
      realityEngineUrl = "https://127.0.0.1:1",
      auditCfg = AuditConfig(enabled = false, level = 0, service = "perception-engine"),
    )
  }

  private def commit(r: PerceptionRoutes, body: Json, rec: Option[Json] = Some(record), smId: String = "risk") =
    r.commitDispatchCompletion("ollama", "nurse", smId, body, Json.obj("risk" -> 0.3.asJson), Some(mapping),
      Json.obj("model" -> "m".asJson), rec, resolve)

  "commitDispatchCompletion" should {
    "commit the caller's values, caused by the dispatch record's clock, with a later clock of its own" in {
      val result = commit(routes(), Json.obj("dispatchId" -> "dispatch-1".asJson, "values" -> Json.arr(0.5.asJson)))
      val (committed, ingested, completion) = result.toOption.get
      committed shouldBe true
      val c = completion.hcursor.downField("completion")
      c.downField("causedBy").focus shouldBe Some(clock)
      c.downField("clock").get[String]("instance") shouldBe clock.hcursor.get[String]("instance")
      c.downField("clock").get[Long]("lamport").toOption.get should be > clock.hcursor.get[Long]("lamport").toOption.get
      c.get[String]("correlationId").toOption shouldBe Some("c-1")
      c.get[String]("envelopeId").toOption shouldBe Some("e-1")
      ingested.hcursor.downField("body").get[Vector[Double]]("values").toOption shouldBe Some(Vector(0.5))
    }

    "read the reply's content when no values are given" in {
      val (_, ingested, _) = commit(routes(), Json.obj("dispatchId" -> "dispatch-1".asJson)).toOption.get
      ingested.hcursor.downField("body").get[Vector[Double]]("values").toOption shouldBe Some(Vector(0.3))
    }

    "name no dispatch, and so carry no causedBy, without a record" in {
      val (_, _, completion) = commit(routes(), Json.obj("values" -> Json.arr(1.asJson)), rec = None).toOption.get
      completion.hcursor.downField("completion").downField("causedBy").focus shouldBe Some(Json.Null)
    }

    "commit nothing on commitCompletion false, or without a mapping, as C++" in {
      val optOut = Json.obj("commitCompletion" -> false.asJson, "values" -> Json.arr("x".asJson))
      commit(routes(), optOut) shouldBe Right((false, Json.Null, Json.Null))
      commit(routes(), Json.obj("values" -> Json.arr(1.asJson)), smId = "") shouldBe Right((false, Json.Null, Json.Null))
    }

    "refuse values that are not finite numbers, rather than commit a default" in {
      commit(routes(), Json.obj("values" -> Json.arr(Json.False, "x".asJson))) shouldBe
        Left("provider completion value is not a finite number")
    }
  }

  "dispatchRecordFor" should {
    "take dispatchId, else the id alias, trimmed, as the OpenAI route validates them" in {
      PerceptionRoutes.dispatchRecordFor(Json.obj("dispatchId" -> "dispatch-1".asJson), ledger) shouldBe Some(record)
      PerceptionRoutes.dispatchRecordFor(Json.obj("id" -> " dispatch-1 ".asJson), ledger) shouldBe Some(record)
      PerceptionRoutes.dispatchRecordFor(Json.obj("id" -> "none".asJson), ledger) shouldBe None
    }
  }

  "dispatchClockFor" should {
    "read only a top-level dispatchId: on a completion, id is the completion's own" in {
      PerceptionRoutes.dispatchClockFor(Json.obj("dispatchId" -> "dispatch-1".asJson), ledger) shouldBe Some(clock)
      PerceptionRoutes.dispatchClockFor(Json.obj("id" -> "dispatch-1".asJson), ledger) shouldBe None
      PerceptionRoutes.dispatchClockFor(Json.obj("metadata" -> Json.obj("dispatchId" -> "dispatch-1".asJson)), ledger) shouldBe None
    }
  }

  "validateCompletionValues" should {
    "read numbers, booleans and numeric strings as C++ does, and refuse the rest" in {
      PerceptionRoutes.validateCompletionValues(Json.arr(1.asJson, true.asJson, " 2.5".asJson, "1e-2".asJson)) shouldBe
        Right(Vector(1.0, 1.0, 2.5, 0.01))
      PerceptionRoutes.validateCompletionValues(Json.obj()) shouldBe Left("provider completion values must be an array")
      PerceptionRoutes.validateCompletionValues(Json.arr("5x".asJson)).isLeft shouldBe true
      PerceptionRoutes.validateCompletionValues(Json.arr(Json.Null)).isLeft shouldBe true
    }
  }
}
