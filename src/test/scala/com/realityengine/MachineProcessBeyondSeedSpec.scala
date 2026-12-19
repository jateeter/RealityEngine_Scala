package com.realityengine

import akka.http.scaladsl.model.{ContentTypes, HttpEntity, StatusCodes}
import akka.http.scaladsl.testkit.ScalatestRouteTest
import com.realityengine.api.Routes
import com.realityengine.engine._
import com.realityengine.logging.AuditConfig
import com.realityengine.models._
import com.realityengine.services.VectorStore
import io.circe.parser.parse
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Single-machine `POST /api/machines/:id/process` for a machine whose mapped
  * region lies beyond the default 7680 launch seed (RealityEngine_Scala#200).
  */
class MachineProcessBeyondSeedSpec extends AnyFlatSpec with Matchers with ScalatestRouteTest {

  private val engine       = new RealityEngine(new VectorStore(), universalDimension = 7680)
  private val spaceRuntime = new PerceptualSpaceRuntime(dimension = 7680)
  private val auditCfg     = AuditConfig(enabled = false, level = 0, service = "beyond-seed-test")
  private val testRoutes   = new Routes(engine, spaceRuntime, auditCfg).routes

  "POST /api/machines/:id/process" should "succeed for a machine mapped beyond the 7680 launch seed" in {
    val width   = 30
    val elements = Vector.fill(width)(VectorElement(value = 1.0, threshold = Some(0.5)))
    val initial  = new RealityEvent(elements, isInitial = true)
    initial.matchAlgorithm = ComparatorType.GTE
    initial.addOutputVector(OutputVector("out-1", Vector(1.0, 0.0), Map.empty, System.currentTimeMillis()))

    val seq = new CriticalEventSequence("seq-far")
    seq.addVector(initial)

    val machine = new Machine(
      name              = "Far Interconnect Machine",
      description       = "Mapped beyond the default 7680 launch seed",
      metadata          = Map.empty,
      arbiterRule       = ArbiterRule.PASSTHROUGH,
      perceptualMapping = Some(PerceptualMapping(RegionMapping(7690, width), RegionMapping(7740, 2))),
      id                = "machine-far-interconnect"
    )
    machine.matchAlgorithm = ComparatorType.GTE
    machine.addSequence(seq)

    engine.addMachine(machine)
    spaceRuntime.addMachine(machine)

    val payload = s"""{"inputEvent":[${Vector.fill(width)("1.0").mkString(",")}]}"""
    Post("/api/machines/machine-far-interconnect/process",
      HttpEntity(ContentTypes.`application/json`, payload)) ~> testRoutes ~> check {
      status shouldBe StatusCodes.OK
      val json = parse(responseAs[String]).toOption.get
      json.hcursor.downField("arbiterMetadata").get[Boolean]("shouldOutput").toOption shouldBe Some(true)
    }
  }
}
