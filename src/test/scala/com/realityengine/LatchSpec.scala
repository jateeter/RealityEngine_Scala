package com.realityengine

import com.realityengine.engine.{Arbiter, Kline, PerceptualSpaceRuntime, Snapshot}
import com.realityengine.models.{SimulationStep, TrajectoryCell}
import com.realityengine.services.MachineLoader
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

// Latched and single-shot outputs (SURFACE_SPEC 1.6.3, RealityEngine_CI#1028
// part 2), the cases of C++ verify_latched_outputs.
class LatchSpec extends AnyFlatSpec with Matchers {

  private def json(machine: String, sequence: String, event: String): String =
    s"""{"version": "1.0.0", "machine": {"name": "L"$machine,
       |  "perceptualMapping": {"input": {"offset": 0, "length": 1}, "output": {"offset": 10, "length": 2}},
       |  "sequences": [{"id": "s"$sequence, "events": [{"id": "e", "isInitial": true$event,
       |  "elements": [{"value": 1}], "outputEvents": [{"id": "o", "vector": [1, 0]}]}]}]}}""".stripMargin
  private val T = """, "latchedOutput": true"""
  private val F = """, "latchedOutput": false"""

  private def input(v: Double): Vector[Double] = Vector.tabulate(16)(i => if (i == 0) v else 0.0)
  private def holds(s: SimulationStep): Int = s.mergeBatch.count(_.hold)
  private def runtime(decl: String): PerceptualSpaceRuntime = {
    val rt = new PerceptualSpaceRuntime()
    rt.addMachine(MachineLoader.loadFromJson(json(decl, "", ""), Some("machine-l")))
    rt
  }

  "latchedOutput" should "resolve event, then CES, then machine, then single-shot" in {
    def latched(m: String, s: String, e: String) = MachineLoader.loadFromJson(json(m, s, e)).outputLatched("s", "e")
    latched("", "", "") shouldBe false
    latched(T, "", "") shouldBe true
    latched(T, F, "") shouldBe false
    latched(F, F, T) shouldBe true
    latched(T, "", F) shouldBe false
  }

  "a single-shot output" should "go to -1 the step after it is presented and stay there" in {
    val rt = runtime("")
    val s0 = rt.processImmediate(input(1.0))
    (s0.perceptualSpace(10), s0.perceptualSpace(11)) shouldBe ((1.0, 0.0))
    val s1 = rt.processImmediate(input(0.0))
    s1.mergeBatch shouldBe empty
    (s1.perceptualSpace(10), s1.perceptualSpace(11)) shouldBe ((-1.0, -1.0))
    rt.getOsreHistory().last.nonZero shouldBe List(TrajectoryCell(10, -1.0), TrajectoryCell(11, -1.0))
    rt.processImmediate(input(0.0)).perceptualSpace(10) shouldBe -1.0
    rt.getIsreHistory().last.nonZero.exists(_.value == -1.0) shouldBe false
    rt.processImmediate(input(1.0))
    rt.processImmediate(input(1.0)).perceptualSpace(10) shouldBe 1.0
  }

  "a latched output" should "hold through a hold entry until reset" in {
    val rt = runtime(T)
    rt.processImmediate(input(1.0))
    val s1 = rt.processImmediate(input(0.0))
    (holds(s1), s1.mergeBatch.size) shouldBe ((1, 1))
    val h = s1.mergeBatch.head
    (h.sequenceIds, h.provenance, h.values) shouldBe ((Nil, Nil, Vector(1.0, 0.0)))
    (s1.perceptualSpace(10), s1.perceptualSpace(11)) shouldBe ((1.0, 0.0))
    val s2 = rt.processImmediate(input(0.0))
    (holds(s2), s2.perceptualSpace(10)) shouldBe ((1, 1.0))
    rt.reset()
    val s3 = rt.processImmediate(input(0.0))
    (holds(s3), s3.perceptualSpace(10)) shouldBe ((0, 0.0))
  }

  "a snapshot" should "keep the held cells, and a restore re-instantiate them (#1108)" in {
    val rt = runtime(T)
    rt.processImmediate(input(1.0))
    val json = Snapshot.heldJson(rt.heldSnapshot)
    Kline.jcs(json) shouldBe """[{"latched":[[10,1],[11,0]],"machine":"L","region":{"length":2,"offset":10}}]"""
    rt.reset()
    rt.restoreHeld(Set("other"), Snapshot.parseHeld(json))
    rt.heldSnapshot shouldBe empty
    rt.restoreHeld(Set("L"), Snapshot.parseHeld(json))
    val s1 = rt.processImmediate(input(0.0))
    (holds(s1), s1.perceptualSpace(10), s1.perceptualSpace(11)) shouldBe ((1, 1.0, 0.0))

    val single = runtime("")
    single.processImmediate(input(1.0))
    val held = Snapshot.parseHeld(Snapshot.heldJson(single.heldSnapshot))
    single.reset()
    single.restoreHeld(Set("L"), held)
    val s2 = single.processImmediate(input(0.0))
    s2.mergeBatch shouldBe empty
    (s2.perceptualSpace(10), s2.perceptualSpace(11)) shouldBe ((-1.0, -1.0))
  }

  "the arbiter" should "read -1 as an abstention" in {
    def c(v: Double, o: String) = Arbiter.Contribution(cell = 3, value = v, provider = "machine", originId = o,
      cesId = Some("s"), outputVectorId = None, ragStatusCode = None)
    val min = Arbiter.RegistryEntry(cell = 3, rule = "MIN", withinRank = None, providerRanks = Map.empty)
    Arbiter.resolve(3, 0, List(c(-1.0, "a"), c(0.4, "b")), Some(min))._1 shouldBe 0.4
    Arbiter.resolve(3, 0, List(c(-1.0, "a"), c(-1.0, "b")), Some(min))._1 shouldBe -1.0
  }
}
