package com.realityengine.engine

import com.realityengine.models._
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** historyLimit bounds the step history (RealityEngine_Scala#222).
  *
  * Every step was prepended to the history and nothing trimmed it, so under
  * autopush an RE's heap grew ~870 KB a step until the JVM ran out (a
  * release-v0.0.2 install died 8 and 15 times in 10 hours). SURFACE_SPEC makes
  * historyLimit (default 250) the bound; C++ resizes to it, 0 included.
  */
class StepHistoryLimitSpec extends AnyFlatSpec with Matchers {

  private def fixture: PerceptualSpaceRuntime = {
    val sim = new PerceptualSpaceRuntime(8)
    val mapping = PerceptualMapping(RegionMapping(0, 1), RegionMapping(4, 1))
    val machine = new Machine("hl", "history limit", Map.empty, ArbiterRule.PASSTHROUGH, Some(mapping), "hl")
    val seq = new CriticalEventSequence("hl", "seq-hl")
    seq.addVector(new RealityEvent(Vector(VectorElement(1.0, Some(ComparatorType.GTE), Some(0.5))), isInitial = true, id = "hl-0"))
    machine.addSequence(seq)
    sim.addMachine(machine)
    sim
  }
  private val input = Vector.tabulate(8)(i => if (i == 0) 1.0 else 0.0)

  "the step history" should "stop at the default historyLimit, 250" in {
    val sim = fixture
    sim.snapshotLimit shouldBe 250
    (1 to 300).foreach(_ => sim.processImmediate(input))
    sim.getHistory should have size 250
  }

  it should "keep the newest steps" in {
    val sim = fixture
    sim.snapshotLimit = 5
    val results = (1 to 12).map(_ => sim.processImmediate(input))
    sim.getHistory should have size 5
    sim.getHistory.head shouldBe results.last
    sim.getHistory shouldBe results.takeRight(5).reverse.toList
  }

  it should "shrink at once when the limit is lowered, and keep none at 0" in {
    val sim = fixture
    (1 to 40).foreach(_ => sim.processImmediate(input))
    sim.getHistory should have size 40
    sim.snapshotLimit = 10
    sim.getHistory should have size 10
    sim.snapshotLimit = 0
    sim.getHistory shouldBe empty
    sim.processImmediate(input)
    sim.getHistory shouldBe empty
  }

  it should "treat a negative limit as 0" in {
    val sim = fixture
    sim.snapshotLimit = -3
    sim.snapshotLimit shouldBe 0
    sim.processImmediate(input)
    sim.getHistory shouldBe empty
  }
}
