package com.realityengine.models

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** RealityEngine_CI#678 (owner ruling 2026-12-02): a sequence walks its active
  * events by id, so the outputs it asserts in one transition, and with them
  * the machine's representative pick, come out in id order whatever order the
  * events were added in. */
class PickOrderSpec extends AnyFlatSpec with Matchers {
  private def event(id: String, out: Vector[Double]): RealityEvent = {
    val ev = new RealityEvent(Vector(VectorElement(1.0, Some(ComparatorType.GTE), Some(0.5))), true, id)
    ev.addOutputVector(OutputVector(s"$id-out", out, Map.empty, 0L, Nil))
    ev
  }

  "A sequence's transition" should "assert its outputs in event-id order" in {
    val seq = new CriticalEventSequence("Pick Order", "seq-pick")
    seq.addVector(event("ev-b", Vector(0.0, 1.0)))   // added first
    seq.addVector(event("ev-a", Vector(1.0, 0.0)))
    val result = seq.transition(Vector(1.0))
    result.assertedOutputs.map(_.id) shouldBe List("ev-a-out", "ev-b-out")
  }

  it should "hold the order beyond the four entries an immutable Map keeps in insertion order" in {
    val seq = new CriticalEventSequence("Pick Order Wide", "seq-pick-wide")
    val ids = (1 to 12).map(i => f"ev-$i%02d").reverse
    ids.foreach(id => seq.addVector(event(id, Vector(1.0))))
    seq.transition(Vector(1.0)).assertedOutputs.map(_.id) shouldBe ids.sorted.map(_ + "-out")
  }
}
