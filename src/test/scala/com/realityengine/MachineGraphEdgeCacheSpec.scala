package com.realityengine

import com.realityengine.engine.PerceptualSpaceRuntime
import com.realityengine.models._
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/**
 * The machine graph's edges follow the machine set, though they are rebuilt on
 * read rather than on every mutation.
 *
 * addMachine used to rebuild the edge cache each time, an all-pairs pass, so
 * loading n machines cost ~n^3/3 region-pair tests: 55-60s of the 1,552-machine
 * corpus's boot. The cache is now marked stale by add, remove and redeploy and
 * rebuilt on the next read. These pin that every read still sees exactly the
 * edges of the machine set as it stands.
 */
class MachineGraphEdgeCacheSpec extends AnyFlatSpec with Matchers {

  // Machine i reads [i*4, i*4+4) and writes [(i+1)*4, (i+1)*4+4): a chain, so
  // i -> i+1 is an edge whenever both are resident.
  private def machine(i: Int): Machine =
    new Machine(
      s"Edge Chain $i", "", Map.empty, ArbiterRule.PASSTHROUGH,
      Some(PerceptualMapping(RegionMapping(i * 4, 4), RegionMapping((i + 1) * 4, 4))),
      s"machine-edge-chain-$i")

  private def edges(runtime: PerceptualSpaceRuntime): Set[(String, String)] =
    runtime.getMachineGraphData.hcursor.downField("edges").focus.flatMap(_.asArray).getOrElse(Vector.empty)
      .map { e =>
        val c = e.hcursor
        (c.downField("source").as[String].toOption.get, c.downField("target").as[String].toOption.get)
      }.toSet

  private def chain(ids: Seq[Int]): Set[(String, String)] =
    ids.filter(i => ids.contains(i + 1)).map(i => (s"machine-edge-chain-$i", s"machine-edge-chain-${i + 1}")).toSet

  "the machine graph" should "have no edges before any machine is added" in {
    edges(new PerceptualSpaceRuntime(64)) shouldBe empty
  }

  it should "show the edges of every machine added, read once after a bulk load" in {
    val runtime = new PerceptualSpaceRuntime(64)
    (0 until 50).foreach(i => runtime.addMachine(machine(i)))
    edges(runtime) shouldBe chain(0 until 50)
  }

  it should "follow adds and removes interleaved with reads" in {
    val runtime = new PerceptualSpaceRuntime(64)
    (0 until 10).foreach(i => runtime.addMachine(machine(i)))
    edges(runtime) shouldBe chain(0 until 10)
    runtime.removeMachine("machine-edge-chain-5")
    edges(runtime) shouldBe chain((0 until 10).filter(_ != 5))
    runtime.addMachine(machine(5))
    runtime.addMachine(machine(10))
    edges(runtime) shouldBe chain(0 to 10)
    edges(runtime) shouldBe chain(0 to 10) // a second read, with no change between, is the same
  }

  it should "serve the edges in the same order a per-mutation rebuild did" in {
    val runtime = new PerceptualSpaceRuntime(64)
    (0 until 20).reverse.foreach(i => runtime.addMachine(machine(i)))
    val first  = runtime.getMachineGraphData.hcursor.downField("edges").focus
    runtime.removeMachine("machine-edge-chain-19")
    runtime.addMachine(machine(19))
    runtime.getMachineGraphData.hcursor.downField("edges").focus shouldBe first
  }
}
