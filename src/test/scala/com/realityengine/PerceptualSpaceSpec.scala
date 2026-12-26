package com.realityengine

import com.realityengine.models.PerceptualSpace
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

// The step path reads the space's size and clears its don't-cares without a
// snapshot (RealityEngine_CI#1167): getPerceptualVector copies the whole space,
// and calling it once per don't-care cell for its length was 53% of the RE's
// CPU per step at 1,002 machines.
class PerceptualSpaceSpec extends AnyFlatSpec with Matchers {

  "dimension" should "be the length of the space, before and after growth" in {
    val ps = new PerceptualSpace(16)
    ps.dimension shouldBe ps.getPerceptualVector.length
    ps.growTo(40)
    ps.dimension shouldBe 40
    ps.dimension shouldBe ps.getPerceptualVector.length
    ps.setPerceptualVector(Vector.fill(64)(1.0))
    ps.dimension shouldBe ps.getPerceptualVector.length
  }

  "clearDontCares" should "rewrite every -1 as 0 in place and leave every other value" in {
    val ps = new PerceptualSpace(6)
    ps.setPerceptualVector(Vector(-1.0, 1.0, 0.5, -1.0, 0.0, -0.5))
    ps.clearDontCares()
    ps.getPerceptualVector shouldBe Vector(0.0, 1.0, 0.5, 0.0, 0.0, -0.5)
  }
}
