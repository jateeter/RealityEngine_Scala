package com.realityengine.acs

import com.realityengine.engine.Kline.jcs
import io.circe.Json
import io.circe.parser.parse
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** The ACS vote (SURFACE_SPEC 1.7.0, RealityEngine_CI#1175).
  * src/test/resources/acs-vote-golden.json is RealityEngine_CI's
  * config/acs-vote-golden.json, copied: every voter is held to it. */
class AcsVoteSpec extends AnyFlatSpec with Matchers {
  private val golden = parse(scala.io.Source.fromResource("acs-vote-golden.json").mkString).toOption.get
  private def s(j: Json, k: String) = j.hcursor.downField(k).as[String].toOption.get

  "the ACS vote" should "reproduce every golden verdict byte for byte" in {
    val voter = AcsVote.voter(golden.hcursor.downField("policy").focus.get, s(golden, "key"), s(golden, "instanceUuid")).toOption.get
    voter.digest shouldBe s(golden, "policyDigest")
    for (c <- golden.hcursor.downField("cases").focus.get.asArray.get) {
      val got = voter.vote(c.hcursor.downField("acsVote").focus.get)
      withClue(s(c, "name")) { got.map(jcs) shouldBe Right(jcs(c.hcursor.downField("acsVerdict").focus.get)) }
    }
  }

  it should "refuse a voter it cannot trust and a malformed vote" in {
    val good = parse("""{"policyVersion":"re-a2a-policy-v0.1","default":{"disposition":"deny"},"rules":[]}""").toOption.get
    val key = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"
    AcsVote.voter(good, key, "").isLeft shouldBe true
    AcsVote.voter(good, "abcd", "u").isLeft shouldBe true
    val bad = parse("""{"policyVersion":"re-a2a-policy-v0.1","default":{"disposition":"deny"},"rules":[{"hook":"protocols/MCP/tools/call","when":{"field":"sla.x","op":"exists"},"then":{"disposition":"modify"}}]}""").toOption.get
    AcsVote.policyErrors(bad) should have size 2
    val voter = AcsVote.voter(good, key, "u").toOption.get
    for (body <- Seq("\"x\"", """{"hook":"h"}""", """{"voteId":"v"}"""))
      voter.vote(parse(body).toOption.get).left.map(_.status) shouldBe Left(400)
    AcsVote.voterFromEnv("u", Map.empty).isLeft shouldBe true
  }
}
