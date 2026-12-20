package com.realityengine.models

import com.realityengine.services.MachineLoader
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/**
 * The transition rule (RealityEngine_CI#1028, MACHINE_CONCEPT §1; owner,
 * 2026-12-20; this repository's #263). Each CES is a regular expression and
 * the Active attribute is a parse of it: initial events are always Active, so
 * a word may start at any step, and a final event presents at step t exactly
 * when the run of ISREs ending at t is a word. A matched event keeps nothing;
 * the next Active set is the initial events plus every follower of every
 * matched event, its own self-loop included. Letters are two-cell vectors
 * under equals: a = (1, 0), b = (0, 1), c = (1, 1).
 */
class TransitionRuleSpec extends AnyFlatSpec with Matchers {

  private final case class Ev(id: String, letter: Char, initial: Boolean, isFinal: Boolean, next: Seq[String])

  private def letter(l: Char): Vector[Double] = l match {
    case 'a' => Vector(1.0, 0.0)
    case 'b' => Vector(0.0, 1.0)
    case _   => Vector(1.0, 1.0)
  }

  private def machine(events: Seq[Ev]): Machine = {
    val evs = events.map { e =>
      val l    = letter(e.letter).map(_.toInt)
      val next = e.next.map(n => "\"" + n + "\"").mkString(",")
      val out  = if (e.isFinal) s""","outputEvents":[{"id":"${e.id}-out","vector":[1]}]""" else ""
      s"""{"id":"${e.id}","isInitial":${e.initial},"elements":[{"value":${l(0)}},{"value":${l(1)}}],"nextEventIds":[$next]$out}"""
    }.mkString(",")
    MachineLoader.loadFromJson(
      s"""{"version": "1.0.0", "machine": {"name": "Rule", "matchAlgorithm": "equals", "arbiterRule": "passthrough",
         |  "perceptualMapping": {"input": {"offset": 0, "length": 2}, "output": {"offset": 2, "length": 1}},
         |  "sequences": [{"id": "s", "events": [$evs]}]}}""".stripMargin,
      Some("machine-rule"))
  }

  private def result(m: Machine, l: Char): SequenceResult = m.processInput(letter(l)).sequenceResults("s")

  private def presentations(events: Seq[Ev], series: String): Seq[Int] = {
    val m = machine(events)
    series.zipWithIndex.collect { case (l, i) if result(m, l).assertedOutputs.nonEmpty => i + 1 }
  }

  // c*(a+b)*c: words c, cc, cac, cbc, caac, ...; a lone c is a word, so the
  // final c is initial as well.
  private val cStarABStarC = Seq(
    Ev("e1", 'c', initial = true, isFinal = false, Seq("e1", "e2", "e3", "e4")),
    Ev("e2", 'a', initial = false, isFinal = false, Seq("e2", "e3", "e4")),
    Ev("e3", 'b', initial = false, isFinal = false, Seq("e2", "e3", "e4")),
    Ev("e4", 'c', initial = true, isFinal = true, Nil))
  private val cABc = Seq(
    Ev("e1", 'c', initial = true, isFinal = false, Seq("e2", "e3")),
    Ev("e2", 'a', initial = false, isFinal = false, Seq("e4")),
    Ev("e3", 'b', initial = false, isFinal = false, Seq("e4")),
    Ev("e4", 'c', initial = false, isFinal = true, Nil))
  private val ccc = Seq(
    Ev("e1", 'c', initial = true, isFinal = false, Seq("e2")),
    Ev("e2", 'c', initial = false, isFinal = false, Seq("e3")),
    Ev("e3", 'c', initial = false, isFinal = true, Nil))
  private val cStar = Seq(Ev("e1", 'c', initial = true, isFinal = true, Seq("e1")))
  private val abPlus = Seq(
    Ev("a", 'a', initial = true, isFinal = false, Seq("b")),
    Ev("b", 'b', initial = false, isFinal = true, Seq("b")))
  // (a+b)+c: the RealityEngine_CI#1028 probe CES (written there as (a+b)*c).
  private val abPlusC = Seq(
    Ev("a", 'a', initial = true, isFinal = false, Seq("a", "b", "c")),
    Ev("b", 'b', initial = true, isFinal = false, Seq("a", "b", "c")),
    Ev("c", 'c', initial = false, isFinal = true, Nil))

  private val cases = Seq(
    ("c*(a+b)*c <c>", cStarABStarC, "c", Seq(1)),
    ("c*(a+b)*c <c,c,c>", cStarABStarC, "ccc", Seq(1, 2, 3)),
    ("c*(a+b)*c <c,a,c>", cStarABStarC, "cac", Seq(1, 3)),
    ("c*(a+b)*c <c,a,b,c>", cStarABStarC, "cabc", Seq(1, 4)),
    ("c*(a+b)*c <a,c>", cStarABStarC, "ac", Seq(2)),
    ("c(a+b)c <c,c,c>", cABc, "ccc", Nil),
    ("c(a+b)c <c,a,c>", cABc, "cac", Seq(3)),
    ("c(a+b)c <c,b,c>", cABc, "cbc", Seq(3)),
    ("ccc <c,c>", ccc, "cc", Nil),
    ("ccc <c,c,c>", ccc, "ccc", Seq(3)),
    ("ccc <c,c,a,c>", ccc, "ccac", Nil),
    ("c* <c>", cStar, "c", Seq(1)),
    ("c* <c,c,c>", cStar, "ccc", Seq(1, 2, 3)),
    ("ab+ <a,b,b>", abPlus, "abb", Seq(2, 3)),
    ("ab+ <a,b,a,b>", abPlus, "abab", Seq(2, 4)),
    ("(a+b)+c <a,c,c>", abPlusC, "acc", Seq(2)),
    ("(a+b)+c <a,c,a,c>", abPlusC, "acac", Seq(2, 4)))

  for ((name, ces, series, want) <- cases)
    s"The CES $name" should s"present at steps ${want.mkString("[", ",", "]")}" in {
      presentations(ces, series) shouldBe want
    }

  "A matched event" should "keep nothing: Active only where a matched event passed it" in {
    val m = machine(Seq(
      Ev("a", 'a', initial = true, isFinal = false, Seq("b", "d")),
      Ev("b", 'b', initial = false, isFinal = true, Nil),
      Ev("d", 'b', initial = false, isFinal = false, Nil)))
    result(m, 'a')
    result(m, 'b').matchedVectors shouldBe List("b", "d")
    result(m, 'b').matchedVectors shouldBe Nil
    result(m, 'a')
    val r = result(m, 'c')
    r.assertedOutputs shouldBe Nil
    r.activatedVectors shouldBe Nil
  }
}
