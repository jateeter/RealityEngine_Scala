package com.realityengine.engine

import com.realityengine.services.MachineLoader
import io.circe.Json
import io.circe.parser.parse
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.Files

/** K-line capture (RealityEngine_CI#603, RealityEngine_Scala#198): the same
  * cases as RealityEngine_CPP tests/kline_tests.cpp and RealityEngine_LSP
  * tests/kline-tests.lisp, on a runtime stepped through processImmediate. */
class KlineSpec extends AnyFlatSpec with Matchers {

  private val instance = "01a218ae-9950-76ed-aded-d4cf80228cf4"

  private def event(id: String, values: Seq[Int], initial: Boolean, next: Seq[String], output: Boolean): String = {
    val els = values.map(v => s"""{"value":$v,"threshold":0.5}""").mkString(",")
    val nx = if (next.isEmpty) "" else next.map(n => s""""$n"""").mkString(""","nextEventIds":[""", ",", "]")
    val out = if (output) s""","outputEvents":[{"id":"$id-out","vector":[1,1]}]""" else ""
    s"""{"id":"$id","elements":[$els],"isInitial":$initial$nx$out}"""
  }
  private def machine(name: String, in: Int, out: Int, seq: String, events: Seq[String]): String =
    s"""{"version":"1.0.0","machine":{"name":"$name","description":"kline test","arbiterRule":"PASSTHROUGH","matchAlgorithm":"gte","perceptualMapping":{"input":{"offset":$in,"length":2},"output":{"offset":$out,"length":2}},"sequences":[{"id":"$seq","name":"$seq","events":[${events.mkString(",")}]}]}}"""

  private val linear = machine("Linear", 0, 10, "lin", Seq(
    event("e0", Seq(1, 0), initial = true, Seq("e1"), output = false),
    event("e1", Seq(0, 1), initial = false, Seq("e2"), output = false),
    event("e2", Seq(1, 1), initial = false, Nil, output = true)))

  private final class Rig(machines: Seq[String], store: KlineStore = new KlineStore(None)) {
    val rt = new PerceptualSpaceRuntime(32)
    private var lamport = 1000L
    val tracker = new KlineTracker(instance, store, () => { lamport += 1; lamport })
    tracker.capture = true
    rt.useKlineTracker(tracker)
    machines.foreach(j => rt.addMachine(MachineLoader.loadFromJson(j)))
    def step(cells: (Int, Double)*): Unit = {
      val v = Array.fill(32)(0.0)
      cells.foreach { case (i, x) => v(i) = x }
      rt.processImmediate(v.toVector)
    }
    def records: Vector[Json] = rt.klineList(None, None, None, 0, 1000).hcursor.get[Vector[Json]]("klines").getOrElse(Vector.empty)
  }

  private def find(recs: Seq[Json], machine: String, outcome: String, openStep: Long): Option[Json] = recs.find { r =>
    val c = r.hcursor
    !c.get[String]("kind").contains("splice") && c.downField("focal").get[String]("machine").contains(machine) && c.get[String]("outcome").contains(outcome) &&
      c.downField("open").get[Long]("step").contains(openStep)
  }
  private def path(r: Json): Seq[String] =
    r.hcursor.get[Vector[Json]]("path").getOrElse(Vector.empty).map(p => s"${p.hcursor.get[String]("event").getOrElse("")}@${p.hcursor.get[Long]("step").getOrElse(-1L)}")

  private def ev(id: String, values: Seq[Int], initial: Boolean, next: Seq[String], out: Seq[Int] = Nil): String = {
    // A don't-care is a bare {"value":-1}: a threshold beside it is refused.
    val els = values.map(v => if (v == -1) """{"value":-1}""" else s"""{"value":$v,"threshold":0.5}""").mkString(",")
    val nx = if (next.isEmpty) "" else next.map(n => s""""$n"""").mkString(""","nextEventIds":[""", ",", "]")
    val o = if (out.isEmpty) "" else s""","outputEvents":[{"id":"$id-out","vector":[${out.mkString(",")}]}]"""
    s"""{"id":"$id","elements":[$els],"isInitial":$initial$nx$o}"""
  }
  private def machineAt(name: String, in: Int, inLen: Int, out: Int, outLen: Int, seq: String, events: Seq[String]): String =
    s"""{"version":"1.0.0","machine":{"name":"$name","description":"kline test","arbiterRule":"PASSTHROUGH","matchAlgorithm":"gte","perceptualMapping":{"input":{"offset":$in,"length":$inLen},"output":{"offset":$out,"length":$outLen}},"sequences":[{"id":"$seq","name":"$seq","events":[${events.mkString(",")}]}]}}"""
  private def findReason(recs: Seq[Json], machine: String, reason: String, openStep: Long): Option[Json] = recs.find { r =>
    val c = r.hcursor
    c.downField("focal").get[String]("machine").contains(machine) && c.downField("open").get[String]("reason").contains(reason) &&
      c.downField("open").get[Long]("step").contains(openStep)
  }
  private def runs(r: Json): Seq[String] =
    r.hcursor.get[Vector[Json]]("path").getOrElse(Vector.empty).map { p =>
      val c = p.hcursor
      val rep = c.get[Long]("repeat").getOrElse(0L)
      s"${c.get[String]("event").getOrElse("")}@${c.get[Long]("step").getOrElse(-1L)}" + (if (rep > 0) s"x${rep + 1}" else "")
    }
  /** The splice from K-line `from` into K-line `into` (SURFACE_SPEC "Splices"). */
  private def findSplice(recs: Seq[Json], from: Json, into: Json): Option[Json] = recs.find { r =>
    at(r, "kind") == Json.fromString("splice") && at(r, "splice", "from", "kline") == from && at(r, "splice", "into", "kline") == into
  }
  private def withDomain(json: String, domain: String): String =
    json.replace(""""description":"kline test",""", s""""description":"kline test","metadata":{"domain":"$domain"},""")
  private def at(j: Json, keys: String*): Json = keys.foldLeft(j)((x, k) => x.hcursor.downField(k).focus.getOrElse(Json.Null))

  "A re-kline/4 record" should "carry heldBefore, the held output regions before it opened (RealityEngine_CI#1134)" in {
    val r = new Rig(Seq(machine("One", 2, 12, "one", Seq(event("o0", Seq(1, 1), initial = true, Nil, output = true)))))
    r.step(2 -> 1.0, 3 -> 1.0)  // 0: presents into [12,14), single-shot
    r.step()                    // 1: the region is held, its cells -1
    r.step(2 -> 1.0, 3 -> 1.0)  // 2: a new K-line, opened over the held region
    val first = find(r.records, "One", "completed", 0).get
    val second = find(r.records, "One", "completed", 2).get
    at(first, "heldBefore") shouldBe Json.arr()
    val held = at(second, "heldBefore").asArray.get
    held.size shouldBe 1
    at(held(0), "machine") shouldBe Json.fromString("One")
    at(held(0), "region", "offset") shouldBe Json.fromInt(12)
    at(held(0), "region", "length") shouldBe Json.fromInt(2)
    at(held(0), "latched") shouldBe Json.arr()
  }

  "A re-kline/4 record" should "carry kind, opening, window and interest" in {
    val r = new Rig(Seq(linear))
    r.step(0 -> 1); r.step(1 -> 1); r.step(0 -> 1, 1 -> 1)
    val c = find(r.records, "Linear", "completed", 0).get
    at(c, "format") shouldBe Json.fromString("re-kline/4")
    at(c, "open", "reason") shouldBe Json.fromString("departure")
    c.hcursor.downField("chain").succeeded shouldBe false  // retired (RealityEngine_CI#1103)
    at(c, "window", "maxSpan") shouldBe Json.fromInt(256)
    at(c, "interest", "rest") shouldBe Json.Null
    Kline.jcs(at(c, "interest", "isre")) shouldBe "[[1,2],[2,1]]"
    Kline.jcs(at(c, "interest", "osre")) shouldBe "[[0,2],[2,1]]"
  }

  "A dwell" should "fold its identical second step into a run" in {
    val r = new Rig(Seq(machine("Dwell", 4, 14, "dw", Seq(
      event("d0", Seq(1, 0), initial = true, Seq("d1"), output = false),
      event("d1", Seq(0, 1), initial = false, Seq("d1", "d2"), output = false),
      event("d2", Seq(1, 1), initial = false, Nil, output = true)))))
    r.step(4 -> 1); r.step(5 -> 1); r.step(5 -> 1); r.step(4 -> 1, 5 -> 1)
    runs(find(r.records, "Dwell", "completed", 0).get) shouldBe Seq("d0@0", "d1@1x2", "d2@3")
  }

  "A loop" should "stay inside one K-line: a b b a c" in {
    val r = new Rig(Seq(machineAt("Loop", 0, 2, 2, 1, "loop", Seq(
      ev("a", Seq(1, 1), true, Seq("b", "c")), ev("b", Seq(1, 0), false, Seq("b", "a")), ev("c", Seq(0, 1), false, Nil, Seq(1))))))
    r.step(0 -> 1, 1 -> 1); r.step(0 -> 1); r.step(0 -> 1); r.step(0 -> 1, 1 -> 1); r.step(1 -> 1)
    runs(find(r.records, "Loop", "completed", 0).get) shouldBe Seq("a@0", "b@1x2", "a@3", "c@4")
    r.records.length shouldBe 1
  }

  "Capture turned on mid-drive" should "open an entry for the path in flight" in {
    val r = new Rig(Seq(linear))
    r.tracker.capture = false
    r.step(0 -> 1)
    r.rt.setKlineCapture(true)
    r.step(1 -> 1); r.step(0 -> 1, 1 -> 1)
    val e = findReason(r.records, "Linear", "entry", 1)
    e shouldBe defined
    at(e.get, "outcome") shouldBe Json.fromString("completed")
    runs(e.get) shouldBe Seq("e1@1", "e2@2")
  }

  "A path longer than klineMaxSpan" should "close windowed, and its continuation be contiguous" in {
    val r = new Rig(Seq(machineAt("Long", 0, 2, 2, 1, "long", Seq(
      ev("l1", Seq(1, 1), true, Seq("l2")), ev("l2", Seq(1, 0), false, Seq("l3")), ev("l3", Seq(0, 1), false, Seq("l4")),
      ev("l4", Seq(1, 0), false, Seq("l5")), ev("l5", Seq(0, 1), false, Seq("l6")), ev("l6", Seq(0, 0), false, Nil, Seq(1))))))
    r.tracker.maxSpan = 3
    r.step(0 -> 1, 1 -> 1)
    r.tracker.maxSpan = 100
    r.step(0 -> 1); r.step(1 -> 1); r.step(0 -> 1); r.step(1 -> 1); r.step()
    val w = find(r.records, "Long", "windowed", 0).get
    val c = findReason(r.records, "Long", "continuation", 3).get
    at(w, "close", "step") shouldBe Json.fromLong(2)
    at(w, "window", "maxSpan") shouldBe Json.fromInt(3)
    at(c, "outcome") shouldBe Json.fromString("completed")
    at(c, "continues") shouldBe at(w, "id")
    Kline.jcs(at(c, "activeBefore")) shouldBe Kline.jcs(at(w, "activeAfter"))
    at(c, "window", "maxSpan") shouldBe Json.fromInt(100)
    at(c, "interest", "rest") shouldBe Json.fromLong(2)
  }

  "Splices" should "run RS1 into RS2, and RS2 back into RS1, closing nothing (RealityEngine_CI#1103)" in {
    val r = new Rig(Seq(
      machineAt("RS1", 0, 2, 2, 1, "rs1", Seq(ev("a", Seq(1, 0), true, Seq("b")), ev("b", Seq(1, 0), false, Seq("b", "c"), Seq(1)),
        ev("c", Seq(0, 1), false, Nil, Seq(0)))),
      machineAt("RS2", 2, 1, 1, 1, "rs2", Seq(ev("a2", Seq(1), true, Seq("b2")), ev("b2", Seq(1), false, Nil, Seq(1))))))
    r.step(0 -> 1)          // 0: RS1 departs (X)
    r.step(0 -> 1)          // 1: X's milestone b writes cell 2 = 1
    r.step(0 -> 1, 2 -> 1)  // 2: RS2 departs on a2 (Y): X splices into Y
    r.step(0 -> 1, 2 -> 1)  // 3: Y completes on b2, writing cell 1 = 1
    r.step(1 -> 1)          // 4: X's c reads cell 1: Y splices into X
    val recs = r.records
    val x = find(recs, "RS1", "completed", 0).get
    val y = find(recs, "RS2", "completed", 2).get
    at(x, "close", "step") shouldBe Json.fromLong(4)
    at(y, "close", "step") shouldBe Json.fromLong(3)
    recs.foreach { rec =>
      at(rec, "outcome") should not be Json.fromString("fed-back")
      at(rec, "open", "reason") should not be Json.fromString("feedback")
    }
    val xy = findSplice(recs, at(x, "id"), at(y, "id")).get
    at(xy, "format") shouldBe Json.fromString("re-kline/4")
    at(xy, "outcome") shouldBe Json.fromString("completed")
    at(xy, "splice", "step") shouldBe Json.fromLong(2)
    Kline.jcs(at(xy, "splice", "cells")) shouldBe "[[2,1]]"
    at(xy, "open", "step") shouldBe Json.fromLong(0)
    at(xy, "open", "reason") shouldBe Json.fromString("splice")
    at(xy, "close", "step") shouldBe Json.fromLong(3)
    path(xy) shouldBe Seq("a@0", "b@1", "a2@2", "b2@3")
    at(xy, "focal", "machine") shouldBe Json.fromString("RS2")
    at(xy, "splice", "change") shouldBe Json.fromString("machine")
    at(xy, "splice", "from", "machine") shouldBe Json.fromString("RS1")
    at(xy, "splice", "from", "sequence") shouldBe Json.fromString("rs1")
    at(xy, "splice", "into", "machine") shouldBe Json.fromString("RS2")
    at(xy, "splice", "into", "sequence") shouldBe Json.fromString("rs2")
    at(xy, "splice", "from", "domain") shouldBe Json.Null
    at(xy, "splice", "into", "domain") shouldBe Json.Null
    val yx = findSplice(recs, at(y, "id"), at(x, "id")).get
    at(yx, "splice", "step") shouldBe Json.fromLong(4)
    Kline.jcs(at(yx, "splice", "cells")) shouldBe "[[1,1]]"
    path(yx) shouldBe Seq("a2@2", "b2@3", "c@4")
    at(yx, "open", "step") shouldBe Json.fromLong(2)
    at(yx, "close", "step") shouldBe Json.fromLong(4)
    // The splices mutated neither.
    x.hcursor.downField("splice").succeeded shouldBe false
    y.hcursor.downField("splice").succeeded shouldBe false
    path(x).head shouldBe "a@0"
    path(x).last shouldBe "c@4"
  }

  they should "name the machine change at the splice point: sequence (owner, 2026-12-20)" in {
    val two = s"""{"version":"1.0.0","machine":{"name":"Two","description":"kline test","metadata":{"domain":"alpha"},"arbiterRule":"PASSTHROUGH","matchAlgorithm":"gte","perceptualMapping":{"input":{"offset":10,"length":2},"output":{"offset":11,"length":1}},"sequences":[{"id":"p","name":"p","events":[${ev("p1", Seq(1, -1), true, Seq("p2"))},${ev("p2", Seq(1, -1), false, Nil, Seq(1))}]},{"id":"q","name":"q","events":[${ev("q1", Seq(-1, 1), true, Seq("q2"))},${ev("q2", Seq(-1, 1), false, Nil, Seq(1))}]}]}}"""
    val r = new Rig(Seq(two))
    r.step(10 -> 1); r.step(10 -> 1); r.step(11 -> 1); r.step(11 -> 1)
    val recs = r.records
    val pk = find(recs, "Two", "completed", 0).get
    val qk = find(recs, "Two", "completed", 2).get
    val sp = findSplice(recs, at(pk, "id"), at(qk, "id")).get
    at(sp, "splice", "change") shouldBe Json.fromString("sequence")
    at(sp, "splice", "from", "sequence") shouldBe Json.fromString("p")
    at(sp, "splice", "into", "sequence") shouldBe Json.fromString("q")
    at(sp, "splice", "from", "domain") shouldBe Json.fromString("alpha")
    at(sp, "splice", "into", "domain") shouldBe Json.fromString("alpha")
    path(sp) shouldBe Seq("p1@0", "p2@1", "q1@2", "q2@3")
  }

  they should "name the machine change at the splice point: domain" in {
    val r = new Rig(Seq(
      withDomain(machineAt("D1", 20, 1, 21, 1, "d1", Seq(ev("d1a", Seq(1), true, Seq("d1b")), ev("d1b", Seq(1), false, Nil, Seq(1)))), "alpha"),
      withDomain(machineAt("D2", 21, 1, 22, 1, "d2", Seq(ev("d2a", Seq(1), true, Seq("d2b")), ev("d2b", Seq(1), false, Nil, Seq(1)))), "beta")))
    r.step(20 -> 1); r.step(20 -> 1); r.step(21 -> 1); r.step(21 -> 1)
    val recs = r.records
    val a = find(recs, "D1", "completed", 0).get
    val b = find(recs, "D2", "completed", 2).get
    val sp = findSplice(recs, at(a, "id"), at(b, "id")).get
    at(sp, "splice", "change") shouldBe Json.fromString("domain")
    at(sp, "splice", "from", "domain") shouldBe Json.fromString("alpha")
    at(sp, "splice", "into", "domain") shouldBe Json.fromString("beta")
  }

  "Self-feed" should "be one member and one run" in {
    val r = new Rig(Seq(machineAt("Self", 0, 2, 1, 1, "self", Seq(
      ev("s1", Seq(1, 0), true, Seq("s2")), ev("s2", Seq(1, 1), false, Seq("s2", "s3"), Seq(1)), ev("s3", Seq(0, 0), false, Nil, Seq(0))))))
    r.step(0 -> 1); r.step(0 -> 1, 1 -> 1); r.step(0 -> 1, 1 -> 1); r.step(0 -> 1, 1 -> 1); r.step()
    val c = find(r.records, "Self", "completed", 0).get
    runs(c) shouldBe Seq("s1@0", "s2@1x3", "s3@4")
    r.records.exists(rec => at(rec, "kind") == Json.fromString("splice")) shouldBe false  // self-feed never splices
    r.records.length shouldBe 1
  }


  "Flow windows" should "close quiescent with and without an episode, and window with a continuation" in {
    val flow = machineAt("Flow", 0, 2, 2, 1, "flow-seq", Seq(ev("f1", Seq(1, 1), true, Seq("f2")), ev("f2", Seq(1, 0), false, Nil, Seq(1))))
    val r = new Rig(Seq(flow))
    r.tracker.flowCapture = true
    r.step(0 -> 1); (1 to 4).foreach(_ => r.step())
    r.step(0 -> 1, 1 -> 1); r.step(0 -> 1); (1 to 4).foreach(_ => r.step())
    val a = find(r.records, "Flow", "quiescent", 0).get
    at(a, "kind") shouldBe Json.fromString("flow")
    at(a, "focal", "sequence") shouldBe Json.Null
    at(a, "close", "step") shouldBe Json.fromLong(4)
    at(a, "episodes") shouldBe Json.arr()
    at(a, "window", "quietSteps") shouldBe Json.fromInt(3)
    Kline.jcs(at(a, "interest")) shouldBe """{"isre":[[0,4],[1,1]],"osre":[[0,5]],"rest":null}"""
    val b = find(r.records, "Flow", "quiescent", 5).get
    val e = find(r.records, "Flow", "completed", 5).get
    at(b, "close", "step") shouldBe Json.fromLong(10)
    at(b, "episodes") shouldBe Json.arr(at(e, "id"))
    runs(b) shouldBe Seq("f1@5", "f2@6")
    at(b.hcursor.downField("path").downArray.focus.get, "sequence") shouldBe Json.fromString("flow-seq")
    at(b, "interest", "rest") shouldBe Json.fromLong(4)

    val w2 = new Rig(Seq(flow))
    w2.tracker.flowCapture = true; w2.tracker.maxSpan = 2
    w2.step(0 -> 1); w2.step(1 -> 1); w2.step(0 -> 1)
    w2.tracker.flowCapture = false
    (1 to 4).foreach(_ => w2.step())
    val w = find(w2.records, "Flow", "windowed", 0).get
    val c = findReason(w2.records, "Flow", "continuation", 2).get
    at(c, "continues") shouldBe at(w, "id")
    at(c, "kind") shouldBe Json.fromString("flow")
    Kline.jcs(at(c, "activeBefore")) shouldBe Kline.jcs(at(w, "activeAfter"))
  }

  "A machine whose CESs are not disjoint" should "be refused, naming the event" in {
    val e = intercept[com.realityengine.services.NotDisjoint] {
      MachineLoader.loadFromJson(s"""{"version":"1.0.0","machine":{"name":"ND","perceptualMapping":{"input":{"offset":0,"length":1},"output":{"offset":1,"length":1}},"sequences":[{"id":"one","events":[${ev("x", Seq(1), true, Seq("y"))}]},{"id":"two","events":[${ev("y", Seq(1), true, Nil, Seq(1))}]}]}}""")
    }
    e.machine shouldBe "ND"
    e.events shouldBe List("y")
  }

  "An export" should "be a re-kline-bundle/4 carrying klineMaxSpan" in {
    val r = new Rig(Seq(linear))
    r.step(0 -> 1); r.step(1 -> 1); r.step(0 -> 1, 1 -> 1)
    val bundle = r.rt.klineExport(Set.empty, 0, Set.empty)
    val header = parse(bundle.takeWhile(_ != '\n')).toOption.get
    at(header, "format") shouldBe Json.fromString("re-kline-bundle/4")
    at(header, "controls", "klineMaxSpan") shouldBe Json.fromInt(256)
  }

  "JCS and SHA-256" should "match the other voters" in {
    val escaped = "\\u0001"  // the six characters \u0001
    Kline.jcs(parse("{\"b\":1,\"a\":[true,null,\"x" + escaped + "\"],\"c\":1.5e-7}").toOption.get) shouldBe
      "{\"a\":[true,null,\"x" + escaped + "\"],\"b\":1,\"c\":1.5e-7}"
    Kline.sha256Hex("abc") shouldBe "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
  }

  "A linear sequence" should "complete, sustain, end its sustain, and abandon" in {
    val r = new Rig(Seq(linear))
    r.step(0 -> 1); r.step(1 -> 1); r.step(0 -> 1, 1 -> 1); r.step(0 -> 1, 1 -> 1); r.step(); r.step(0 -> 1); r.step(0 -> 1, 1 -> 1)
    val c = find(r.records, "Linear", "completed", 0)
    c shouldBe defined
    path(c.get) shouldBe Seq("e0@0", "e1@1", "e2@2")
    // A matched event keeps nothing (RealityEngine_CI#1028): e2 is not Active
    // at step 3, so its sustain is the completing step alone, and has ended.
    c.get.hcursor.downField("sustain").get[Long]("through") shouldBe Right(2L)
    c.get.hcursor.downField("sustain").get[Boolean]("ended") shouldBe Right(true)
    val a = find(r.records, "Linear", "abandoned", 5)
    a shouldBe defined
    a.get.hcursor.downField("difference").get[Int]("elementIndex") shouldBe Right(0)
    a.get.hcursor.downField("difference").get[String]("comparator") shouldBe Right("gte")
  }

  "A one-event sequence" should "open and complete on one step, and sustain on consecutive matches" in {
    val r = new Rig(Seq(machine("One", 2, 12, "one", Seq(event("o0", Seq(1, 1), initial = true, Nil, output = true)))))
    r.step(2 -> 1, 3 -> 1); r.step(2 -> 1, 3 -> 1); r.step(); r.step(2 -> 1, 3 -> 1)
    r.records.length shouldBe 2
    find(r.records, "One", "completed", 3) shouldBe defined
  }

  // Two open K-lines pass the same successor Active on one step: L1 on m0 m1
  // m1b, L2 on mY mZ. The older claims m2; the younger's claim is refused and,
  // holding nothing, it is subsumed. A matched event keeps nothing
  // (RealityEngine_CI#1028), so a merge is two paths reaching one event on the
  // same step.
  "A merge" should "subsume the younger K-line" in {
    val r = new Rig(Seq(machine("Merge", 6, 16, "mg", Seq(
      event("m0", Seq(1, 0), initial = true, Seq("m1"), output = false),
      event("m1", Seq(0, 1), initial = false, Seq("m1b"), output = false),
      event("m1b", Seq(1, 1), initial = false, Seq("m2"), output = false),
      event("mY", Seq(0, 1), initial = true, Seq("mZ"), output = false),
      event("mZ", Seq(1, 1), initial = false, Seq("m2"), output = false),
      event("m2", Seq(1, 0), initial = false, Nil, output = true)))))
    r.step(6 -> 1)            // 0: L1 departs on m0, holds m1
    r.step(7 -> 1)            // 1: L1 -> m1b; L2 departs on mY, holds mZ
    r.step(6 -> 1, 7 -> 1)    // 2: both pass m2 Active: L2 is subsumed
    r.step(6 -> 1)            // 3: L1's m2 completes
    val older = find(r.records, "Merge", "completed", 0)
    val younger = find(r.records, "Merge", "subsumed", 1)
    older shouldBe defined
    path(older.get) shouldBe Seq("m0@0", "m1@1", "m1b@2", "m2@3")
    younger shouldBe defined
    path(younger.get) shouldBe Seq("mY@1", "mZ@2")
    younger.get.hcursor.get[String]("subsumedBy") shouldBe older.get.hcursor.get[String]("id")
  }

  "A reset" should "close open K-lines interrupted" in {
    val r = new Rig(Seq(linear))
    r.step(0 -> 1)
    r.rt.reset()
    find(r.records, "Linear", "interrupted", 0).flatMap(_.hcursor.get[String]("reason").toOption) shouldBe Some("reset")
  }

  "The store" should "survive a restart and close the checkpoint as shutdown" in {
    val dir = Files.createTempDirectory("kline-spec")
    val r = new Rig(Seq(linear), new KlineStore(Some(dir)))
    r.step(0 -> 1); r.step(1 -> 1); r.step(0 -> 1, 1 -> 1); r.step(0 -> 1)
    var lamport = 5000L
    val t = new KlineTracker(instance, new KlineStore(Some(dir)), () => { lamport += 1; lamport })
    t.capture = true
    t.recover()
    val recs = t.list(None, None, None, 0, 1000).hcursor.get[Vector[Json]]("klines").getOrElse(Vector.empty)
    recs.length shouldBe 2
    find(recs, "Linear", "interrupted", 3).flatMap(_.hcursor.get[String]("reason").toOption) shouldBe Some("shutdown")
  }

  "The budget warning" should "be cached for /api/health, clear on export, and name its budget" in {
    val dir = java.nio.file.Files.createTempDirectory("kline-warn")
    val store = new KlineStore(Some(dir))
    def rec(c: Long) = io.circe.Json.obj("format" -> io.circe.Json.fromString("re-kline/1"),
      "id" -> io.circe.Json.fromString(s"a:$c"), "close" -> io.circe.Json.obj("commit" -> io.circe.Json.fromLong(c)))
    store.append(Seq(rec(1)), "fp-a", 1)
    store.append(Seq(rec(2)), "fp-b", 2)
    store.healthWarnings shouldBe empty
    store.enforceBudget(0)
    store.healthWarnings.map(_.takeWhile(_ != ':')) shouldBe Seq("klineStoreMaxBytes reached")
    store.markExported(store.segments.map(_.name).toSet)
    store.enforceBudget(0)
    store.healthWarnings shouldBe empty
    val pe = new KlineStore(Some(dir.resolve("pe")), "isreStoreMaxBytes")
    pe.append(Seq(rec(1)), "f1", 1); pe.append(Seq(rec(2)), "f2", 2)
    pe.enforceBudget(0)
    pe.healthWarnings.head should startWith("isreStoreMaxBytes reached")
  }

  // Owner ruling 2026-12-02 (SURFACE_SPEC "The K-line store", loading on demand).
  "A K-line store" should "read nothing when opened, and load on first use" in {
    val dir = java.nio.file.Files.createTempDirectory("kline-lazy")
    def rec(c: Long) = io.circe.Json.obj("format" -> io.circe.Json.fromString("re-kline/1"),
      "id" -> io.circe.Json.fromString(s"a:$c"), "close" -> io.circe.Json.obj("commit" -> io.circe.Json.fromLong(c)))
    new KlineStore(Some(dir)).append(Seq(rec(1), rec(2)), "fp", 1)
    val again = new KlineStore(Some(dir))
    again.loaded shouldBe false
    again.metas.map(_.id) shouldBe Seq("a:1", "a:2")
    again.loaded shouldBe true

    val t = new KlineTracker("01a218ae-9950-76ed-aded-d4cf80228cf4", new KlineStore(Some(dir)), () => 1L)
    t.startCaptureOnDemand()
    t.capture shouldBe true
    t.store.loaded shouldBe false
  }
}
