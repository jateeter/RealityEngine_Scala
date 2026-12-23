package com.realityengine.engine

import com.realityengine.api.CanonicalJson
import com.realityengine.models._
import io.circe.Json
import io.circe.parser.parse

import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths, StandardCopyOption, StandardOpenOption}
import java.security.MessageDigest
import scala.collection.mutable

/** K-lines: episodes captured at their corpus boundaries while the engine
  * steps, kept in a persistent store per engine instance (RealityEngine_CI#603,
  * RealityEngine_Scala#198).
  *
  * The specification is RealityEngine_CI SURFACE_SPEC.md: "Boundaries", "Paths
  * that dwell, fork or merge", "Scope", "Identity, clock and parity", "Managing
  * K-lines during operation", "The K-line store" and "Record". The RE half, by
  * the same algorithm as RealityEngine_CPP src/kline.cpp and RealityEngine_LSP
  * src/kline.lisp: the tracker observes each committed step -- per sequence,
  * which events matched and which were activated, and which are active
  * afterwards -- and never re-derives the transition rule. */
object Kline {

  // ── JCS, SHA-256, the corpus fingerprint ───────────────────────────────────

  private def jcsString(sb: StringBuilder, s: String): Unit = {
    sb.append('"')
    s.foreach {
      case '"'  => sb.append("\\\"")
      case '\\' => sb.append("\\\\")
      case '\b' => sb.append("\\b")
      case '\f' => sb.append("\\f")
      case '\n' => sb.append("\\n")
      case '\r' => sb.append("\\r")
      case '\t' => sb.append("\\t")
      case c if c < 0x20 => sb.append(f"\\u${c.toInt}%04x")
      case c => sb.append(c)
    }
    sb.append('"')
  }

  private def jcsInto(sb: StringBuilder, j: Json): Unit = j.fold(
    sb.append("null"),
    b => sb.append(if (b) "true" else "false"),
    n => sb.append(CanonicalJson.formatDouble(n.toDouble)),
    s => jcsString(sb, s),
    arr => { sb.append('['); arr.zipWithIndex.foreach { case (v, i) => if (i > 0) sb.append(','); jcsInto(sb, v) }; sb.append(']') },
    obj => {
      sb.append('{')
      // String.compareTo compares UTF-16 code units: JCS key order.
      obj.toList.sortWith((a, b) => a._1.compareTo(b._1) < 0).zipWithIndex.foreach { case ((k, v), i) =>
        if (i > 0) sb.append(','); jcsString(sb, k); sb.append(':'); jcsInto(sb, v)
      }
      sb.append('}')
    }
  )

  /** RFC 8785 (JCS) serialization. */
  def jcs(j: Json): String = { val sb = new StringBuilder; jcsInto(sb, j); sb.toString }

  def sha256Hex(s: String): String =
    MessageDigest.getInstance("SHA-256").digest(s.getBytes(UTF_8)).map(b => f"${b & 0xff}%02x").mkString

  /** A < B comparing UTF-8 bytes (SURFACE_SPEC: collation is declared). */
  def bytesLess(a: String, b: String): Boolean = {
    val x = a.getBytes(UTF_8); val y = b.getBytes(UTF_8)
    var i = 0
    while (i < x.length && i < y.length) {
      val d = (x(i) & 0xff) - (y(i) & 0xff)
      if (d != 0) return d < 0
      i += 1
    }
    x.length < y.length
  }
  val byBytes: Ordering[String] = Ordering.fromLessThan(bytesLess)

  /** sha256/resident-declared-v1 over (name, declared machine object) pairs. */
  def corpusFingerprint(declared: Seq[(String, Json)]): String = {
    val lines = declared.map { case (n, m) => (n, sha256Hex(jcs(m))) }
      .sortWith((a, b) => if (a._1 == b._1) a._2 < b._2 else bytesLess(a._1, b._1))
    sha256Hex(lines.map { case (n, h) => s"$n\t$h\n" }.mkString)
  }

  // ── JSON helpers ───────────────────────────────────────────────────────────

  def stamp(instance: String, lamport: Long, step: Long, commit: Long): Json = Json.obj(
    "instance" -> Json.fromString(instance), "lamport" -> Json.fromLong(lamport),
    "commit" -> Json.fromLong(commit), "step" -> Json.fromLong(step))

  private[engine] def num(j: Json, k: String): Long = j.hcursor.get[Double](k).map(_.toLong).getOrElse(0L)
  private[engine] def str(j: Json, k: String): String = j.hcursor.get[String](k).getOrElse("")
  private def vec(v: Seq[Double]): Json = Json.arr(v.map(d => Json.fromDoubleOrNull(d)): _*)

  final case class Active(machine: String, sequence: String, event: String, justMatched: Boolean)
  private val activeOrder: Ordering[Active] = Ordering.fromLessThan { (a, b) =>
    if (a.machine != b.machine) bytesLess(a.machine, b.machine)
    else if (a.sequence != b.sequence) bytesLess(a.sequence, b.sequence)
    else bytesLess(a.event, b.event)
  }
  def activesJson(list: Seq[Active]): Json = Json.arr(list.sorted(activeOrder).map(a => Json.obj(
    "machine" -> Json.fromString(a.machine), "sequence" -> Json.fromString(a.sequence),
    "event" -> Json.fromString(a.event), "justMatched" -> Json.fromBoolean(a.justMatched))): _*)

  def activesOf(m: Machine): List[Active] =
    m.getAllSequences.flatMap(s => s.getAllVectors.filter(_.isActive).map(e => Active(m.name, s.id, e.id, e.wasJustMatched)))
      .sorted(activeOrder)
  def initialActivesOf(m: Machine): List[Active] =
    m.getAllSequences.flatMap(s => s.getAllVectors.filter(_.isInitial).map(e => Active(m.name, s.id, e.id, false)))
      .sorted(activeOrder)

  private[engine] def entryJson(e: TrajectoryEntry, keep: Seq[RegionMapping]): Json = Json.obj(
    "stepNumber" -> Json.fromInt(e.stepNumber), "length" -> Json.fromInt(e.length),
    "nonZero" -> Json.arr(e.nonZero.filter(c => keep.isEmpty || keep.exists(r => c.index >= r.offset && c.index < r.offset + r.length))
      .map(c => Json.obj("index" -> Json.fromInt(c.index), "value" -> Json.fromDoubleOrNull(c.value))): _*))

  private[engine] def overlaps(a: RegionMapping, b: RegionMapping): Boolean =
    a.length > 0 && b.length > 0 && a.offset < b.offset + b.length && b.offset < a.offset + a.length

  /** The first comparison of `event` that failed against `input`. */
  def differenceOf(event: RealityEvent, input: Vector[Double], region: RegionMapping): Json = {
    val mr = event.match_(input)
    val idx0 = mr.metadata.get("failedAtIndex").flatMap(_.asNumber).flatMap(_.toInt).getOrElse(0)
    val idx = if (idx0 >= 0 && idx0 < event.elements.length) idx0 else 0
    val elem = event.elements.lift(idx)
    val t = elem.flatMap(_.comparatorType).getOrElse(event.matchAlgorithm)
    val name = t match {
      case ComparatorType.Custom => "equals"
      case other => ComparatorType.serialize(other)
    }
    val threshold: Json = t match {
      case ComparatorType.Equals | ComparatorType.Custom => Json.Null
      case ComparatorType.Threshold => Json.fromDoubleOrNull(elem.flatMap(_.threshold).getOrElse(0.1))
      case _ => Json.fromDoubleOrNull(elem.flatMap(_.threshold).getOrElse(0.5))
    }
    Json.obj(
      "expected" -> Json.arr(Json.fromString(event.id)),
      "elementIndex" -> Json.fromInt(idx),
      "cell" -> Json.fromInt(region.offset + idx),
      "value" -> Json.fromDoubleOrNull(input.lift(idx).getOrElse(0.0)),
      "comparator" -> Json.fromString(name),
      "threshold" -> threshold,
      "cells" -> Json.arr(Json.fromInt(region.offset), Json.fromInt(region.offset + region.length - 1)))
  }

  private def pairKey(p: Json): String = jcs(p.mapObject { o =>
    val x = o.remove("stepNumber").remove("repeat")
    Seq("isre", "osre").foldLeft(x)((acc, side) => acc(side).map(v => acc.add(side, v.mapObject(_.remove("stepNumber")))).getOrElse(acc))
  })

  /** Reading 7: the record's path and pairs with each run folded into its first
    * step, `repeat` counting the further identical steps. */
  def foldRuns(record: Json): Json = {
    val path = record.hcursor.downField("path").as[Vector[Json]].getOrElse(Vector.empty).map(_.mapObject(_.remove("repeat")))
    val groups = mutable.TreeMap.empty[Long, Vector[Json]]
    path.foreach(e => { val s = num(e, "step"); groups(s) = groups.getOrElse(s, Vector.empty) :+ e })
    def groupKey(step: Long) = jcs(Json.arr(groups.getOrElse(step, Vector.empty).map(_.mapObject(_.remove("step"))): _*))
    val pairsOut = mutable.ArrayBuffer.empty[Json]
    val repeatOf = mutable.HashMap.empty[Long, Long]
    val folded = mutable.HashSet.empty[Long]
    var runStart = -1L; var prevStep = -2L; var prevKey = ""; var prevEmpty = true
    record.hcursor.downField("pairs").as[Vector[Json]].getOrElse(Vector.empty).foreach { p =>
      val s = num(p, "stepNumber")
      val empty = !groups.contains(s)
      val key = groupKey(s) + "|" + pairKey(p)
      if (runStart >= 0 && s == prevStep + 1 && key == prevKey && empty == prevEmpty) {
        repeatOf(runStart) += 1
        folded += s
        pairsOut(pairsOut.length - 1) = pairsOut.last.mapObject(_.add("repeat", Json.fromLong(repeatOf(runStart))))
      } else {
        runStart = s; repeatOf(s) = 0
        pairsOut += p.mapObject(_.add("repeat", Json.fromLong(0)))
      }
      prevStep = s; prevKey = key; prevEmpty = empty
    }
    val pathOut = groups.toSeq.filterNot { case (s, _) => folded(s) }.flatMap { case (s, es) =>
      es.map(_.mapObject(_.add("repeat", Json.fromLong(repeatOf.getOrElse(s, 0L))))) }
    record.mapObject(_.add("pairs", Json.arr(pairsOut.toSeq: _*)).add("path", Json.arr(pathOut: _*)))
  }

  def pathEntry(e: RealityEvent, step: Long): Json = Json.obj(
    "event" -> Json.fromString(e.id), "step" -> Json.fromLong(step),
    "milestone" -> Json.fromBoolean(e.getOutputVectors.nonEmpty && e.getNextVectorIds.nonEmpty),
    "outputs" -> Json.arr(e.getOutputVectors.map(o => vec(o.vector)): _*))
}

/** The append-only store under <INSTANCE_KLINE_DIR>/<uuid>/ (None: in memory). */
final class KlineStore(val dir: Option[Path], val budgetName: String = "klineStoreMaxBytes") {
  // The budget warnings as of the last budget check, export or control change,
  // for /api/health: read from any thread without the step lock, so health
  // never waits on a step (SURFACE_SPEC "The K-line store", budget).
  @volatile private var cachedWarnings: Seq[String] = Nil
  @volatile private var lastMaxBytes: Long = 2147483648L
  def refreshWarnings(maxBytes: Long): Unit = { lastMaxBytes = maxBytes; cachedWarnings = warnings(maxBytes) }
  def healthWarnings: Seq[String] = cachedWarnings
  import Kline._
  private val SealBytes = 64L * 1024 * 1024

  final case class Segment(name: String, var bytes: Long = 0, var isSealed: Boolean = false, var exported: Boolean = false,
                           var sha256: String = "", var fingerprint: String = "", var archived: Boolean = false,
                           var format: String = "")  // the K-line record format it holds, once it holds one
  final case class Meta(id: String, machine: String, sequence: String, outcome: String, closeCommit: Long,
                        segment: String, offset: Long, line: Int, format: String = "", kind: String = "episode",
                        openReason: String = "departure")

  // Read on first use, never at construction (owner ruling 2026-12-02,
  // SURFACE_SPEC "The K-line store", loading on demand): a store of ~900 MB read
  // at boot held the engine off its port past every health wait. Every public
  // reader or writer calls ensureLoaded(); `loaded` says whether it has run.
  @volatile private var loadedFlag = dir.isEmpty
  def loaded: Boolean = loadedFlag
  def ensureLoaded(): Unit = if (!loadedFlag) synchronized {
    if (!loadedFlag) { loadedFlag = true; dir.foreach(load) }
  }
  private val segmentsBuf = mutable.ArrayBuffer.empty[Segment]
  private val metasBuf = mutable.ArrayBuffer.empty[Meta]
  def segments: mutable.ArrayBuffer[Segment] = { ensureLoaded(); segmentsBuf }
  def metas: mutable.ArrayBuffer[Meta] = { ensureLoaded(); metasBuf }
  private val byId = mutable.HashMap.empty[String, Int]
  private val events = mutable.HashMap.empty[String, Vector[(Long, String)]]
  private val lines = mutable.ArrayBuffer.empty[String]
  private var appends = 0

  dir.foreach(d => Files.createDirectories(d))

  private def segmentCommit(name: String): Long = {
    val dash = name.indexOf('-'); val dot = name.lastIndexOf('.')
    if (dash < 0 || dot <= dash) -1L else name.substring(dash + 1, dot).toLongOption.getOrElse(-1L)
  }

  private def writeDurable(path: Path, s: String): Unit = {
    val tmp = path.resolveSibling(path.getFileName.toString + ".tmp")
    val ch = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)
    try { ch.write(ByteBuffer.wrap(s.getBytes(UTF_8))); ch.force(true) } finally ch.close()
    Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE)
  }

  private def load(d: Path): Unit = {
    val known = mutable.HashMap.empty[String, Segment]
    val manifest = d.resolve("manifest.json")
    if (Files.exists(manifest)) parse(new String(Files.readAllBytes(manifest), UTF_8)).toOption.foreach { m =>
      m.hcursor.downField("segments").as[Vector[Json]].getOrElse(Vector.empty).foreach { s =>
        val c = s.hcursor
        known(str(s, "segment")) = Segment(str(s, "segment"), 0, c.get[Boolean]("sealed").getOrElse(false),
          c.get[Boolean]("exported").getOrElse(false), str(s, "sha256"), str(s, "fingerprint"), c.get[Boolean]("archived").getOrElse(false),
          str(s, "format"))
      }
    }
    val names = Files.list(d).toArray.map(_.asInstanceOf[Path].getFileName.toString)
      .filter(n => n.startsWith("segment-") && n.endsWith(".jsonl") && segmentCommit(n) >= 0).sortBy(segmentCommit)
    names.foreach { name =>
      val path = d.resolve(name)
      var bytes = Files.readAllBytes(path)
      val nl = bytes.lastIndexWhere(_ == '\n'.toByte)
      val good = if (nl < 0) 0 else nl + 1
      if (good != bytes.length) {  // a half-written last record is truncated
        val ch = FileChannel.open(path, StandardOpenOption.WRITE)
        try ch.truncate(good.toLong) finally ch.close()
        bytes = bytes.take(good)
      }
      val seg = known.getOrElse(name, Segment(name)); seg.bytes = bytes.length.toLong
      var start = 0
      var i = 0
      while (i < bytes.length) {
        if (bytes(i) == '\n'.toByte) {
          val raw = new String(bytes, start, i - start, UTF_8)
          try indexLine(raw, name, start.toLong, 0) catch { case _: Throwable => () }
          start = i + 1
        }
        i += 1
      }
      if (seg.format.isEmpty) metas.find(m => m.segment == name && m.format.nonEmpty).foreach(m => seg.format = m.format)
      segments += seg
    }
    writeIndex()
  }

  private def indexLine(raw: String, segment: String, offset: Long, line: Int): Unit = {
    val j = parse(raw).getOrElse(Json.Null)
    str(j, "format") match {
      case f @ ("re-kline/1" | "re-kline/2" | "re-kline/3" | "re-kline/4") =>
        val c = j.hcursor
        val v2 = f != "re-kline/1"
        val id = str(j, "id")
        // A re-kline/1 record reads as an episode departure.
        val m = Meta(id, c.downField("focal").get[String]("machine").getOrElse(""),
          c.downField("focal").get[String]("sequence").getOrElse(""), str(j, "outcome"),
          c.downField("close").get[Double]("commit").map(_.toLong).getOrElse(0L), segment, offset, line, f,
          if (v2) c.get[String]("kind").getOrElse("episode") else "episode",
          if (v2) c.downField("open").get[String]("reason").getOrElse("departure") else "departure")
        segments.find(_.name == segment).foreach(s => if (s.format.isEmpty) s.format = f)
        byId(m.id) = metas.length
        metas += m
      case "re-kline-event/1" =>
        val k = str(j, "kline")
        events(k) = events.getOrElse(k, Vector.empty) :+ ((num(j, "through"), raw))
      case _ => ()
    }
  }

  private def writeManifest(): Unit = dir.foreach { d =>
    writeDurable(d.resolve("manifest.json"), jcs(Json.obj("segments" -> Json.arr(segments.toSeq.map(s => Json.obj(
      "segment" -> Json.fromString(s.name), "sealed" -> Json.fromBoolean(s.isSealed), "exported" -> Json.fromBoolean(s.exported),
      "sha256" -> Json.fromString(s.sha256), "fingerprint" -> Json.fromString(s.fingerprint),
      "archived" -> Json.fromBoolean(s.archived), "bytes" -> Json.fromLong(s.bytes),
      "format" -> Json.fromString(s.format))): _*))) + "\n")
  }

  private def writeIndex(): Unit = dir.foreach { d =>
    val counts = mutable.LinkedHashMap.empty[String, mutable.LinkedHashMap[String, Long]]
    metas.foreach { m =>
      val c = counts.getOrElseUpdate(s"${m.machine}\t${m.sequence}", mutable.LinkedHashMap.empty)
      c(m.outcome) = c.getOrElse(m.outcome, 0L) + 1
    }
    writeDurable(d.resolve("index.json"), jcs(Json.obj(
      "ids" -> Json.fromFields(metas.map(m => m.id -> Json.obj("segment" -> Json.fromString(m.segment), "offset" -> Json.fromLong(m.offset)))),
      "counts" -> Json.fromFields(counts.map { case (k, v) => k -> Json.fromFields(v.map { case (o, n) => o -> Json.fromLong(n) }) }))) + "\n")
  }

  private def seal(s: Segment): Unit = {
    s.isSealed = true
    dir.foreach(d => s.sha256 = sha256Hex(new String(Files.readAllBytes(d.resolve(s.name)), UTF_8)))
    writeManifest()
  }

  private def activeSegment(fingerprint: String, commit: Long, format: String): Segment = {
    segments.lastOption.filter(!_.isSealed).foreach { last =>
      // One K-line format per segment: a change seals it, as a fingerprint
      // change does (SURFACE_SPEC "Record", re-kline/2).
      val other = (last.fingerprint.nonEmpty && last.fingerprint != fingerprint && last.bytes > 0) ||
        (format.nonEmpty && last.format.nonEmpty && last.format != format)
      if (!other && last.bytes < SealBytes) {
        if (last.fingerprint.isEmpty) last.fingerprint = fingerprint
        return last
      }
      seal(last)
    }
    val s = Segment(s"segment-$commit.jsonl", fingerprint = fingerprint)
    segments += s
    writeManifest()
    s
  }

  def append(out: Seq[Json], fingerprint: String, commit: Long): Unit = if (out.nonEmpty) {
    ensureLoaded()
    val format = out.map(l => str(l, "format")).find(f => f == "re-kline/1" || f == "re-kline/2" || f == "re-kline/3" || f == "re-kline/4").getOrElse("")
    val seg = activeSegment(fingerprint, commit, format)
    var offset = seg.bytes
    val raws = out.map { l => val r = jcs(l); val here = offset; offset += r.getBytes(UTF_8).length + 1; (r, here) }
    dir.foreach { d =>
      val ch = FileChannel.open(d.resolve(seg.name), StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND)
      try { ch.write(ByteBuffer.wrap(raws.map(_._1 + "\n").mkString.getBytes(UTF_8))); ch.force(true) } // durable before the completion
      finally ch.close()
    }
    raws.foreach { case (r, off) =>
      val line = if (dir.isEmpty) { lines += r; lines.length - 1 } else 0
      indexLine(r, seg.name, off, line)
    }
    seg.bytes = offset
    appends += 1
    if (appends % 64 == 0) writeIndex()  // a cache rebuilt at boot
  }

  def checkpoint(open: Json): Unit = dir.foreach(d => writeDurable(d.resolve("open.json"), jcs(open) + "\n"))
  def readCheckpoint(): Option[Json] = dir.flatMap { d =>
    val p = d.resolve("open.json")
    if (Files.exists(p)) parse(new String(Files.readAllBytes(p), UTF_8)).toOption else None
  }

  def raw(m: Meta): String = dir match {
    case None => lines(m.line)
    case Some(d) =>
      val ch = FileChannel.open(d.resolve(m.segment), StandardOpenOption.READ)
      try {
        ch.position(m.offset)
        val out = new java.io.ByteArrayOutputStream
        val buf = ByteBuffer.allocate(8192)
        var done = false
        while (!done && ch.read(buf) > 0) {
          buf.flip()
          while (!done && buf.hasRemaining) { val b = buf.get(); if (b == '\n'.toByte) done = true else out.write(b.toInt) }
          buf.clear()
        }
        new String(out.toByteArray, UTF_8)
      } finally ch.close()
  }
  def rawEvents(id: String): Seq[String] = { ensureLoaded(); events.getOrElse(id, Vector.empty).map(_._2) }

  def record(m: Meta): Json = {
    val j = parse(raw(m)).getOrElse(Json.Null)
    events.get(m.id).flatMap(_.lastOption) match {
      case Some((through, _)) => j.mapObject(_.add("sustain", Json.obj("through" -> Json.fromLong(through), "ended" -> Json.True)))
      case None => j
    }
  }
  def recordById(id: String): Option[Json] = { ensureLoaded(); byId.get(id).map(i => record(metas(i))) }

  def warnings(maxBytes: Long): Seq[String] = {
    val live = segments.filter(s => s.isSealed && !s.archived)
    val unexported = live.count(!_.exported)
    if (live.map(_.bytes).sum > maxBytes && unexported > 0)
      Seq(s"$budgetName reached: $unexported unexported sealed segment(s) are kept; export them to free space")
    else Nil
  }

  def stats(maxBytes: Long): Json = {
    val byOutcome = mutable.LinkedHashMap.empty[String, Long]
    val byMachine = mutable.LinkedHashMap.empty[String, mutable.LinkedHashMap[String, Long]]
    val byReason = mutable.LinkedHashMap.empty[String, Long]
    val byKind = mutable.LinkedHashMap.empty[String, Long]
    metas.foreach { m =>
      byOutcome(m.outcome) = byOutcome.getOrElse(m.outcome, 0L) + 1
      if (m.format.nonEmpty) {  // a K-line, not a composition record
        byReason(m.openReason) = byReason.getOrElse(m.openReason, 0L) + 1
        byKind(m.kind) = byKind.getOrElse(m.kind, 0L) + 1
      }
      val per = byMachine.getOrElseUpdate(m.machine, mutable.LinkedHashMap.empty)
      per(m.outcome) = per.getOrElse(m.outcome, 0L) + 1
    }
    val live = segments.filterNot(_.archived)
    Json.obj(
      "byOutcome" -> Json.fromFields(byOutcome.map { case (k, v) => k -> Json.fromLong(v) }),
      "byMachine" -> Json.fromFields(byMachine.map { case (k, v) => k -> Json.fromFields(v.map { case (o, n) => o -> Json.fromLong(n) }) }),
      "byOpenReason" -> Json.fromFields(byReason.map { case (k, v) => k -> Json.fromLong(v) }),
      "byKind" -> Json.fromFields(byKind.map { case (k, v) => k -> Json.fromLong(v) }),
      "segments" -> Json.fromInt(live.length), "bytes" -> Json.fromLong(live.map(_.bytes).sum),
      "budget" -> Json.fromLong(maxBytes), "warnings" -> Json.arr(warnings(maxBytes).map(Json.fromString): _*))
  }

  def markExported(names: Set[String]): Unit = {
    segments.foreach(s => if (names(s.name)) s.exported = true); writeManifest(); refreshWarnings(lastMaxBytes)
  }

  def enforceBudget(maxBytes: Long): Unit = { enforceBudgetNow(maxBytes); refreshWarnings(maxBytes) }

  private def enforceBudgetNow(maxBytes: Long): Unit = {
    var moved = false
    def sealedBytes = segments.filter(s => s.isSealed && !s.archived).map(_.bytes).sum
    var go = true
    while (go && sealedBytes > maxBytes) {
      segments.find(s => s.isSealed && s.exported && !s.archived) match {
        case None => go = false  // never evict an unexported segment
        case Some(s) =>
          dir.foreach { d =>
            Files.createDirectories(d.resolve("archive"))
            Files.move(d.resolve(s.name), d.resolve("archive").resolve(s.name), StandardCopyOption.REPLACE_EXISTING)
          }
          s.archived = true; moved = true
      }
    }
    if (moved) {
      val gone = segments.filter(_.archived).map(_.name).toSet
      val kept = metas.filterNot(m => gone(m.segment))
      metas.clear(); byId.clear()
      kept.foreach { m => byId(m.id) = metas.length; metas += m }
      writeManifest(); writeIndex()
    }
  }
}

/** The tracker: one per engine instance. Callers hold the step lock. */
final class KlineTracker(val instance: String, val store: KlineStore, tick: () => Long) {
  import Kline._

  @volatile var capture: Boolean = false
  var feedbackHops: Int = 3
  var storeMaxBytes: Long = 2L * 1024 * 1024 * 1024
  /** klineMaxSpan: the longest window, applied to K-lines that open after it changes. */
  var maxSpan: Int = 256
  /** Phase 2, flow windows: whether new flow K-lines open, and the quiet steps that close one. */
  var flowCapture: Boolean = false
  var quietSteps: Int = 3
  // No budget check here: it would read the store at boot. The warning reaches
  // /api/health once the store has been read (SURFACE_SPEC "The K-line store").
  /** klineCapture on at boot (RE_KLINE_CAPTURE): capture reports on and starts,
    * as startCapture does, at the first step, reset, removal or baseline, so
    * boot reads no part of the store. */
  @volatile private var pendingStart = false
  def startCaptureOnDemand(): Unit = { capture = true; pendingStart = true }
  /** Starts a pending capture now. Every K-line read calls it first, so the
    * checkpoint's open K-lines are closed before the store answers anyone. */
  def beginIfPending(): Unit = if (pendingStart) startCapture()
  var longestPath: Int = 7
  private var fingerprint = ""
  private var lastStep = -1L
  private var lastCommit = 0L

  /** The last captured step's K-line delta and what asserted at it, for the
    * step response (SURFACE_SPEC "The step's K-line delta", "What each entry
    * reports about its fold"; RealityEngine_CI#972). */
  final case class StepDelta(step: Long, opened: Vector[Json], closed: Vector[Json], sustainEnded: Vector[String],
                             asserted: Map[(String, String), String])
  // The last few, so a reply stamped after another step committed still finds
  // its own (the route stamps outside stepLock).
  @volatile private var deltas: Vector[StepDelta] = Vector.empty
  def deltaFor(step: Long): Option[StepDelta] = deltas.find(_.step == step)
  private def openedJson(k: Open, step: Long): Json =
    Json.obj(
      "id"        -> Json.fromString(k.id),
      "focal"     -> Json.obj("machine" -> Json.fromString(k.machine),
                              "sequence" -> (if (k.kind == "flow") Json.Null else Json.fromString(k.sequence))),
      "open"      -> Json.obj("step" -> Json.fromLong(step), "reason" -> Json.fromString(k.reason)),
      "continues" -> (if (k.continues.isEmpty) Json.Null else Json.fromString(k.continues)))
  private def closedJson(k: Open, outcome: String, step: Long, difference: Json, subsumedBy: String): Json =
    Json.obj(
      "id"         -> Json.fromString(k.id),
      "outcome"    -> Json.fromString(outcome),
      "reason"     -> Json.Null,
      "close"      -> Json.obj("step" -> Json.fromLong(step)),
      "difference" -> difference,
      "subsumedBy" -> (if (subsumedBy.isEmpty) Json.Null else Json.fromString(subsumedBy)))

  final class Open(val machine: String, val sequence: String, val activator: String, var open: Json,
                   var held: List[String], val input: RegionMapping, val output: RegionMapping) {
    var id = ""
    var path = Vector.empty[Json]
    var refusedBy = ""
    var focalPairs = Vector.empty[Json]
    var focalActiveBefore: Json = Json.arr()
    var focalHeldBefore: Json = Json.arr()
    // re-kline/2 (SURFACE_SPEC "Windows", "Readings that pin the rules")
    var reason = "departure"
    var rank = 3
    var continues = ""
    // The K-lines spliced into this one, each at the first step it qualified,
    // as checkpoint objects (SURFACE_SPEC "Splices", RealityEngine_CI#1103).
    var spliced = Vector.empty[Json]
    var maxSpan = 256
    var rest = -1L
    var restIn = Map.empty[Int, Double]
    var restOut = Map.empty[Int, Double]
    val histIsre = mutable.TreeMap.empty[Long, Long]
    val histOsre = mutable.TreeMap.empty[Long, Long]
    var claim = ""
    // phase 2: a flow K-line (SURFACE_SPEC "Flow windows", readings 14-21)
    var kind = "episode"
    var quietStepsOf = 3
    var quiet = 0
    var episodes = Vector.empty[String]
    def openStep: Long = num(open, "step")
  }
  final class Sustain(val machine: String, val sequence: String, val event: String, var through: Long, val openStep: Long) {
    var id = ""
  }
  final case class Op(machine: String, region: RegionMapping, values: Vector[Double], sequenceIds: List[String])
  final class StepRecord(val step: Long, val commit: Long, val isre: TrajectoryEntry, val osre: TrajectoryEntry, val ops: List[Op]) {
    val changed = mutable.HashMap.empty[String, List[Active]]
    val asserted = mutable.HashMap.empty[(String, String), String]
    val regions = mutable.HashMap.empty[String, (RegionMapping, Option[RegionMapping])]
    /** The held output regions after this step (re-kline/4, RealityEngine_CI#1134). */
    var held: List[Snapshot.Held] = Nil
  }
  /** A continuation, opened at the start of the next step (reading 3). */
  final class Carry(val machine: String, val sequence: String, val reason: String, var continues: String,
                    val held: List[String]) {
    var kind = "episode"
  }

  private var open = Vector.empty[Open]
  private var sustain = Vector.empty[Sustain]
  private var carries = Vector.empty[Carry]
  /** What each K-line that asserted at the last step was then: its open and its path. */
  private val asserters = mutable.HashMap.empty[String, (Json, Vector[Json])]
  /** Machine name -> metadata.domain ("" undeclared). */
  private val domains = mutable.HashMap.empty[String, String]
  private var baselineSet = false
  /** Each machine's settled pair (reading 15): absent is the zero pair. */
  private val rest = mutable.HashMap.empty[String, (Long, Map[Int, Double], Map[Int, Double])]
  private val closed = mutable.HashMap.empty[String, (String, String, Long, Long)]
  private val ring = mutable.ArrayBuffer.empty[StepRecord]
  private val baseline = mutable.HashMap.empty[String, List[Active]]
  private var baselineHeld: List[Snapshot.Held] = Nil  // held before ring.head (#1134)
  private val current = mutable.HashMap.empty[String, List[Active]]

  private def recordFor(step: Long): Option[StepRecord] = ring.find(_.step == step)
  private def activeAt(machine: String, step: Long): List[Active] =
    ring.reverseIterator.filter(_.step <= step).collectFirst { case r if r.changed.contains(machine) => r.changed(machine) }
      .getOrElse(baseline.getOrElse(machine, Nil))
  /** The held regions of `machines` after `step`: the newest ring record at or
    * before it, else the state before the ring, as heldBefore (#1134). */
  private def heldAt(machines: Set[String], step: Long): Json =
    Snapshot.heldJson(ring.reverseIterator.find(_.step <= step).map(_.held).getOrElse(baselineHeld)
      .filter(h => machines.contains(h.machine)))

  def openIds: Seq[String] = open.map(_.id) ++ sustain.map(_.id)

  /** The active lists capture starts from, read from the running machines when
    * capture starts mid-drive and after a restore, so a path already in flight
    * opens an `entry` K-line (SURFACE_SPEC "Windows", openings). */
  def setBaseline(machines: Iterable[Machine], held: List[Snapshot.Held] = Nil): Unit = {
    beginIfPending()
    baseline.clear(); current.clear()
    baselineHeld = held
    machines.foreach(m => baseline(m.name) = activesOf(m))
    baselineSet = true
  }

  private def cellsIn(e: TrajectoryEntry, r: RegionMapping): Map[Int, Double] =
    if (e == null) Map.empty
    else e.nonZero.filter(c => c.index >= r.offset && c.index < r.offset + r.length).map(c => c.index -> c.value).toMap
  private def deviation(now: Map[Int, Double], rest: Map[Int, Double]): Long =
    now.count { case (i, v) => !rest.get(i).contains(v) }.toLong + rest.keys.count(i => !now.contains(i)).toLong
  private def rankOf(reason: String): Int = reason match {
    case "continuation" => 0
    case "entry" => 1
    case _ => 3
  }

  private sealed trait Touch { def machine: String; def sequence: String; def openStep: Long; def isNew: Boolean; def rank: Int; def activator: String; def isFlow: Boolean }
  private final class KTouch(val k: Open, val isNew: Boolean) extends Touch {
    def machine = k.machine; def sequence = k.sequence; def openStep = k.openStep; def rank = k.rank; def activator = k.activator
    var milestones = 0
    var outcome = ""
    var difference: Json = Json.Null
    var subsumedBy = ""
    var through = 0L
    var carry: Option[Carry] = None
    var isFlow = false
    var startHeld = List.empty[String]
  }
  private final class STouch(val id: String, val through: Long, val machine: String, val sequence: String, val openStep: Long) extends Touch {
    def isNew = false; def rank = 0; def activator = ""; def isFlow = false
  }

  def onStep(step: Long, commit: Long, sim: SimulationStep, machines: Iterable[Machine], isre: TrajectoryEntry,
             osre: TrajectoryEntry, fp: String, held: List[Snapshot.Held] = Nil): Unit = if (capture) {
    beginIfPending()
    fingerprint = fp
    val byName = mutable.TreeMap.empty[String, Machine](byBytes)
    machines.foreach(m => byName(m.name) = m)
    val results = sim.machineResults.values.map(r => r.machineName -> r).toMap
    if (ring.isEmpty && current.isEmpty && !baselineSet) byName.foreach { case (n, m) => baseline(n) = initialActivesOf(m) }
    baselineSet = false

    val rec = new StepRecord(step, commit, isre, osre,
      sim.mergeBatch.filterNot(_.hold).map(op => Op(op.machineName, op.region, op.values, op.sequenceIds)))
    rec.held = held
    val beforeOf = mutable.HashMap.empty[String, List[Active]]
    byName.foreach { case (n, m) =>
      m.perceptualMapping.foreach(pm => rec.regions(n) = (pm.input, Some(pm.output)))
      val now = activesOf(m)
      val before = current.getOrElse(n, baseline.getOrElse(n, initialActivesOf(m)))
      beforeOf(n) = before
      if (now != before) rec.changed(n) = now
      current(n) = now
    }

    byName.foreach { case (n, m) => domains(n) = m.domain }

    val touches = mutable.ArrayBuffer.empty[Touch]
    val holder = mutable.HashMap.empty[(String, String, String), String]
    open.foreach(k => k.held.foreach(e => holder((k.machine, k.sequence, e)) = k.id))
    sustain.foreach(s => holder((s.machine, s.sequence, s.event)) = s.id)
    val stillOpen = mutable.HashSet.empty[Open] ++ open
    val opened = mutable.ArrayBuffer.empty[Open]
    val nextCarries = mutable.ArrayBuffer.empty[Carry]
    val pending = carries
    carries = Vector.empty
    var claims = 0

    def newOpen(name: String, m: Machine, sid: String, reason: String, activator: String): Open = {
      val in = m.perceptualMapping.map(_.input).getOrElse(RegionMapping(0, 0))
      val out = m.perceptualMapping.map(_.output).getOrElse(RegionMapping(0, 0))
      val k = new Open(name, sid, activator, stamp(instance, 0, step, commit), Nil, in, out)
      k.reason = reason; k.rank = rankOf(reason); k.maxSpan = maxSpan
      recordFor(step - 1).foreach { r => k.rest = step - 1; k.restIn = cellsIn(r.isre, in); k.restOut = cellsIn(r.osre, out) }
      k.focalActiveBefore = activesJson(activeAt(name, step - 1))
      k.focalHeldBefore = heldAt(Set(name), step - 1)
      k
    }
    // Splices (SURFACE_SPEC "Splices", RealityEngine_CI#1103). K_i, which
    // asserted cell c = v at the last step (v not -1), splices into k, on
    // another CES of the same machine or of any other machine, when an event k
    // held or opened on at the start of this step reads c (its element there is
    // not -1) and the fold placed v there (ISRE[c] = v). One splice per pair, at
    // the first step it qualifies; it mutates neither.
    def findSplices(k: Open, startHeld: List[String]): Unit = recordFor(step - 1).foreach { before =>
      val events = byName.get(k.machine).flatMap(_.getAllSequences.find(_.id == k.sequence))
        .map(_.getAllVectors.map(e => e.id -> e).toMap).getOrElse(Map.empty)
      if (startHeld.nonEmpty && events.nonEmpty) {
        val in = k.input
        val isreIn = cellsIn(rec.isre, in)
        val found = mutable.LinkedHashMap.empty[String, (String, String, mutable.TreeMap[Int, Double])]
        before.ops.foreach { op =>
          op.values.zipWithIndex.foreach { case (v, i) =>
            val c = op.region.offset + i
            if (i < op.region.length && v != -1.0 && c >= in.offset && c < in.offset + in.length &&
                isreIn.getOrElse(c, 0.0) == v &&  // a cell the ISRE does not list is 0 (#1108)
                startHeld.exists(e => events.get(e).exists { ev =>
                  val idx = c - in.offset
                  idx < ev.getElements.length && !ev.getElements(idx).dontCare
                }))
              op.sequenceIds.foreach { sid =>
                // The same CES feeding itself is a star inside the member.
                if (!(op.machine == k.machine && sid == k.sequence))
                  before.asserted.get((op.machine, sid)).foreach { id =>
                    found.getOrElseUpdate(id, (op.machine, sid, mutable.TreeMap.empty[Int, Double]))._3(c) = v
                  }
              }
          }
        }
        found.toSeq.sortWith((a, b) => bytesLess(a._1, b._1)).foreach { case (from, (fm, fs, cells)) =>
          asserters.get(from).foreach { case (fromOpen, fromPath) =>
            if (from != k.id && !k.spliced.exists(sp => str(sp, "from") == from))
              k.spliced :+= Json.obj(
                "from" -> Json.fromString(from), "fromMachine" -> Json.fromString(fm),
                "fromSequence" -> Json.fromString(fs), "fromDomain" -> Json.fromString(domains.getOrElse(fm, "")),
                "step" -> Json.fromLong(step), "cells" -> cellsJson(cells.toMap), "fromOpen" -> fromOpen,
                "prefix" -> Json.arr(fromPath.filter(p => num(p, "step") <= step - 1): _*))
          }
        }
      }
    }

    byName.foreach { case (name, m) =>
      results.get(name).foreach { r =>
        val input = r.transitionResult.inputVector
        val inRegion = m.perceptualMapping.map(_.input).getOrElse(RegionMapping(0, 0))
        m.getAllSequences.sortBy(_.id)(byBytes).foreach { seq =>
          r.transitionResult.sequenceResults.get(seq.id).foreach { sr =>
            val sid = seq.id
            val events = seq.getAllVectors.map(e => e.id -> e).toMap
            val matched = sr.matchedVectors.toSet
            val activated = sr.activatedVectors.toSet
            def isActive(e: String) = events.get(e).exists(_.isActive)
            def isInitial(e: String) = events.get(e).exists(_.isInitial)
            val claimed = mutable.HashMap.empty[String, String]
            val newHere = mutable.ArrayBuffer.empty[Open]

            // 1. Continuations of the previous step's windowed closes.
            pending.filter(c => c.machine == name && c.sequence == sid).foreach { c =>
              val k = newOpen(name, m, sid, c.reason, c.held.headOption.getOrElse(""))
              k.held = c.held; k.continues = c.continues
              newHere += k
            }
            // 2. Entries: a non-initial event active before this step that no K-line holds.
            val carried = mutable.HashSet.empty[String] ++ newHere.flatMap(_.held)
            beforeOf.getOrElse(name, Nil).foreach { a =>
              if (a.sequence == sid && events.contains(a.event) && !isInitial(a.event) &&
                  !holder.contains((name, sid, a.event)) && !carried(a.event)) {
                val k = newOpen(name, m, sid, "entry", a.event)
                k.held = List(a.event); carried += a.event
                newHere += k
              }
            }
            val ordered = newHere.toVector.sortWith((a, b) => if (a.rank != b.rank) a.rank < b.rank else bytesLess(a.activator, b.activator))
            newHere.clear(); newHere ++= ordered
            // What a K-line held before this step's advance.
            val preHeld = carried.toSet ++ holder.keys.collect { case (`name`, `sid`, e) => e }

            // 3. Advance and close every held K-line, older first.
            val existing = open.filter(k => k.machine == name && k.sequence == sid).sortWith { (a, b) =>
              if (a.openStep != b.openStep) a.openStep < b.openStep
              else if (a.rank != b.rank) a.rank < b.rank else bytesLess(a.activator, b.activator)
            }
            (existing.map(k => (k, false)) ++ newHere.map(k => (k, true))).foreach { case (k, isNew) =>
              val myClaim = if (isNew) { if (k.claim.isEmpty) { claims += 1; k.claim = s"#new:$claims" }; k.claim } else k.id
              val t = new KTouch(k, isNew)
              t.startHeld = k.held
              val next = mutable.LinkedHashSet.empty[String]
              var completedBy = ""
              var firstFailed = ""
              k.held.foreach { e =>
                events.get(e).foreach { ev =>
                  if (matched(e)) {
                    val p = pathEntry(ev, step)
                    k.path :+= p
                    if (p.hcursor.get[Boolean]("milestone").getOrElse(false)) t.milestones += 1
                    if (ev.getNextVectorIds.isEmpty) { if (completedBy.isEmpty) completedBy = e }
                    else {
                      ev.getNextVectorIds.foreach { n =>
                        if (n == e) { if (!ev.isInitial && isActive(n)) next += n }  // a dwell; an initial self-list is no re-entry
                        else if (activated(n) || isInitial(n)) {
                          // A successor it activated, or an initial event it re-enters.
                          val h = holder.get((name, sid, n))
                          claimed.get(n) match {
                            case Some(who) if who != myClaim => if (k.refusedBy.isEmpty) k.refusedBy = who
                            case _ if !activated(n) && h.exists(_ != k.id) => if (k.refusedBy.isEmpty) k.refusedBy = h.get
                            case _ => claimed(n) = myClaim; next += n
                          }
                        } else holder.get((name, sid, n)) match {
                          case Some(h) if h != k.id => if (k.refusedBy.isEmpty) k.refusedBy = h
                          case Some(_) => next += n
                          case None => ()
                        }
                      }
                      if (ev.getOutputVectors.nonEmpty && isActive(e)) next += e
                    }
                  } else if (firstFailed.isEmpty) firstFailed = e
                }
              }
              if (completedBy.nonEmpty) {
                t.outcome = "completed"; t.through = step
                sustain :+= new Sustain(name, sid, completedBy, step, k.openStep)
              } else if (next.isEmpty) {
                if (k.refusedBy.nonEmpty) { t.outcome = "subsumed"; t.subsumedBy = k.refusedBy }
                else {
                  t.outcome = "abandoned"
                  val e = if (firstFailed.nonEmpty) firstFailed else k.held.head
                  t.difference = differenceOf(events(e), input, inRegion)
                }
              } else if (step - k.openStep + 1 >= k.maxSpan) {
                // Flow returning from another machine closes nothing: it splices
                // (SURFACE_SPEC "Splices", RealityEngine_CI#1103).
                t.outcome = "windowed"
                val c = new Carry(name, sid, "continuation", "", next.toList.sorted(byBytes)); nextCarries += c; t.carry = Some(c)
              }
              k.held = next.toList.sorted(byBytes)
              if (!isNew && t.outcome.nonEmpty) stillOpen -= k
              touches += t
            }

            // Sustains of this sequence.
            sustain.filter(s => s.machine == name && s.sequence == sid && s.id.nonEmpty).foreach { s =>
              if (matched(s.event)) s.through = step
              else { touches += new STouch(s.id, s.through, name, sid, s.openStep); s.through = -1 }
            }

            // 4. Departures: an initial event no K-line holds matched.
            val heldNow = (open.filter(k => k.machine == name && k.sequence == sid).flatMap(_.held) ++ newHere.flatMap(_.held)).toSet
            events.keys.toList.sorted(byBytes).foreach { eid =>
              val ev = events(eid)
              if (ev.isInitial && matched(eid) && !preHeld(eid) &&
                  !sustain.exists(s => s.machine == name && s.sequence == sid && s.event == eid && s.through == step)) {
                val k = newOpen(name, m, sid, "departure", eid)
                val p = pathEntry(ev, step)
                k.path = Vector(p)
                val t = new KTouch(k, true)
                t.startHeld = List(eid)
                if (p.hcursor.get[Boolean]("milestone").getOrElse(false)) t.milestones = 1
                var departs = true
                if (ev.getNextVectorIds.isEmpty) {
                  t.outcome = "completed"; t.through = step
                  sustain :+= new Sustain(name, sid, eid, step, step)
                } else {
                  ev.getNextVectorIds.foreach { n =>
                    if (n != eid && (activated(n) || (isInitial(n) && !heldNow(n))) && !claimed.contains(n)) {
                      claimed(n) = "#dep"; k.held = n :: k.held
                    }
                  }
                  k.held = k.held.sorted(byBytes)
                  if (k.held.isEmpty) departs = false
                }
                if (departs) touches += t
              }
            }
            opened ++= newHere
          }
        }
      }
    }
    sustain = sustain.filter(_.through >= 0)

    // Flow windows (phase 2), per machine, after its sequences (readings 14-21).
    byName.foreach { case (name, m) =>
      results.get(name).foreach { r =>
        val inRegion = m.perceptualMapping.map(_.input).getOrElse(RegionMapping(0, 0))
        val outRegion = m.perceptualMapping.map(_.output).getOrElse(RegionMapping(0, 0))
        val machineMatched = m.getAllSequences.sortBy(_.id)(byBytes).flatMap { seq =>
          r.transitionResult.sequenceResults.get(seq.id).toList.flatMap { sr =>
            val events = seq.getAllVectors.map(e => e.id -> e).toMap
            sr.matchedVectors.distinct.sorted(byBytes).flatMap(e => events.get(e).map(ev => (seq.id, ev)))
          }
        }
        val finalMatched = machineMatched.exists(_._2.getNextVectorIds.isEmpty)
        val nonInitialActive = current.getOrElse(name, Nil).exists { a =>
          m.getAllSequences.find(_.id == a.sequence).flatMap(_.getAllVectors.find(_.id == a.event)).exists(!_.isInitial)
        }
        val atRest = !finalMatched && !nonInitialActive
        val curIn = cellsIn(rec.isre, inRegion)
        val curOut = cellsIn(rec.osre, outRegion)
        val (restStep, restIn, restOut) = rest.getOrElse(name, (-1L, Map.empty[Int, Double], Map.empty[Int, Double]))
        var flow: Option[Open] = open.find(k => k.kind == "flow" && k.machine == name && stillOpen(k))
        var fresh = false
        def flowOpen(reason: String): Unit = {
          val k = newOpen(name, m, "", reason, "")
          k.kind = "flow"; k.rank = 0; k.quietStepsOf = quietSteps
          k.rest = restStep; k.restIn = restIn; k.restOut = restOut
          opened += k
          flow = Some(k); fresh = true
        }
        if (flow.isEmpty) pending.find(c => c.kind == "flow" && c.machine == name).foreach { c =>
          flowOpen("continuation"); flow.get.continues = c.continues
        }
        if (flow.isEmpty && flowCapture && (deviation(curIn, restIn) != 0 || deviation(curOut, restOut) != 0 || !atRest))
          flowOpen("departure")
        flow.foreach { fl =>
          machineMatched.foreach { case (sid, ev) => fl.path :+= pathEntry(ev, step).mapObject(_.add("sequence", Json.fromString(sid))) }
          val quiet = atRest && recordFor(step - 1).exists(p => cellsIn(p.isre, inRegion) == curIn && cellsIn(p.osre, outRegion) == curOut)
          fl.quiet = if (quiet) fl.quiet + 1 else 0
          val t = new KTouch(fl, fresh)
          t.isFlow = true
          if (fl.quiet >= fl.quietStepsOf) {
            t.outcome = "quiescent"
            rest(name) = (step, curIn, curOut)  // the machine settled here (reading 15)
          } else if (step - fl.openStep + 1 >= fl.maxSpan) {
            t.outcome = "windowed"
            val c = new Carry(name, "", "continuation", "", Nil); c.kind = "flow"
            nextCarries += c; t.carry = Some(c)
          }
          if (!fresh && t.outcome.nonEmpty) stillOpen -= fl
          touches += t
        }
      }
    }

    ring += rec

    // 5. Interest: this step on every K-line whose span covers it.
    touches.foreach {
      case t: KTouch =>
        val k = t.k
        val di = deviation(cellsIn(rec.isre, k.input), k.restIn)
        val dout = deviation(cellsIn(rec.osre, k.output), k.restOut)
        k.histIsre(di) = k.histIsre.getOrElse(di, 0L) + 1
        k.histOsre(dout) = k.histOsre.getOrElse(dout, 0L) + 1
      case _ => ()
    }

    // Ticks, in record order (a stable sort).
    val ordered = touches.toVector.sortWith { (a, b) =>
      if (a.machine != b.machine) bytesLess(a.machine, b.machine)
      else if (a.isFlow != b.isFlow) !a.isFlow  // a machine's flow K-line comes after its episodes (reading 20)
      else if (a.sequence != b.sequence) bytesLess(a.sequence, b.sequence)
      else if (a.openStep != b.openStep) a.openStep < b.openStep
      else if (a.rank != b.rank) a.rank < b.rank
      else bytesLess(a.activator, b.activator)
    }
    val out = mutable.ArrayBuffer.empty[Json]
    val dOpened = mutable.ArrayBuffer.empty[Json]
    val dClosed = mutable.ArrayBuffer.empty[Json]
    val dSustainEnded = mutable.ArrayBuffer.empty[String]
    ordered.zipWithIndex.foreach {
      case (t: KTouch, ti) if t.isFlow =>
        // A flow K-line: its machine's episodes that opened on this step,
        // ticked already (readings 19 and 20). It never splices.
        val k = t.k
        if (t.isNew) {
          val l = tick()
          k.open = k.open.mapObject(_.add("lamport", Json.fromLong(l)))
          k.id = s"$instance:$l"
        }
        ordered.take(ti).foreach {
          case e: KTouch if !e.isFlow && e.isNew && e.machine == t.machine && e.openStep == step => k.episodes :+= e.k.id
          case _ => ()
        }
        if (t.isNew) dOpened += openedJson(k, step)
        k.focalPairs :+= Json.obj("stepNumber" -> Json.fromLong(step),
          "isre" -> entryJson(rec.isre, Seq(k.input)), "osre" -> entryJson(rec.osre, Seq(k.output)),
          "contributions" -> Json.arr(rec.ops.filter(_.machine == k.machine).map(opJson): _*))
        if (t.outcome.nonEmpty) {
          val close = stamp(instance, tick(), step, commit)
          closed(k.id) = (k.machine, k.sequence, k.openStep, step)
          out += record(k, t.outcome, Json.Null, close, Json.Null, "", step, ring = true)
          dClosed += closedJson(k, t.outcome, step, Json.Null, "")
          t.carry.foreach(_.continues = k.id)
        }
      case (s: STouch, _) =>
        out += Json.obj("format" -> Json.fromString("re-kline-event/1"), "kline" -> Json.fromString(s.id),
          "event" -> Json.fromString("sustain-end"), "through" -> Json.fromLong(s.through),
          "at" -> stamp(instance, tick(), step, commit))
        dSustainEnded += s.id
      case (t: KTouch, _) =>
        val k = t.k
        if (t.isNew) {
          val l = tick()
          k.open = k.open.mapObject(_.add("lamport", Json.fromLong(l)))
          k.id = s"$instance:$l"
        }
        findSplices(k, t.startHeld)
        if (t.isNew) dOpened += openedJson(k, step)
        (0 until t.milestones).foreach(_ => tick())
        k.focalPairs :+= Json.obj("stepNumber" -> Json.fromLong(step),
          "isre" -> entryJson(rec.isre, Seq(k.input)), "osre" -> entryJson(rec.osre, Seq(k.output)),
          "contributions" -> Json.arr(rec.ops.filter(_.machine == k.machine).map(opJson): _*))
        if (t.outcome.nonEmpty) {
          val close = stamp(instance, tick(), step, commit)
          if (t.outcome == "completed")
            sustain.find(s => s.id.isEmpty && s.machine == k.machine && s.sequence == k.sequence).foreach(_.id = k.id)
          closed(k.id) = (k.machine, k.sequence, k.openStep, step)
          // Refused by a K-line that opened on this step: name it by its id,
          // assigned already, since the claimer comes first in record order.
          val subsumedBy = if (t.subsumedBy.startsWith("#new:")) opened.find(_.claim == t.subsumedBy).map(_.id).getOrElse(t.subsumedBy)
                           else t.subsumedBy
          out += record(k, t.outcome, Json.Null, close, t.difference, subsumedBy, t.through, ring = true)
          out ++= spliceRecords(k, t.outcome, close)
          dClosed += closedJson(k, t.outcome, step, t.difference, subsumedBy)
          t.carry.foreach(_.continues = k.id)
        }
    }
    // What asserted this step: contributor and feed searches at later steps read it.
    ordered.foreach {
      case t: KTouch if t.milestones > 0 || t.outcome == "completed" => rec.asserted((t.k.machine, t.k.sequence)) = t.k.id
      case _ => ()
    }
    sustain.foreach(s => if (s.through == step && s.id.nonEmpty) rec.asserted((s.machine, s.sequence)) = s.id)
    // What each K-line that asserted at this step was then: a splice from it at
    // the next step takes its open and its path through this step (it may have
    // closed here, or be sustaining after an earlier completion).
    val nextAsserters = mutable.HashMap.empty[String, (Json, Vector[Json])]
    rec.asserted.values.foreach { id =>
      if (!nextAsserters.contains(id))
        ordered.collectFirst { case t: KTouch if t.k.id == id => (t.k.open, t.k.path) }.orElse(asserters.get(id))
          .foreach(a => nextAsserters(id) = a)
    }
    asserters.clear(); asserters ++= nextAsserters
    deltas = (deltas.filterNot(_.step == step) :+
      StepDelta(step, dOpened.toVector, dClosed.toVector, dSustainEnded.toVector, rec.asserted.toMap)).takeRight(16)

    open = open.filter(stillOpen) ++ ordered.collect { case t: KTouch if t.isNew && t.outcome.isEmpty => t.k }
    carries = nextCarries.toVector
    lastStep = step; lastCommit = commit
    persist(out.toSeq)
    trimRing()
  }

  private def opJson(op: Op): Json = Json.obj("machine" -> Json.fromString(op.machine), "region" -> regionJsonOf(op.region),
    "values" -> Json.arr(op.values.map(d => Json.fromDoubleOrNull(d)): _*))
  private def regionJsonOf(r: RegionMapping): Json = Json.obj("offset" -> Json.fromInt(r.offset), "length" -> Json.fromInt(r.length))

  private def record(k: Open, outcome: String, reason: Json, close: Json, difference: Json, subsumedBy: String,
                     sustainThrough: Long, ring: Boolean): Json = {
    var scope = List(k.machine)
    var contributors = Vector.empty[Json]
    var truncated = false
    var pairs: Json = Json.arr(k.focalPairs: _*)
    var activeBefore = k.focalActiveBefore
    var heldBefore = k.focalHeldBefore
    var activeAfter: Json = Json.arr()
    var shared = List.empty[Int]
    val closeStep = num(close, "step")
    if (ring) {
      var frontier = List((k.machine, k.openStep, closeStep))
      val seen = mutable.HashSet(k.id)
      val found = mutable.ArrayBuffer.empty[(Int, String, Long, String)]
      var hop = 1
      while (frontier.nonEmpty) {
        val next = mutable.ArrayBuffer.empty[(String, Long, Long)]
        frontier.foreach { case (fm, from, to) =>
          val region = if (fm == k.machine) Some(k.input) else recordFor(to).flatMap(_.regions.get(fm)).map(_._1)
          (from to to).foreach { s =>
            recordFor(s - 1) match {
              case None => if (s - 1 >= 0) truncated = true
              case Some(prev) =>
                prev.ops.foreach { op =>
                  if (op.machine != fm && region.exists(overlaps(op.region, _))) op.sequenceIds.foreach { sq =>
                    prev.asserted.get((op.machine, sq)).foreach { id =>
                      if (!seen(id)) {
                        if (hop > feedbackHops) truncated = true
                        else {
                          seen += id
                          val (cf, ct) = closed.get(id).map(c => (c._3, c._4)).getOrElse((s - 1, s - 1))
                          found += ((hop, op.machine, cf, id))
                          next += ((op.machine, cf, ct))
                        }
                      }
                    }
                  }
                }
            }
          }
        }
        frontier = next.toList
        hop += 1
      }
      val sorted = found.sortWith { (a, b) =>
        if (a._1 != b._1) a._1 < b._1 else if (a._2 != b._2) bytesLess(a._2, b._2)
        else if (a._3 != b._3) a._3 < b._3 else bytesLess(a._4, b._4)
      }
      contributors = sorted.map { case (h, m, _, id) =>
        Json.obj("kline" -> Json.fromString(id), "machine" -> Json.fromString(m), "hops" -> Json.fromInt(h)) }.toVector
      scope = (k.machine :: sorted.map(_._2).toList).distinct.sorted(byBytes)
      recordFor(closeStep).foreach { last =>
        val inputs = scope.flatMap(n => last.regions.get(n).map(_._1))
        val outputs = scope.flatMap(n => last.regions.get(n).flatMap(_._2))
        val cells = mutable.TreeSet.empty[Int]
        outputs.foreach { o =>
          last.regions.foreach { case (n, (_, out)) =>
            if (!scope.contains(n)) out.foreach { x =>
              (math.max(o.offset, x.offset) until math.min(o.offset + o.length, x.offset + x.length)).foreach(cells += _)
            }
          }
        }
        shared = cells.toList
        val ps = (k.openStep to closeStep).flatMap(recordFor).map { r =>
          Json.obj("stepNumber" -> Json.fromLong(r.step), "isre" -> entryJson(r.isre, inputs), "osre" -> entryJson(r.osre, outputs),
            "contributions" -> Json.arr(r.ops.filter(op => scope.contains(op.machine))
              .sortWith((a, b) => if (a.region.offset != b.region.offset) a.region.offset < b.region.offset else bytesLess(a.machine, b.machine))
              .map(opJson): _*))
        }
        if (ps.nonEmpty) pairs = Json.arr(ps: _*)
      }
      activeBefore = activesJson(scope.flatMap(n => activeAt(n, k.openStep - 1)))
      heldBefore = heldAt(scope.toSet, k.openStep - 1)
      activeAfter = activesJson(scope.flatMap(n => activeAt(n, closeStep)))
    } else truncated = true
    val completed = outcome == "completed"
    def hist(h: mutable.TreeMap[Long, Long]) = Json.arr(h.toSeq.map { case (d, n) => Json.arr(Json.fromLong(d), Json.fromLong(n)) }: _*)
    foldRuns(Json.obj(
      "format" -> Json.fromString("re-kline/4"),
      "id" -> Json.fromString(k.id),
      "kind" -> Json.fromString(k.kind),
      "corpus" -> Json.obj("algorithm" -> Json.fromString("sha256/resident-declared-v1"), "fingerprint" -> Json.fromString(fingerprint)),
      "focal" -> Json.obj("machine" -> Json.fromString(k.machine),
        "sequence" -> (if (k.kind == "flow") Json.Null else Json.fromString(k.sequence))),
      "outcome" -> Json.fromString(outcome),
      "reason" -> reason,
      "open" -> k.open.mapObject(_.add("reason", Json.fromString(k.reason))),
      "continues" -> (if (k.continues.nonEmpty) Json.fromString(k.continues) else Json.Null),
      "episodes" -> Json.arr(k.episodes.map(Json.fromString): _*),
      "interest" -> Json.obj("rest" -> (if (k.rest < 0) Json.Null else Json.fromLong(k.rest)),
        "isre" -> hist(k.histIsre), "osre" -> hist(k.histOsre)),
      "window" -> Json.obj("maxSpan" -> Json.fromInt(k.maxSpan),
        "quietSteps" -> (if (k.kind == "flow") Json.fromInt(k.quietStepsOf) else Json.Null)),
      "close" -> close,
      "path" -> Json.arr(k.path: _*),
      "difference" -> difference,
      "subsumedBy" -> (if (subsumedBy.nonEmpty) Json.fromString(subsumedBy) else Json.Null),
      "sustain" -> Json.obj("through" -> Json.fromLong(if (completed) sustainThrough else closeStep), "ended" -> Json.fromBoolean(!completed)),
      "scope" -> Json.arr(scope.map(Json.fromString): _*),
      "contributors" -> Json.arr(contributors: _*),
      "feedbackTruncated" -> Json.fromBoolean(truncated),
      "sharedCells" -> Json.arr(shared.map(Json.fromInt): _*),
      "activeBefore" -> activeBefore,
      "heldBefore" -> heldBefore,
      "activeAfter" -> activeAfter,
      "pairs" -> pairs,
      "outputs" -> Json.obj("outputVector" -> Json.Null, "mergedOutputVector" -> Json.Null)))
  }

  /** k's splice records, closing with outcome at close, in order of (step, from),
    * each ticked after k's own record (SURFACE_SPEC "Splices", RealityEngine_CI#1103). */
  private def spliceRecords(k: Open, outcome: String, close: Json): Vector[Json] = {
    val intoDomain = domains.getOrElse(k.machine, "")
    def domainJson(d: String) = if (d.isEmpty) Json.Null else Json.fromString(d)
    k.spliced.sortWith { (a, b) =>
      val sa = num(a, "step"); val sb = num(b, "step")
      if (sa != sb) sa < sb else bytesLess(str(a, "from"), str(b, "from"))
    }.map { sp =>
      val step = num(sp, "step")
      val fromMachine = str(sp, "fromMachine"); val fromDomain = str(sp, "fromDomain")
      val open = sp.hcursor.downField("fromOpen").focus.getOrElse(Json.obj()).mapObject(_.add("reason", Json.fromString("splice")))
      val l = tick()
      Json.obj(
        "format" -> Json.fromString("re-kline/4"),
        "id" -> Json.fromString(s"$instance:$l"),
        "kind" -> Json.fromString("splice"),
        "corpus" -> Json.obj("algorithm" -> Json.fromString("sha256/resident-declared-v1"), "fingerprint" -> Json.fromString(fingerprint)),
        "focal" -> Json.obj("machine" -> Json.fromString(k.machine), "sequence" -> Json.fromString(k.sequence)),
        "outcome" -> Json.fromString(outcome),
        "open" -> open,
        "close" -> close,
        // The machine change at the splice point (owner, 2026-12-20).
        "splice" -> Json.obj(
          "step" -> Json.fromLong(step),
          "cells" -> sp.hcursor.downField("cells").focus.getOrElse(Json.arr()),
          "change" -> Json.fromString(if (fromMachine == k.machine) "sequence" else if (fromDomain == intoDomain) "machine" else "domain"),
          "from" -> Json.obj("kline" -> Json.fromString(str(sp, "from")), "machine" -> Json.fromString(fromMachine),
            "sequence" -> Json.fromString(str(sp, "fromSequence")), "domain" -> domainJson(fromDomain)),
          "into" -> Json.obj("kline" -> Json.fromString(k.id), "machine" -> Json.fromString(k.machine),
            "sequence" -> Json.fromString(k.sequence), "domain" -> domainJson(intoDomain))),
        "path" -> Json.arr((sp.hcursor.downField("prefix").as[Vector[Json]].getOrElse(Vector.empty) ++
          k.path.filter(p => num(p, "step") >= step)): _*))
    }
  }

  private def closeAll(reason: String): Seq[Json] = {
    val step = math.max(0L, lastStep)
    val recs = open.sortWith((a, b) =>
      if (a.machine != b.machine) bytesLess(a.machine, b.machine)
      else if (a.sequence != b.sequence) bytesLess(a.sequence, b.sequence) else a.openStep < b.openStep
    ).flatMap { k =>
      val close = stamp(instance, tick(), step, lastCommit)
      record(k, "interrupted", Json.fromString(reason), close, Json.Null, "", step, ring = true) +: spliceRecords(k, "interrupted", close)
    }
    val ends = sustain.filter(_.id.nonEmpty)
      .sortWith((a, b) => if (a.machine != b.machine) bytesLess(a.machine, b.machine) else bytesLess(a.sequence, b.sequence))
      .map(s => Json.obj("format" -> Json.fromString("re-kline-event/1"), "kline" -> Json.fromString(s.id),
        "event" -> Json.fromString("sustain-end"), "through" -> Json.fromLong(s.through),
        "at" -> stamp(instance, tick(), step, lastCommit)))
    recs ++ ends
  }

  def onReset(): Unit = if (capture) {
    beginIfPending()
    val out = closeAll("reset")
    open = Vector.empty; sustain = Vector.empty; carries = Vector.empty
    asserters.clear()
    rest.clear()  // every machine's rest is the zero pair again (reading 15)
    persist(out)
    ring.clear(); baseline.clear(); baselineHeld = Nil; current.clear(); lastStep = -1L; baselineSet = false
  }

  def onMachineRemoved(machineName: String): Unit = if (capture) {
    beginIfPending()
    val (gone, keep) = open.partition(_.machine == machineName)
    val (sGone, sKeep) = sustain.partition(_.machine == machineName)
    open = gone; sustain = sGone
    val out = closeAll("machine-removed")
    open = keep; sustain = sKeep
    carries = carries.filterNot(_.machine == machineName)
    rest -= machineName
    current -= machineName
    persist(out)
  }

  /** A re-deployment swapped in at the boundary after the last committed step
    * (SURFACE_SPEC "Re-deployment", #972): the open K-lines of the changed
    * sequences (changed or removed) close interrupted "machine-redeployed" and
    * their sustains end. A removed sequence's active events leave the active
    * list; a changed one's stay, so an `entry` opens on them at the next step. */
  def onMachineRedeployed(machineName: String, changed: Set[String], removed: Set[String]): Unit =
    if (capture && changed.nonEmpty) {
      beginIfPending()
      def hit(m: String, s: String) = m == machineName && changed.contains(s)
      val (gone, keep) = open.partition(k => hit(k.machine, k.sequence))
      val (sGone, sKeep) = sustain.partition(s => hit(s.machine, s.sequence))
      open = gone; sustain = sGone
      val out = closeAll("machine-redeployed")
      open = keep; sustain = sKeep
      carries = carries.filterNot(c => hit(c.machine, c.sequence))
        current.get(machineName).foreach(l => current(machineName) = l.filterNot(a => removed.contains(a.sequence)))
      persist(out)
    }

  private def checkpointJson: Json = Json.obj(
    "format" -> Json.fromString("re-kline-open/2"), "step" -> Json.fromLong(lastStep), "commit" -> Json.fromLong(lastCommit),
    "fingerprint" -> Json.fromString(fingerprint),
    "open" -> Json.arr(open.map(k => Json.obj(
      "id" -> Json.fromString(k.id), "machine" -> Json.fromString(k.machine), "sequence" -> Json.fromString(k.sequence),
      "activator" -> Json.fromString(k.activator), "open" -> k.open, "held" -> Json.arr(k.held.map(Json.fromString): _*),
      "path" -> Json.arr(k.path: _*), "refusedBy" -> Json.fromString(k.refusedBy),
      "focalPairs" -> Json.arr(k.focalPairs: _*), "focalActiveBefore" -> k.focalActiveBefore,
      "focalHeldBefore" -> k.focalHeldBefore,
      "focalActiveAfter" -> activesJson(current.getOrElse(k.machine, Nil)),
      "input" -> regionJsonOf(k.input), "output" -> regionJsonOf(k.output),
      "reason" -> Json.fromString(k.reason), "rank" -> Json.fromInt(k.rank), "continues" -> Json.fromString(k.continues),
      "splices" -> Json.arr(k.spliced: _*),
      "maxSpan" -> Json.fromInt(k.maxSpan), "rest" -> Json.fromLong(k.rest),
      "restIn" -> cellsJson(k.restIn), "restOut" -> cellsJson(k.restOut),
      "histIsre" -> histJson(k.histIsre), "histOsre" -> histJson(k.histOsre),
      "kind" -> Json.fromString(k.kind), "quietSteps" -> Json.fromInt(k.quietStepsOf), "quiet" -> Json.fromInt(k.quiet),
      "episodes" -> Json.arr(k.episodes.map(Json.fromString): _*))): _*),
    "sustain" -> Json.arr(sustain.map(s => Json.obj("id" -> Json.fromString(s.id), "machine" -> Json.fromString(s.machine),
      "sequence" -> Json.fromString(s.sequence), "event" -> Json.fromString(s.event), "through" -> Json.fromLong(s.through))): _*))

  private def cellsJson(m: Map[Int, Double]) =
    Json.arr(m.toSeq.sortBy(_._1).map { case (i, v) => Json.arr(Json.fromInt(i), Json.fromDoubleOrNull(v)) }: _*)
  private def histJson(h: mutable.TreeMap[Long, Long]) =
    Json.arr(h.toSeq.map { case (d, n) => Json.arr(Json.fromLong(d), Json.fromLong(n)) }: _*)

  private def persist(out: Seq[Json]): Unit = {
    store.append(out, fingerprint, lastCommit)
    store.checkpoint(checkpointJson)
    store.enforceBudget(storeMaxBytes)
  }

  /** At boot: close every K-line in the checkpoint `interrupted` (shutdown) at its step. */
  def recover(): Unit = store.readCheckpoint().foreach { cp =>
    val step = num(cp, "step"); val commit = num(cp, "commit")
    fingerprint = str(cp, "fingerprint"); lastStep = step; lastCommit = commit
    val c = cp.hcursor
    val recs = c.downField("open").as[Vector[Json]].getOrElse(Vector.empty).map { o =>
      val oc = o.hcursor
      val k = new Open(str(o, "machine"), str(o, "sequence"), str(o, "activator"), oc.downField("open").focus.getOrElse(Json.Null),
        Nil, RegionMapping(0, 0), RegionMapping(0, 0))
      k.id = str(o, "id")
      k.path = oc.downField("path").as[Vector[Json]].getOrElse(Vector.empty)
      k.focalPairs = oc.downField("focalPairs").as[Vector[Json]].getOrElse(Vector.empty)
      k.focalActiveBefore = oc.downField("focalActiveBefore").focus.getOrElse(Json.arr())
      k.focalHeldBefore = oc.downField("focalHeldBefore").focus.getOrElse(Json.arr())  // none before re-kline/4 (#1134)
      // re-kline/2's window state; a re-kline-open/1 checkpoint has none.
      oc.get[String]("reason").foreach(k.reason = _)
      oc.get[String]("continues").foreach(k.continues = _)
      k.spliced = oc.get[Vector[Json]]("splices").getOrElse(Vector.empty)
      oc.get[Int]("maxSpan").foreach(k.maxSpan = _)
      oc.get[Long]("rest").foreach(k.rest = _)
      oc.get[List[List[Long]]]("histIsre").getOrElse(Nil).foreach { case List(d, n) => k.histIsre(d) = n; case _ => () }
      oc.get[List[List[Long]]]("histOsre").getOrElse(Nil).foreach { case List(d, n) => k.histOsre(d) = n; case _ => () }
      oc.get[String]("kind").foreach(k.kind = _)
      oc.get[Int]("quietSteps").foreach(k.quietStepsOf = _)
      k.episodes = oc.get[Vector[String]]("episodes").getOrElse(Vector.empty)
      val close = stamp(instance, tick(), step, commit)
      record(k, "interrupted", Json.fromString("shutdown"), close, Json.Null, "", step, ring = false)
        .mapObject(_.add("activeAfter", oc.downField("focalActiveAfter").focus.getOrElse(Json.arr()))) +:
        spliceRecords(k, "interrupted", close)
    }.flatten
    val ends = c.downField("sustain").as[Vector[Json]].getOrElse(Vector.empty).filter(s => str(s, "id").nonEmpty).map { s =>
      Json.obj("format" -> Json.fromString("re-kline-event/1"), "kline" -> Json.fromString(str(s, "id")),
        "event" -> Json.fromString("sustain-end"), "through" -> Json.fromLong(num(s, "through")),
        "at" -> stamp(instance, tick(), step, commit))
    }
    open = Vector.empty; sustain = Vector.empty
    persist(recs ++ ends)
    lastStep = -1L
  }

  /** klineCapture turned on (at boot or at runtime): capture starts afresh,
    * first closing what the checkpoint holds, as at boot. Turning it off is
    * `capture = false`, which leaves the store and its checkpoint untouched. */
  def startCapture(): Unit = {
    pendingStart = false
    open = Vector.empty; sustain = Vector.empty; carries = Vector.empty
    asserters.clear(); baselineSet = false; rest.clear()
    closed.clear(); ring.clear(); baseline.clear(); current.clear()
    lastStep = -1L
    capture = true
    recover()
  }

  private def trimRing(): Unit = {
    // W = klineMaxSpan x (hops + 1) (SURFACE_SPEC "Windows", the span limit).
    var keepFrom = lastStep - math.max(1, maxSpan * (feedbackHops + 1))
    open.foreach(k => keepFrom = math.min(keepFrom, k.openStep - 1))
    while (ring.nonEmpty && ring.head.step < keepFrom) {
      ring.head.changed.foreach { case (n, l) => baseline(n) = l }
      baselineHeld = ring.head.held
      ring.remove(0)
    }
    closed.filterInPlace { case (_, c) => c._4 >= keepFrom - 1 }
  }

  // ── Routes' bodies ─────────────────────────────────────────────────────────

  def openJson: Json = Json.obj("commit" -> Json.fromLong(lastCommit), "open" -> Json.arr(
    open.sortWith((a, b) =>
      if (a.machine != b.machine) bytesLess(a.machine, b.machine)
      else if (a.sequence != b.sequence) bytesLess(a.sequence, b.sequence) else a.openStep < b.openStep
    ).map(k => Json.obj("id" -> Json.fromString(k.id), "kind" -> Json.fromString(k.kind),
      "focal" -> Json.obj("machine" -> Json.fromString(k.machine),
        "sequence" -> (if (k.kind == "flow") Json.Null else Json.fromString(k.sequence))),
      "open" -> k.open, "path" -> Json.arr(k.path: _*), "held" -> Json.arr(k.held.map(Json.fromString): _*))): _*))

  def list(outcome: Option[String], machine: Option[String], sequence: Option[String], since: Long, limit0: Int,
           kind: Option[String] = None, openReason: Option[String] = None): Json = {
    val limit = math.min(1000, math.max(1, if (limit0 <= 0) 100 else limit0))
    val sel = store.metas.filter(m => m.closeCommit >= since && outcome.forall(_ == m.outcome) &&
      machine.forall(_ == m.machine) && sequence.forall(_ == m.sequence) &&
      kind.forall(_ == m.kind) && openReason.forall(_ == m.openReason)).toVector
    val out = mutable.ArrayBuffer.empty[Json]
    var next: Json = Json.Null
    var i = 0
    var stop = false
    while (!stop && i < sel.length) {  // a page holds whole commits
      var j = i
      while (j < sel.length && sel(j).closeCommit == sel(i).closeCommit) j += 1
      if (out.nonEmpty && out.length + (j - i) > limit) { next = Json.fromLong(sel(i).closeCommit); stop = true }
      else {
        (i until j).foreach(x => out += store.record(sel(x)))
        i = j
        if (out.length >= limit && i < sel.length) { next = Json.fromLong(sel(i).closeCommit); stop = true }
      }
    }
    Json.obj("klines" -> Json.arr(out.toSeq: _*), "next" -> next)
  }

  def get(id: String): Option[Json] = store.recordById(id)
  def stats: Json = store.stats(storeMaxBytes)

  def exportBundle(outcomes: Set[String], since: Long, machines: Set[String]): String = {
    val body = new StringBuilder
    var count = 0
    val segs = mutable.HashSet.empty[String]
    // One record format per bundle: an export that spans the format change
    // stops at it (reading 13).
    val sel = store.metas.filter(m => m.closeCommit >= since && (outcomes.isEmpty || outcomes(m.outcome)) &&
      (machines.isEmpty || machines(m.machine))).toVector
    val format = sel.headOption.map(_.format).getOrElse("")
    sel.takeWhile(_.format == format).foreach { m =>
      body.append(store.raw(m)).append('\n'); count += 1
      store.rawEvents(m.id).foreach { e => body.append(e).append('\n'); count += 1 }
      segs += m.segment
    }
    store.markExported(segs.toSet)
    val header = Json.obj(
      "format" -> Json.fromString(format match {
        case "re-kline/1" => "re-kline-bundle/1"
        case "re-kline/2" => "re-kline-bundle/2"
        case "re-kline/3" => "re-kline-bundle/3"
        case _ => "re-kline-bundle/4"
      }),
      "source" -> Json.obj("instance" -> Json.fromString(instance)),
      "corpus" -> Json.obj("algorithm" -> Json.fromString("sha256/resident-declared-v1"), "fingerprint" -> Json.fromString(fingerprint)),
      "controls" -> {
        val c = Json.obj("klineCapture" -> Json.fromBoolean(capture), "klineFeedbackHops" -> Json.fromInt(feedbackHops),
          "klineStoreMaxBytes" -> Json.fromLong(storeMaxBytes))
        if (format == "re-kline/1") c
        else c.mapObject(_.add("klineMaxSpan", Json.fromInt(maxSpan)).add("klineFlowCapture", Json.fromBoolean(flowCapture))
          .add("klineQuietSteps", Json.fromInt(quietSteps)))
      },
      "count" -> Json.fromInt(count), "sha256" -> Json.fromString(sha256Hex(body.toString)))
    jcs(header) + "\n" + body.toString
  }
}

object KlineTracker {
  /** The engine's tracker: an allocated instance's store under
    * <INSTANCE_KLINE_DIR>/<uuid>/ (the parent defaulting to the clock
    * directory's sibling), in memory for a minted one. The store opens
    * whatever the klineCapture control says; RE_KLINE_CAPTURE=1 sets capture's
    * initial value (the control's default is false until the PE half lands). */
  def forEngine(instance: String, tick: () => Long, env: Map[String, String] = sys.env): KlineTracker = {
    val capture = env.get("RE_KLINE_CAPTURE").exists(v => v == "1" || v == "true")
    val allocated = env.getOrElse("INSTANCE_UUID", "").toLowerCase
    val dir = if (allocated == instance) {
      val parent = env.get("INSTANCE_KLINE_DIR").filter(_.nonEmpty).map(Paths.get(_)).getOrElse {
        val clockDir = env.get("INSTANCE_CLOCK_DIR").filter(_.nonEmpty).map(Paths.get(_))
          .getOrElse(Paths.get(sys.props("user.home"), ".reality-engine", "clock"))
        clockDir.toAbsolutePath.getParent.resolve("klines")
      }
      Some(parent.resolve(instance))
    } else None
    val t = new KlineTracker(instance, new KlineStore(dir), tick)
    if (capture) {
      System.err.println(s"K-line capture on — store ${dir.map(_.toString).getOrElse("in memory")} (read on demand)")
      t.startCaptureOnDemand()
    }
    t
  }

  /** Longest initial-to-final path in the resident corpus, self-loops ignored. */
  def longestPath(machines: Iterable[Machine]): Int = {
    var longest = 1
    machines.foreach(_.getAllSequences.foreach { seq =>
      val events = seq.getAllVectors.map(e => e.id -> e).toMap
      def walk(id: String, seen: Set[String]): Int = events.get(id) match {
        case None => 0
        case Some(e) => 1 + (0 :: e.getNextVectorIds.filterNot(seen.contains).filterNot(_ == id).map(n => walk(n, seen + id))).max
      }
      events.values.filter(_.isInitial).foreach(e => longest = math.max(longest, walk(e.id, Set.empty)))
    })
    longest
  }
}
