package com.realityengine.perception.api

import io.circe.Json
import io.circe.syntax._
import sttp.client3._

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.util.concurrent.LinkedBlockingQueue
import scala.collection.mutable
import scala.concurrent.duration._

/** The frame starter (SURFACE_SPEC "Frame starter"; CONTINUATIONS_APPROVAL_CHAIN
  * "Frames started by a Perception Engine"; RealityEngine_CI#972, C2).
  *
  * The PE instigates and the lifecycle governs. After each push, off the push
  * path and in step order, the starter opens a frame per opened K-line
  * (POST {LIFECYCLE_URL}/klines/frames, keyed by re-frame-key/1), records a
  * governed firing (resuming k0 at the frame's first), and closes the frame at
  * the K-line's close. `self` holds its instance's sole-use key, `oracle` the
  * shared key; a `delegate` holds none and sends the same facts to its oracle's
  * PE, which records a concurrence or a divergence. A sandbox replica
  * (PE_SANDBOX=1) accepts only `off`. As C++.
  */
final class FrameStarter(realityEngineUrl: String, backend: SttpBackend[Identity, Any]) {
  private val lock = new Object
  private val queue = new LinkedBlockingQueue[Json]()
  @volatile private var worker: Thread = null
  private var role = "off"
  private var oracle = ""
  private var reInstance = ""
  private val klineFrames = mutable.Map.empty[String, String] // kline id -> frame id (this PE's)
  private val keyFrames = mutable.Map.empty[String, String]   // shared key -> frame id (an oracle's)
  private val machineIds = mutable.Map.empty[String, String]  // machine name -> id, from the RE
  private var pending = Vector.empty[Json]                    // delegate requests for keys not opened yet
  // Which K-lines are framed (owner, 2026-12-04): none by default. A K-line is
  // framed when, at its open, its machine (and sequence, when named) is
  // selected; it keeps its frame to its close.
  private var select = Vector.empty[(String, Option[String])]
  private val delegated = mutable.Set.empty[String]           // a delegate's selected K-lines, open
  // frame id -> the key that opened it: a frame is followed to its close with
  // it, whatever the role or the selection does after (owner, 2026-12-04).
  private val frameKeys = mutable.Map.empty[String, String]
  @volatile private var busy = false
  private var last = Vector.empty[Json]
  private var started, resumed, closed, concurrences, divergences, undelivered, errors = 0L

  private def secretsDir: String =
    sys.env.get("RE_SECRETS_DIR").filter(_.nonEmpty).getOrElse(sys.props("user.home") + "/.reality-engine/secrets") +
      "/RealityEngine_CI/"

  private def readKey(name: String): String =
    try new String(Files.readAllBytes(Paths.get(secretsDir + name)), StandardCharsets.UTF_8).linesIterator.nextOption().getOrElse("").trim
    catch { case _: Exception => "" }

  // LIFECYCLE_URL, else the address startUniverse.sh --assets writes beside the
  // keys (lifecycle-starter.url), read at use: the stack starts after the PEs.
  private def lifecycleUrl: String =
    sys.env.get("LIFECYCLE_URL").filter(_.nonEmpty).getOrElse(readKey("lifecycle-starter.url")).reverse.dropWhile(_ == '/').reverse

  private def parse(body: Either[String, String]): Json =
    io.circe.parser.parse(body.fold(identity, identity)).getOrElse(Json.Null)

  private def instanceUuid: String = lock.synchronized {
    if (reInstance.isEmpty)
      reInstance = scala.util.Try(parse(basicRequest.get(uri"$realityEngineUrl/api/engine/clock").response(asString).send(backend).body)
        .hcursor.get[String]("instance").getOrElse("")).getOrElse("")
    reInstance
  }

  /** Validates and applies a frameStarter / frameOracle change: the refusal's
    * status and message, or None. A missing field keeps its value. */
  def set(starter: Option[Json], oracleId: Option[Json]): Option[(Int, String)] = {
    val r = starter match {
      case Some(j) => j.asString
      case None    => Some(lock.synchronized(role))
    }
    r match {
      case None => Some(400 -> "frameStarter requires a string")
      case Some(next) =>
        val o = oracleId.flatMap(_.asString).orElse(if (next == "delegate") Some(lock.synchronized(oracle)).filter(_.nonEmpty) else None)
        if (!Set("off", "self", "oracle", "delegate")(next)) Some(400 -> "frameStarter must be off, self, oracle or delegate")
        else if (sys.env.get("PE_SANDBOX").exists(v => v == "1" || v == "true") && next != "off")
          Some(409 -> "a sandbox replica starts no frames")
        else if (next == "delegate" && o.isEmpty) Some(409 -> "a delegate needs frameOracle")
        else if (next == "oracle" && readKey("lifecycle-starter-shared.token").isEmpty)
          Some(409 -> "frameStarter oracle requires its key")
        else if (next == "self" && { val u = instanceUuid; u.isEmpty || readKey(s"lifecycle-starter-$u.token").isEmpty })
          Some(409 -> "frameStarter self requires its key")
        else {
          lock.synchronized {
            role = next
            oracle = if (next == "delegate") o.getOrElse("") else ""
            if (next != "off" && worker == null) {
              worker = new Thread(() => loop(), "frame-starter")
              worker.setDaemon(true)
              worker.start()
            }
          }
          None
        }
    }
  }

  /** A frameSelect value, an array of {machine, sequence?}; None when malformed. */
  def parseSelect(v: Json): Option[Vector[(String, Option[String])]] =
    v.asArray.flatMap { arr =>
      val parsed = arr.map { e =>
        val m = e.hcursor.get[String]("machine").toOption.filter(_.nonEmpty)
        val q = e.hcursor.downField("sequence").focus
        (m, q) match {
          case (Some(name), None)                    => Some(name -> None)
          case (Some(name), Some(j)) if j.isNull     => Some(name -> None)
          case (Some(name), Some(j)) if j.isString   => Some(name -> j.asString)
          case _                                     => None
        }
      }
      if (parsed.forall(_.isDefined)) Some(parsed.flatten) else None
    }
  def setSelect(v: Vector[(String, Option[String])]): Unit = lock.synchronized { select = v }
  def selectJson: Json = lock.synchronized {
    Json.arr(select.map { case (m, q) => q.fold(Json.obj("machine" -> m.asJson))(s => Json.obj("machine" -> m.asJson, "sequence" -> s.asJson)) }: _*)
  }
  private def selected(machine: String, sequence: String): Boolean = lock.synchronized {
    select.exists { case (m, q) => m == machine && q.forall(_ == sequence) }
  }

  def roleNow: String = lock.synchronized(role)
  def oracleNow: Json = lock.synchronized(if (oracle.isEmpty) Json.Null else Json.fromString(oracle))

  /** The step's K-line facts, queued for the starter (#972). */
  /** Queues the step's K-line facts with the role, the oracle and which opened
    * K-lines are selected taken now: a K-line's frame is decided at its open,
    * however late the queue reaches it. Off with nothing open, nothing is
    * queued; open frames are followed to their close after a switch-off. */
  def enqueue(step: Json): Unit = {
    val facts = lock.synchronized {
      // Queued steps may still open frames, so a step is skipped only when
      // nothing is open and nothing is queued.
      if (role == "off" && klineFrames.isEmpty && delegated.isEmpty && queue.isEmpty && !busy) None
      else {
        val c = step.hcursor
        val chosen =
          if (role == "off") Vector.empty[Json]
          else c.downField("klines").downField("opened").focus.flatMap(_.asArray).getOrElse(Vector.empty).flatMap { o =>
            val m = str(o.hcursor.downField("focal").focus.getOrElse(Json.Null), "machine").getOrElse("")
            val q = str(o.hcursor.downField("focal").focus.getOrElse(Json.Null), "sequence").getOrElse("")
            if (select.exists { case (sm, sq) => sm == m && sq.forall(_ == q) }) o.hcursor.downField("id").focus else None
          }
        Some(Json.obj("stepNumber" -> c.downField("stepNumber").focus.getOrElse(Json.Null),
          "corpus" -> c.downField("corpus").focus.getOrElse(Json.Null),
          "klines" -> c.downField("klines").focus.getOrElse(Json.Null),
          "mergeBatch" -> c.downField("mergeBatch").focus.getOrElse(Json.Null),
          "role" -> role.asJson, "oracle" -> oracle.asJson, "selected" -> Json.arr(chosen: _*)))
      }
    }
    facts.foreach(queue.put)
  }

  private def loop(): Unit = while (true) {
    val step = queue.take()
    busy = true
    try runStep(step)
    catch {
      case e: Exception =>
        lock.synchronized(errors += 1)
        System.err.println(s"frame starter: ${e.getMessage}")
    } finally busy = false
  }

  /** A lifecycle refusal of a firing, resume or close: counted and logged. */
  private def refused(what: String, fid: String, answer: Json): Unit = {
    System.err.println(s"frame starter: $what $fid refused: ${answer.noSpaces.take(300)}")
    lock.synchronized(errors += 1)
  }

  private def frameKey(fingerprint: String, machine: String, sequence: String, step: Long, reason: String): String = {
    val h = java.security.MessageDigest.getInstance("SHA-256")
      .digest(s"re-frame-key/1\n$fingerprint\n$machine\n$sequence\n$step\n$reason\n".getBytes(StandardCharsets.UTF_8))
    h.map(b => f"${b & 0xff}%02x").mkString
  }

  private def machineId(name: String): String = {
    lock.synchronized(machineIds.get(name)) match {
      case Some(id) => id
      case None =>
        val id = scala.util.Try(parse(basicRequest.get(uri"$realityEngineUrl/api/machines".addPath(name, "prepared"))
          .response(asString).send(backend).body).hcursor.get[String]("id").getOrElse("")).getOrElse("")
        if (id.nonEmpty) lock.synchronized(machineIds(name) = id)
        id
    }
  }

  // Dedicated lifecycle timeout (SURFACE_SPEC "Frame starter", RealityEngine_LSP#275):
  // 120 s by default, matching all other voters.
  private def lifecycleTimeout: FiniteDuration =
    sys.env.get("PE_FRAME_STARTER_TIMEOUT_SECONDS").flatMap(_.trim.toIntOption).filter(_ > 0).getOrElse(120).seconds

  private def lifecycle(path: String, body: Json, key: String): Json =
    parse(basicRequest.post(uri"${lifecycleUrl + path}").body(body.noSpaces).contentType("application/json")
      .header("Authorization", s"Bearer $key").readTimeout(lifecycleTimeout).response(asString).send(backend).body)

  private def arr(j: Json, field: String): Vector[Json] = j.hcursor.downField(field).focus.flatMap(_.asArray).getOrElse(Vector.empty)
  private def num(j: Json, field: String): Long = j.hcursor.downField(field).focus.flatMap(_.asNumber).map(_.toDouble.toLong).getOrElse(0L)
  private def str(j: Json, field: String): Option[String] = j.hcursor.get[String](field).toOption

  private def runStep(step: Json): Unit = {
    val r = str(step, "role").getOrElse("off")
    val oracleId = str(step, "oracle").getOrElse("")
    val chosen = arr(step, "selected").flatMap(_.asString).toSet
    val klines = step.hcursor.downField("klines").focus.filter(_.isObject)
    if (klines.isEmpty) return
    val k = klines.get
    val instance = instanceUuid
    val fingerprint = step.hcursor.downField("corpus").get[String]("fingerprint").getOrElse("")
    val key = r match {
      case "oracle" => readKey("lifecycle-starter-shared.token")
      case "self"   => readKey(s"lifecycle-starter-$instance.token")
      case _        => ""
    }
    val n = num(step, "stepNumber")
    // New frames: only K-lines selected at their open, and only while on.
    if (r != "off") for (o <- arr(k, "opened") if chosen.contains(str(o, "id").getOrElse(""))) {
      val focal = o.hcursor.downField("focal").focus.getOrElse(Json.Null)
      val open = o.hcursor.downField("open").focus.getOrElse(Json.Null)
      val machine = str(focal, "machine").getOrElse("")
      val sequence = str(focal, "sequence").getOrElse("")
      val fk = frameKey(fingerprint, machine, sequence, num(open, "step"), str(open, "reason").getOrElse("departure"))
      val id = str(o, "id").getOrElse("")
      def field(f: String) = o.hcursor.downField(f).focus.getOrElse(Json.Null)
      if (r == "delegate") {
        lock.synchronized(delegated += id)
        delegate("opened", fk, id, n, oracleId, machine, sequence)
      } else {
        val kline = Json.obj("id" -> id.asJson, "instance" -> instance.asJson,
          "focal" -> Json.obj("machine" -> machine.asJson, "machineId" -> machineId(machine).asJson, "sequence" -> sequence.asJson),
          "open" -> open, "continues" -> field("continues"))
        val f = lifecycle("/klines/frames", Json.obj("key" -> fk.asJson, "kline" -> kline,
          "corpus" -> step.hcursor.downField("corpus").focus.getOrElse(Json.Null)), key)
        lock.synchronized {
          str(f, "frameId") match {
            case Some(fid) =>
              klineFrames(id) = fid
              frameKeys(fid) = key
              if (r == "oracle") keyFrames(fk) = fid
              started += 1
              last = (last :+ Json.obj("kline" -> id.asJson, "key" -> fk.asJson, "frameId" -> fid.asJson, "step" -> n.asJson)).takeRight(64)
            case None => errors += 1
          }
        }
      }
    }
    if (r == "oracle") settlePending()
    // A governed firing of a K-line this PE follows: recorded, and k0 resumed at
    // the frame's first, with the key that opened it.
    for (op <- step.hcursor.downField("mergeBatch").focus.flatMap(_.asArray).getOrElse(Vector.empty)
         if op.hcursor.downField("governance").focus.exists(_.isObject);
         kid <- arr(op, "klines").flatMap(_.asString)) {
      if (lock.synchronized(delegated.contains(kid))) { if (r == "delegate") delegate("firing", "", kid, n, oracleId) }
      else lock.synchronized(klineFrames.get(kid).map(fid => fid -> frameKeys.getOrElse(fid, ""))).foreach { case (fid, fkey) =>
        val fired = lifecycle(s"/klines/frames/$fid/firings", Json.obj("step" -> n.asJson, "op" -> op), fkey)
        if (str(fired, "revision").isEmpty) refused("firing", fid, fired)
        // k0 is resumed once, at the frame's first firing; later firings are recorded only.
        else if (fired.hcursor.downField("frame").get[Long]("firings").contains(1L)) {
          val res = lifecycle(s"/frames/$fid/continuations/k0/resume", Json.obj("generation" -> 1.asJson), fkey)
          if (str(res, "outcome").nonEmpty) lock.synchronized(resumed += 1) else refused("resume", fid, res)
        }
      }
    }
    // A close of a K-line this PE follows, whatever the role is now.
    for (c <- arr(k, "closed")) {
      val id = str(c, "id").getOrElse("")
      val followed = lock.synchronized {
        if (delegated.remove(id)) None
        else klineFrames.remove(id).map(fid => fid -> frameKeys.remove(fid).getOrElse(""))
      }
      followed.foreach { case (fid, fkey) =>
        def field(f: String) = c.hcursor.downField(f).focus.getOrElse(Json.Null)
        val body = Json.obj("outcome" -> field("outcome"), "reason" -> field("reason"),
          "step" -> c.hcursor.downField("close").downField("step").focus.getOrElse(Json.Null),
          "difference" -> field("difference"), "subsumedBy" -> field("subsumedBy"))
        val answer = lifecycle(s"/klines/frames/$fid/close", body, fkey)
        if (str(answer, "outcome").nonEmpty) lock.synchronized(closed += 1) else refused("close", fid, answer)
      }
    }
  }

  /** A delegate's request to its oracle's PE, resolved through the instance
    * registry. Undeliverable: counted, and nothing is started. */
  private def delegate(event: String, fk: String, kline: String, step: Long, oracleId: String,
                       machine: String = "", sequence: String = ""): Unit = {
    val delivered = scala.util.Try {
      val registry = parse(basicRequest.get(uri"${sys.env.getOrElse("RE_REGISTRY_URL", "")}").response(asString).send(backend).body)
      val url = arr(registry, "instances").find(i => str(i, "id").contains(oracleId)).flatMap(str(_, "pe_url")).get
      basicRequest.post(uri"$url/api/frames/requests").contentType("application/json")
        .body(Json.obj("key" -> fk.asJson, "kline" -> kline.asJson, "instance" -> instanceUuid.asJson,
          "machine" -> (if (machine.isEmpty) Json.Null else machine.asJson),
          "sequence" -> (if (machine.isEmpty) Json.Null else sequence.asJson),
          "step" -> step.asJson, "event" -> event.asJson).noSpaces)
        .response(asString).send(backend).code.isSuccess
    }.getOrElse(false)
    if (!delivered) lock.synchronized(undelivered += 1)
  }

  private def recordConcurrence(fid: String, request: Json): Json = {
    def field(f: String) = request.hcursor.downField(f).focus.getOrElse(Json.Null)
    val res = lifecycle(s"/frames/$fid/concurrences",
      Json.obj("instance" -> field("instance"), "kline" -> field("kline"), "key" -> field("key")),
      readKey("lifecycle-starter-shared.token"))
    val verdict = str(res, "verdict").getOrElse("pending")
    lock.synchronized {
      if (verdict == "concurrence") concurrences += 1
      if (verdict == "divergence") divergences += 1
    }
    Json.obj("success" -> Json.True, "frame" -> fid.asJson, "verdict" -> verdict.asJson)
  }

  /** POST /api/frames/requests, on an oracle: (status, body). */
  def request(body: Json): (Int, Json) = {
    val pendingAnswer = Json.obj("success" -> Json.True, "frame" -> Json.Null, "verdict" -> "pending".asJson)
    // A K-line outside this oracle's own selection is untracked here, answered
    // at once and never held as pending.
    val untracked = str(body, "event").contains("opened") &&
      str(body, "machine").exists(m => !selected(m, str(body, "sequence").getOrElse("")))
    if (untracked && roleNow == "oracle")
      return 200 -> Json.obj("success" -> Json.True, "frame" -> Json.Null, "verdict" -> "untracked".asJson)
    val found: Either[(Int, Json), String] = lock.synchronized {
      if (role != "oracle") Left(409 -> Json.obj("error" -> "this PE is not an oracle".asJson))
      else if (!str(body, "event").contains("opened")) Left(200 -> pendingAnswer)
      else keyFrames.get(str(body, "key").getOrElse("")) match {
        case Some(fid) => Right(fid)
        case None      => pending :+= body; Left(200 -> pendingAnswer)
      }
    }
    found.fold(identity, fid => 200 -> recordConcurrence(fid, body))
  }

  /** Pending delegate requests whose key the oracle has now opened. */
  private def settlePending(): Unit = {
    val ready = lock.synchronized {
      val (now, keep) = pending.partition(p => keyFrames.contains(str(p, "key").getOrElse("")))
      pending = keep
      now.map(p => keyFrames(str(p, "key").getOrElse("")) -> p)
    }
    ready.foreach { case (fid, p) => recordConcurrence(fid, p) }
  }

  def startedJson: Json = lock.synchronized {
    Json.obj("role" -> role.asJson, "oracle" -> (if (oracle.isEmpty) Json.Null else oracle.asJson),
      "select" -> Json.arr(select.map { case (m, q) => q.fold(Json.obj("machine" -> m.asJson))(s => Json.obj("machine" -> m.asJson, "sequence" -> s.asJson)) }: _*),
      "started" -> started.asJson, "resumed" -> resumed.asJson, "closed" -> closed.asJson,
      "concurrences" -> concurrences.asJson, "divergences" -> divergences.asJson, "undelivered" -> undelivered.asJson,
      "pending" -> pending.size.asJson, "errors" -> errors.asJson,
      "queued" -> (queue.size + (if (busy) 1 else 0)).asJson, "open" -> klineFrames.size.asJson, "last" -> last.asJson)
  }
}
