package com.realityengine.perception.a2a

import com.realityengine.perception.api.CanonicalJson
import com.realityengine.tls.LaneTls
import io.circe.{Json, JsonObject}
import io.circe.parser.{parse => parseJson}
import io.circe.syntax._

import java.net.{HttpURLConnection, URI}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.security.{MessageDigest, SecureRandom}
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec
import javax.net.ssl.HttpsURLConnection
import scala.collection.mutable
import scala.io.Source

/** RealityEngine A2A Framework v0.1 (`re-a2a-v0.1`, A2A `1.0.1`, OWASP ACS `0.1.5`).
  *
  * Mirrors `RealityEngine_CPP/src/a2a_framework.cpp` and `RealityEngine_LSP/src/a2a.lisp`
  * against `RealityEngine_CI/conformance/a2a/harness/{jcs.py,policy_eval.py}`.
  */
object A2AFramework {
  /** A2A 7.4: the refusal, if any, of an outbound send under RE_TLS (checked
    * before sending, never with an injected transport).
    */
  def tlsRefusal(targetUrl: String, reTlsOn: Boolean, laneOk: Boolean): Option[String] =
    if (!reTlsOn) None
    else if (!targetUrl.startsWith("https://")) Some("tls_profile_violation: RE_TLS=on refuses plaintext target URL")
    else if (!laneOk) Some("tls_profile_violation: RE_TLS=on requires RE_TLS_CA, RE_TLS_CERT, and RE_TLS_KEY")
    else None

  /** A2A § 7.3's normative pre-send order (RealityEngine_CI#1229). */
  val EgressPreSendHooks: List[String] =
    List("steps/sessionStart", "steps/agentTrigger", "steps/userMessage", "steps/turnStart", "steps/toolCallRequest")


  val ReA2aVersion    = "re-a2a-v0.1"
  val A2aVersion      = "1.0.1"
  val AcsVersion      = "0.1.5"
  val PolicyVersion   = "re-a2a-policy-v0.1"
  val ExtensionUri    = "https://github.com/jateeter/RealityEngine_CI/blob/re-a2a-v0.1/docs/A2A_FRAMEWORK_SPEC.md"
  val GenesisPrevHash = "0" * 64

  val ForbiddenPolicyFields: Set[String] =
    Set("triggerConfig", "severity", "paging", "runbook", "sla", "slaSeconds")

  val ValidOps: Set[String] =
    Set("eq", "ne", "in", "notIn", "prefix", "exists", "absent")

  val ImmutableModifyPrefixes: Set[String] =
    Set("values", "sourceMappingId", "region", "ttl", "ttlMs", "target", "extension")

  val MutableModifyPrefixes: Set[String] =
    Set("prompt", "metadata", "toolArgs")

  val HookAllowedDispositions: Map[String, Set[String]] = Map(
    "steps/sessionStart"    -> Set("allow", "deny"),
    "steps/agentTrigger"    -> Set("allow", "deny", "ask", "defer"),
    "steps/userMessage"     -> Set("allow", "deny", "modify", "ask"),
    "steps/turnStart"       -> Set("allow", "deny", "ask", "defer"),
    "steps/toolCallRequest" -> Set("allow", "deny", "modify", "ask", "defer"),
    "steps/toolCallResult"  -> Set("allow", "deny"),
    "steps/agentResponse"   -> Set("allow", "deny"),
    "steps/memoryStore"                         -> Set("allow", "deny"),
    "steps/turnEnd"                             -> Set("allow"),
    "steps/sessionEnd"                          -> Set("allow"),
    "protocols/MCP/initialize"                  -> Set("allow", "deny", "ask"),
    "protocols/MCP/resources/list"              -> Set("allow", "deny", "ask"),
    "protocols/MCP/resources/read"              -> Set("allow", "deny", "ask"),
    "protocols/MCP/prompts/list"                -> Set("allow", "deny", "ask"),
    "protocols/MCP/prompts/get"                 -> Set("allow", "deny", "ask"),
    "protocols/MCP/notifications/resources/updated" -> Set("allow", "deny", "ask"),
    "protocols/MCP/notifications/progress"      -> Set("allow", "deny", "ask"),
  )

  private val secureRandom = new SecureRandom()

  // ── RFC 8785 JCS Serialization & K8 Crypto ─────────────────────────────────

  private def appendJcsString(sb: java.lang.StringBuilder, s: String): Unit = {
    sb.append('"')
    var i = 0
    while (i < s.length) {
      val ch = s.charAt(i)
      ch match {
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
      i += 1
    }
    sb.append('"')
  }

  private def appendJcs(sb: java.lang.StringBuilder, json: Json): Unit = {
    json.fold(
      sb.append("null"),
      b => sb.append(if (b) "true" else "false"),
      num => {
        val raw = num.toString
        if (raw.indexOf('.') >= 0 || raw.indexOf('e') >= 0 || raw.indexOf('E') >= 0) {
          sb.append(CanonicalJson.formatDouble(num.toDouble))
        } else {
          sb.append(raw)
        }
      },
      s => appendJcsString(sb, s),
      arr => {
        sb.append('[')
        var first = true
        arr.foreach { item =>
          if (!first) sb.append(',')
          first = false
          appendJcs(sb, item)
        }
        sb.append(']')
      },
      obj => {
        sb.append('{')
        // String.compareTo compares UTF-16 code units, matching RFC 8785 §3.2.3.
        val sorted = obj.toVector.sortWith((a, b) => a._1.compareTo(b._1) < 0)
        var first = true
        sorted.foreach { case (k, v) =>
          if (!first) sb.append(',')
          first = false
          appendJcsString(sb, k)
          sb.append(':')
          appendJcs(sb, v)
        }
        sb.append('}')
      }
    )
    ()
  }

  def jcs(value: Json): String = {
    val sb = new java.lang.StringBuilder()
    appendJcs(sb, value)
    sb.toString
  }

  def toLowerHex(bytes: Array[Byte]): String = {
    val hex = "0123456789abcdef"
    val sb = new java.lang.StringBuilder(bytes.length * 2)
    var i = 0
    while (i < bytes.length) {
      val b = bytes(i) & 0xff
      sb.append(hex.charAt((b >>> 4) & 0xf))
      sb.append(hex.charAt(b & 0xf))
      i += 1
    }
    sb.toString
  }

  def fromHex(hex: String): Array[Byte] = {
    val cleaned = hex.filterNot(_.isWhitespace)
    if (cleaned.length % 2 != 0) throw new IllegalArgumentException("Invalid hex string length")
    val out = new Array[Byte](cleaned.length / 2)
    var i = 0
    while (i < out.length) {
      out(i) = Integer.parseInt(cleaned.substring(i * 2, i * 2 + 2), 16).toByte
      i += 1
    }
    out
  }

  def sha256Raw(bytes: Array[Byte]): Array[Byte] =
    MessageDigest.getInstance("SHA-256").digest(bytes)

  def sha256Utf8(text: String): Array[Byte] =
    sha256Raw(text.getBytes(StandardCharsets.UTF_8))

  def sha256Jcs(value: Json): String =
    toLowerHex(sha256Utf8(jcs(value)))

  def randomBytes(length: Int): Array[Byte] = {
    val buf = new Array[Byte](length)
    secureRandom.nextBytes(buf)
    buf
  }

  def hmacSha256Raw(key: Array[Byte], msg: Array[Byte]): Array[Byte] = {
    val mac = Mac.getInstance("HmacSHA256")
    mac.init(new SecretKeySpec(key, "HmacSHA256"))
    mac.doFinal(msg)
  }

  def hmacSha256Jcs(key: Array[Byte], value: Json): String =
    toLowerHex(hmacSha256Raw(key, jcs(value).getBytes(StandardCharsets.UTF_8)))

  def constantTimeHexEqual(a: String, b: String): Boolean = {
    val al = Option(a).getOrElse("").toLowerCase.getBytes(StandardCharsets.US_ASCII)
    val bl = Option(b).getOrElse("").toLowerCase.getBytes(StandardCharsets.US_ASCII)
    al.length == bl.length && MessageDigest.isEqual(al, bl)
  }

  def hkdfSha256(ikm: Array[Byte], info: Array[Byte], length: Int = 32, salt: Array[Byte] = Array.empty): Array[Byte] = {
    val actualSalt = if (salt.nonEmpty) salt else new Array[Byte](32)
    val prk = hmacSha256Raw(actualSalt, ikm)
    val out = new mutable.ArrayBuffer[Byte](length + 32)
    var prev = Array.emptyByteArray
    var counter = 1
    while (out.length < length) {
      val input = new Array[Byte](prev.length + info.length + 1)
      System.arraycopy(prev, 0, input, 0, prev.length)
      System.arraycopy(info, 0, input, prev.length, info.length)
      input(input.length - 1) = counter.toByte
      prev = hmacSha256Raw(prk, input)
      out ++= prev
      counter += 1
    }
    out.slice(0, length).toArray
  }

  def deriveSessionKey(masterKey: Array[Byte], sessionId: String): Array[Byte] =
    hkdfSha256(masterKey, s"$ReA2aVersion:session:$sessionId".getBytes(StandardCharsets.UTF_8), 32)

  def signInstanceVerdict(instanceKey: Array[Byte], votePayload: Json): String = {
    val c = votePayload.hcursor
    val canonical = Json.obj(
      "voteId"        -> c.downField("voteId").focus.getOrElse(Json.Null),
      "instanceUuid"  -> c.downField("instanceUuid").focus.getOrElse(Json.Null),
      "corpusDigest"  -> c.downField("corpusDigest").focus.getOrElse(Json.Null),
      "contextDigest" -> c.downField("contextDigest").focus.getOrElse(Json.Null),
      "verdict"       -> c.downField("verdict").focus.getOrElse(Json.Null),
      "chainHash"     -> c.downField("chainHash").focus.getOrElse(Json.Null),
    )
    hmacSha256Jcs(instanceKey, canonical)
  }

  def verifyInstanceVerdict(instanceKey: Array[Byte], votePayload: Json, sigHex: String): Boolean =
    constantTimeHexEqual(signInstanceVerdict(instanceKey, votePayload), sigHex)

  def buildAuditChain(steps: Vector[Json], sessionKey: Option[Array[Byte]] = None): Vector[Json] = {
    var prev = GenesisPrevHash
    steps.zipWithIndex.map { case (step, seq) =>
      val c = step.hcursor
      val reqPayload = c.downField("requestPayload").focus.getOrElse(Json.obj())
      val reqHash = sha256Jcs(reqPayload)
      val entryVal = c.downField("entry").focus.filter(_.isObject).getOrElse(Json.obj())
      val klineRef = c.downField("klineRef").focus.getOrElse(Json.Null)
      val rec = Json.obj(
        "seq"          -> seq.asJson,
        "prevHash"     -> prev.asJson,
        "requestHash"  -> reqHash.asJson,
        "hook"         -> c.downField("hook").focus.getOrElse(Json.fromString("")),
        "disposition"  -> c.downField("disposition").focus.getOrElse(Json.fromString("")),
        "reason"       -> c.get[String]("reason").getOrElse("").asJson,
        "policyDigest" -> c.downField("policyDigest").focus.getOrElse(Json.fromString("")),
        "klineRef"     -> klineRef,
        "clock"        -> c.downField("clock").focus.getOrElse(Json.obj()),
        "entry"        -> entryVal,
      )
      val chainHash = sha256Jcs(rec)
      val fullBase = rec.mapObject(_.add("chainHash", chainHash.asJson))
      val full = sessionKey match {
        case Some(sk) => fullBase.mapObject(_.add("signature", hmacSha256Jcs(sk, rec).asJson))
        case None     => fullBase
      }
      prev = chainHash
      full
    }
  }

  def verifyAuditChain(entries: Vector[Json], sessionKey: Option[Array[Byte]] = None): Vector[String] = {
    val errors = mutable.ArrayBuffer.empty[String]
    var expectedPrev = GenesisPrevHash
    val coreKeys = List(
      "seq", "prevHash", "requestHash", "hook", "disposition",
      "reason", "policyDigest", "klineRef", "clock", "entry"
    )
    entries.zipWithIndex.foreach { case (item, idx) =>
      val c = item.hcursor
      if (!c.get[Int]("seq").contains(idx)) errors += s"entry[$idx]: seq mismatch"
      if (!c.get[String]("prevHash").contains(expectedPrev)) errors += s"entry[$idx]: prevHash mismatch"
      val obj = item.asObject.getOrElse(JsonObject.empty)
      val coreFields = coreKeys.flatMap(k => obj(k).map(v => k -> v))
      val core = Json.fromJsonObject(JsonObject.fromIterable(coreFields))
      val computed = sha256Jcs(core)
      if (!c.get[String]("chainHash").contains(computed)) errors += s"entry[$idx]: chainHash mismatch"
      sessionKey.foreach { sk =>
        val sig = c.get[String]("signature").getOrElse("")
        val expectedSig = hmacSha256Jcs(sk, core)
        if (!constantTimeHexEqual(sig, expectedSig)) errors += s"entry[$idx]: invalid HMAC signature"
      }
      expectedPrev = computed
    }
    errors.toVector
  }

  // ── K7 Governance Policy Evaluator ─────────────────────────────────────────

  private def rootSegment(dotted: String): String = {
    val dot = dotted.indexOf('.')
    if (dot < 0) dotted else dotted.substring(0, dot)
  }

  private def splitDotted(dotted: String): Vector[String] = {
    val parts = mutable.ArrayBuffer.empty[String]
    var start = 0
    while (start <= dotted.length) {
      val dot = dotted.indexOf('.', start)
      if (dot < 0) {
        parts += dotted.substring(start)
        start = dotted.length + 1
      } else {
        parts += dotted.substring(start, dot)
        start = dot + 1
      }
    }
    parts.toVector
  }

  private def validatePredicate(node: Json, path: String, errors: mutable.ArrayBuffer[String]): Unit = {
    val objOpt = node.asObject.filter(_.nonEmpty)
    if (objOpt.isEmpty) {
      errors += s"$path: predicate must be a non-empty object"
      return
    }
    val obj = objOpt.get
    if (obj.contains("all")) {
      obj("all").flatMap(_.asArray) match {
        case Some(arr) => arr.zipWithIndex.foreach { case (ch, i) => validatePredicate(ch, s"$path.all[$i]", errors) }
        case None      => errors += s"$path.all: must be a list"
      }
      return
    }
    if (obj.contains("any")) {
      obj("any").flatMap(_.asArray) match {
        case Some(arr) => arr.zipWithIndex.foreach { case (ch, i) => validatePredicate(ch, s"$path.any[$i]", errors) }
        case None      => errors += s"$path.any: must be a list"
      }
      return
    }
    if (obj.contains("not")) {
      validatePredicate(obj("not").getOrElse(Json.Null), s"$path.not", errors)
      return
    }
    val field = obj("field").flatMap(_.asString).getOrElse("")
    val op = obj("op").flatMap(_.asString).getOrElse("")
    if (field.isEmpty) {
      errors += s"$path.field: missing string field"
      return
    }
    if (ForbiddenPolicyFields.contains(rootSegment(field))) {
      errors += s"$path: forbidden policy field '$field'"
    }
    if (!ValidOps.contains(op)) {
      errors += s"$path.op: invalid operator '$op'"
    }
  }

  def validatePolicy(policy: Json, allowRuntimeModifyCheck: Boolean = false): Vector[String] = {
    val errors = mutable.ArrayBuffer.empty[String]
    val objOpt = policy.asObject
    if (objOpt.isEmpty) return Vector("policy document must be a JSON object")
    val c = policy.hcursor
    if (!c.get[String]("policyVersion").contains(PolicyVersion)) {
      errors += s"policyVersion must equal '$PolicyVersion'"
    }
    c.downField("default").focus.flatMap(_.asObject) match {
      case None => errors += "missing mandatory 'default' block"
      case Some(defObj) =>
        val dDisp = defObj("disposition").flatMap(_.asString).getOrElse("")
        if (dDisp != "allow" && dDisp != "deny") {
          errors += "default.disposition must be 'allow' or 'deny'"
        }
    }
    c.downField("rules").focus.flatMap(_.asArray) match {
      case None =>
        errors += "'rules' must be a list"
        return errors.toVector
      case Some(rules) =>
        rules.zipWithIndex.foreach { case (rule, idx) =>
          val prefix = s"rules[$idx]"
          if (!rule.isObject) {
            errors += s"$prefix: rule must be an object"
          } else {
            val rc = rule.hcursor
            val hook = rc.get[String]("hook").getOrElse("")
            val allowed = HookAllowedDispositions.get(hook)
            if (allowed.isEmpty) errors += s"$prefix.hook: unknown hook '$hook'"
            validatePredicate(rc.downField("when").focus.getOrElse(Json.Null), s"$prefix.when", errors)
            rc.downField("then").focus.flatMap(_.asObject) match {
              case None => errors += s"$prefix.then: must be an object"
              case Some(thenObj) =>
                val disp = thenObj("disposition").flatMap(_.asString).getOrElse("")
                if (allowed.exists(!_.contains(disp))) {
                  if (!(allowRuntimeModifyCheck && disp == "modify")) {
                    errors += s"$prefix.then.disposition: '$disp' not allowed on '$hook'"
                  }
                }
                if (disp == "modify" && !allowRuntimeModifyCheck) {
                  thenObj("redact").flatMap(_.asArray).foreach { arr =>
                    arr.foreach { rpJson =>
                      val rp = rpJson.asString.getOrElse("")
                      val root = rootSegment(rp)
                      if (ImmutableModifyPrefixes.contains(root) || !MutableModifyPrefixes.contains(root)) {
                        errors += s"$prefix.then.redact: path '$rp' violates modify invariance"
                      }
                    }
                  }
                }
            }
          }
        }
    }
    errors.toVector
  }

  def policyDigest(policy: Json): String = sha256Jcs(policy)

  private def lookupPath(payload: Json, dotted: String): Option[Json] = {
    var cur: Json = payload
    for (part <- splitDotted(dotted)) {
      cur.asObject.flatMap(_(part)) match {
        case Some(next) => cur = next
        case None       => return None
      }
    }
    Some(cur)
  }

  private def evalPredicate(pred: Json, payload: Json): Boolean = {
    val obj = pred.asObject.getOrElse(throw new IllegalArgumentException("predicate not object"))
    if (obj.contains("all")) {
      return obj("all").flatMap(_.asArray).getOrElse(throw new IllegalArgumentException("all not array"))
        .forall(evalPredicate(_, payload))
    }
    if (obj.contains("any")) {
      return obj("any").flatMap(_.asArray).getOrElse(throw new IllegalArgumentException("any not array"))
        .exists(evalPredicate(_, payload))
    }
    if (obj.contains("not")) {
      return !evalPredicate(obj("not").getOrElse(Json.Null), payload)
    }
    val field = obj("field").flatMap(_.asString).getOrElse("")
    if (ForbiddenPolicyFields.contains(rootSegment(field))) {
      throw new IllegalArgumentException(s"Forbidden field '$field'")
    }
    val op = obj("op").flatMap(_.asString).getOrElse("")
    lookupPath(payload, field) match {
      case None => op == "absent"
      case Some(valJson) =>
        if (op == "exists") true
        else if (op == "absent") false
        else {
          val target = obj("value").getOrElse(Json.Null)
          op match {
            case "eq"     => jcs(valJson) == jcs(target)
            case "ne"     => jcs(valJson) != jcs(target)
            case "in"     => target.asArray.exists(_.exists(item => jcs(item) == jcs(valJson)))
            case "notIn"  => target.asArray.exists(_.forall(item => jcs(item) != jcs(valJson)))
            case "prefix" =>
              (for { v <- valJson.asString; t <- target.asString } yield v.startsWith(t)).getOrElse(false)
            case other => throw new IllegalArgumentException(s"Unsupported operator: $other")
          }
        }
    }
  }

  private def redactPath(node: Json, parts: Vector[String]): Json = {
    if (parts.isEmpty) node
    else node.asObject match {
      case None => node
      case Some(obj) =>
        val key = parts.head
        if (parts.size == 1) {
          if (obj.contains(key)) Json.fromJsonObject(obj.add(key, Json.fromString("[REDACTED]")))
          else node
        } else {
          obj(key) match {
            case Some(child) => Json.fromJsonObject(obj.add(key, redactPath(child, parts.tail)))
            case None        => node
          }
        }
    }
  }

  final class ReplayCache {
    val requestIds: mutable.Set[String] = mutable.Set.empty[String]
    val nonces: mutable.Set[String]     = mutable.Set.empty[String]
  }

  final case class EvalResult(decision: Json, effectivePayload: Json)

  private def makeDenyRecord(
    hook: String,
    reason: String,
    digest: String,
    requestId: String,
    sessionId: String,
    clock: Json,
  ): Json = Json.obj(
    "hook"         -> hook.asJson,
    "disposition"  -> "deny".asJson,
    "reason"       -> reason.asJson,
    "policyDigest" -> digest.asJson,
    "requestId"    -> requestId.asJson,
    "sessionId"    -> sessionId.asJson,
    "clock"        -> clock,
  )

  private def strOrFallback(obj: Json, key: String, fallback: String): String =
    obj.hcursor.get[String](key).toOption.filter(_.nonEmpty).getOrElse(fallback)

  def evaluatePolicy(
    policy: Option[Json],
    hook: String,
    payload: Json,
    clock: Option[Json] = None,
    replayCache: Option[ReplayCache] = None,
    nowMs: Option[Long] = None,
    skewMs: Long = 30000L,
    deferMaxMs: Long = 86400000L,
    simulateError: Option[String] = None,
  ): EvalResult = {
    val effectiveClock = clock.getOrElse(Json.obj("instance" -> "test-instance".asJson, "lamport" -> 1.asJson, "step" -> 0.asJson))
    val req = payload.hcursor.downField("request").focus.filter(_.isObject).getOrElse(Json.obj())
    val reqSrc = if (req.asObject.exists(_.nonEmpty)) req else payload
    val requestId = strOrFallback(reqSrc, "requestId", strOrFallback(payload, "requestId", "missing-request-id"))
    val sessionId = strOrFallback(reqSrc, "sessionId", strOrFallback(payload, "sessionId", "missing-session-id"))
    var effectivePayload = payload

    policy match {
      case None =>
        EvalResult(
          makeDenyRecord(hook, "missing_policy_fail_closed", GenesisPrevHash, requestId, sessionId, effectiveClock),
          effectivePayload,
        )
      case Some(pol) =>
        val digest = policyDigest(pol)
        simulateError.filter(_.nonEmpty) match {
          case Some(errReason) =>
            return EvalResult(makeDenyRecord(hook, errReason, digest, requestId, sessionId, effectiveClock), effectivePayload)
          case None =>
        }
        if (validatePolicy(pol, allowRuntimeModifyCheck = true).nonEmpty) {
          return EvalResult(
            makeDenyRecord(hook, "invalid_policy_fail_closed", digest, requestId, sessionId, effectiveClock),
            effectivePayload,
          )
        }
        replayCache.foreach { rc =>
          val nonce = reqSrc.hcursor.get[String]("nonce").getOrElse("")
          val tsOpt = reqSrc.hcursor.get[Double]("timestampMs").toOption.map(_.toLong)
          (nowMs, tsOpt) match {
            case (Some(now), Some(ts)) if math.abs(now - ts) > skewMs =>
              return EvalResult(makeDenyRecord(hook, "clock_skew", digest, requestId, sessionId, effectiveClock), effectivePayload)
            case _ =>
          }
          val reqKey = s"$sessionId:$requestId"
          val nonceKey = s"$sessionId:$nonce"
          if (rc.requestIds.contains(reqKey) || (nonce.nonEmpty && rc.nonces.contains(nonceKey))) {
            return EvalResult(makeDenyRecord(hook, "replay_detected", digest, requestId, sessionId, effectiveClock), effectivePayload)
          }
          rc.requestIds += reqKey
          if (nonce.nonEmpty) rc.nonces += nonceKey
        }

        val matchedThen: Option[Json] =
          try {
            val rules = pol.hcursor.downField("rules").as[Vector[Json]].getOrElse(Vector.empty)
            rules.find { rule =>
              rule.hcursor.get[String]("hook").toOption.contains(hook) &&
              evalPredicate(rule.hcursor.downField("when").focus.getOrElse(Json.Null), effectivePayload)
            }.flatMap(_.hcursor.downField("then").focus)
          } catch {
            case _: Exception =>
              return EvalResult(
                makeDenyRecord(hook, "evaluation_error_fail_closed", digest, requestId, sessionId, effectiveClock),
                effectivePayload,
              )
          }

        val decisionSrc = matchedThen.getOrElse(pol.hcursor.downField("default").focus.getOrElse(Json.obj()))
        val dc = decisionSrc.hcursor
        val disposition = dc.get[String]("disposition").getOrElse("deny")
        val reason = dc.get[String]("reason").getOrElse("")

        val modifyAllowed = HookAllowedDispositions.get(hook).exists(_.contains("modify"))
        if (disposition == "modify") {
          if (!modifyAllowed) {
            return EvalResult(
              makeDenyRecord(hook, "modify_unsupported", digest, requestId, sessionId, effectiveClock),
              effectivePayload,
            )
          }
          dc.downField("redact").as[Vector[String]].getOrElse(Vector.empty).foreach { rp =>
            val root = rootSegment(rp)
            if (ImmutableModifyPrefixes.contains(root) || !MutableModifyPrefixes.contains(root)) {
              return EvalResult(
                makeDenyRecord(hook, "modify_immutable_field_refused", digest, requestId, sessionId, effectiveClock),
                effectivePayload,
              )
            }
            effectivePayload = redactPath(effectivePayload, splitDotted(rp))
          }
        }

        var rec = Json.obj(
          "hook"         -> hook.asJson,
          "disposition"  -> disposition.asJson,
          "reason"       -> reason.asJson,
          "policyDigest" -> digest.asJson,
          "requestId"    -> requestId.asJson,
          "sessionId"    -> sessionId.asJson,
          "clock"        -> effectiveClock,
        )
        if (disposition == "defer") {
          val rawDefer = dc.get[Long]("deferMs").getOrElse(deferMaxMs)
          rec = rec.mapObject(_.add("deferMs", math.min(rawDefer, deferMaxMs).asJson))
        }
        EvalResult(rec, effectivePayload)
    }
  }

  def defaultPolicy(): Json = Json.obj(
    "policyVersion" -> PolicyVersion.asJson,
    "default"       -> Json.obj("disposition" -> "allow".asJson, "reason" -> "default-allow".asJson),
    "rules"         -> Json.arr(
      Json.obj(
        "id"   -> "ask-trigger-approval".asJson,
        "hook" -> "steps/agentTrigger".asJson,
        "when" -> Json.obj(
          "field" -> "extension.dispatch.requiresApproval".asJson,
          "op"    -> "eq".asJson,
          "value" -> true.asJson,
        ),
        "then" -> Json.obj(
          "disposition" -> "ask".asJson,
          "reason"      -> "requires-distinct-approver".asJson,
        ),
      ),
      Json.obj(
        "id"   -> "ask-explicit-approval".asJson,
        "hook" -> "steps/userMessage".asJson,
        "when" -> Json.obj(
          "field" -> "extension.dispatch.requiresApproval".asJson,
          "op"    -> "eq".asJson,
          "value" -> true.asJson,
        ),
        "then" -> Json.obj(
          "disposition" -> "ask".asJson,
          "reason"      -> "requires-distinct-approver".asJson,
        ),
      ),
      Json.obj(
        "id"   -> "ask-explicit-tool-approval".asJson,
        "hook" -> "steps/toolCallRequest".asJson,
        "when" -> Json.obj(
          "field" -> "extension.dispatch.requiresApproval".asJson,
          "op"    -> "eq".asJson,
          "value" -> true.asJson,
        ),
        "then" -> Json.obj(
          "disposition" -> "ask".asJson,
          "reason"      -> "requires-distinct-approver".asJson,
        ),
      ),
    ),
  )
}

/** Thread-safe in-process K2 A2A service for the Scala PE. */
final case class OriginAttribution(
  foreignOrigin: Boolean = false,
  originInstance: Option[String] = None,
  originUuid: Option[String] = None,
  agentSub: Option[String] = None,
  error: Option[String] = None,
)

final class A2AService(
  val instanceUuid: String,
  val listenPort: Int = 5000,
  env: Map[String, String] = sys.env,
) {
  import A2AFramework._

  private val lock = new AnyRef
  private var enabledFlag: Boolean = !Set("false", "0", "off", "no").contains(
    env.getOrElse("RE_A2A_ENABLED", "true").toLowerCase
  )
  private var directoryPath: String = env.get("RE_A2A_DIRECTORY_PATH").filter(_.nonEmpty)
    .orElse(env.get("INTEGRATIONS_CONFIG").filter(_.nonEmpty))
    .getOrElse("config/integrations.json")
  private var directoryAgentCount: Int = 0
  private val directoryAgents = mutable.LinkedHashMap.empty[String, Json]
  private var policyOpt: Option[Json] = None
  private var policyError: Option[String] = None
  private var policyDigestOpt: Option[String] = None
  private val masterKey: Array[Byte] = loadMasterKey()
  private val replayCache = new ReplayCache
  private val sessionChains = mutable.Map.empty[String, Vector[Json]]
  private val asks = mutable.Map.empty[String, Json]
  private val askOrder = mutable.ArrayBuffer.empty[String]
  private val tasks = mutable.Map.empty[String, Json]
  private val taskOrder = mutable.ArrayBuffer.empty[String]
  private val inboundFrames = mutable.Map.empty[String, Json]
  private val inboundFrameOrder = mutable.ArrayBuffer.empty[String]
  private var sequenceCounter: Long = 0L
  private var dispatchesTotal: Long = 0L
  private var dispatchesDelivered: Long = 0L
  private var dispatchesParked: Long = 0L
  private var dispatchesFailed: Long = 0L
  private var ingressTotal: Long = 0L
  private var ingressCommitted: Long = 0L
  private var mcpCallsTotal: Long = 0L
  private var commitsAllowed: Long = 0L
  private var commitsDenied: Long = 0L
  private var decisionsAllow: Long = 0L
  private var decisionsAsk: Long = 0L
  private var decisionsDeny: Long = 0L

  /** One policy evaluation, counted by its disposition (SURFACE_SPEC "A2A
    * Framework Surface", telemetry; RealityEngine_CI#1226). `defer` and
    * `modify` count in none of the three. Called under `lock`.
    */
  private def recordDispositionLocked(decision: Json): Unit =
    decision.hcursor.get[String]("disposition").toOption match {
      case Some("allow") => decisionsAllow += 1
      case Some("ask")   => decisionsAsk += 1
      case Some("deny")  => decisionsDeny += 1
      case _             => ()
    }

  loadPolicyFromEnv()
  loadDirectory()

  private def loadMasterKey(): Array[Byte] = {
    env.get("RE_A2A_SIGNING_KEY_FILE").filter(_.nonEmpty).foreach { p =>
      try {
        val path = Paths.get(p)
        if (Files.isRegularFile(path)) {
          val raw = Files.readAllBytes(path)
          val text = new String(raw, StandardCharsets.UTF_8).trim
          if (text.length == 64 && text.forall(c => Character.digit(c, 16) >= 0)) {
            return fromHex(text)
          }
          if (raw.nonEmpty) return sha256Raw(raw)
        }
      } catch { case _: Exception => () }
    }
    randomBytes(32)
  }

  private def loadPolicyFromEnv(): Unit = {
    env.get("RE_A2A_POLICY_PATH").filter(_.nonEmpty) match {
      case None => setPolicy(defaultPolicy())
      case Some(p) =>
        try {
          val raw = Files.readString(Paths.get(p), StandardCharsets.UTF_8)
          parseJson(raw) match {
            case Left(err) =>
              policyOpt = None
              policyError = Some(err.message)
              policyDigestOpt = None
            case Right(doc) =>
              val errs = validatePolicy(doc, allowRuntimeModifyCheck = false)
              if (errs.nonEmpty) {
                policyOpt = None
                policyError = errs.headOption
                policyDigestOpt = None
              } else {
                policyOpt = Some(doc)
                policyError = None
                policyDigestOpt = Some(policyDigest(doc))
              }
          }
        } catch {
          case e: Exception =>
            policyOpt = None
            policyError = Some(e.getMessage)
            policyDigestOpt = None
        }
    }
  }

  def loadDirectory(overridePath: String = ""): Unit = lock.synchronized {
    if (overridePath.nonEmpty) {
      directoryPath = overridePath
    }
    directoryAgents.clear()
    directoryAgentCount = 0
    try {
      val path = Paths.get(directoryPath)
      if (Files.isRegularFile(path)) {
        val raw = Files.readString(path, StandardCharsets.UTF_8)
        parseJson(raw).toOption.foreach { doc =>
          val c = doc.hcursor
          c.downField("a2a").downField("agents").focus.flatMap(_.asObject).foreach { obj =>
            obj.toIterable.foreach { case (k, v) =>
              if (k.nonEmpty && v.isObject) directoryAgents(k) = v
            }
          }
          c.downField("a2aAgents").focus.foreach { agentsFocus =>
            agentsFocus.asObject.foreach { obj =>
              obj.toIterable.foreach { case (k, v) =>
                if (k.nonEmpty && v.isObject && !directoryAgents.contains(k)) directoryAgents(k) = v
              }
            }
            agentsFocus.asArray.foreach { arr =>
              arr.foreach { entry =>
                val ec = entry.hcursor
                val key = ec.get[String]("agentId").toOption.filter(_.nonEmpty)
                  .orElse(ec.get[String]("id").toOption.filter(_.nonEmpty))
                  .orElse(ec.get[String]("name").toOption.filter(_.nonEmpty))
                  .getOrElse("")
                if (key.nonEmpty && !directoryAgents.contains(key)) directoryAgents(key) = entry
              }
            }
          }
          c.downField("integrations").as[Vector[Json]].toOption.foreach { items =>
            items.foreach { entry =>
              val ec = entry.hcursor
              val typ = ec.get[String]("type").getOrElse("")
              val proto = ec.get[String]("protocol").getOrElse("")
              val a2aBlock = ec.downField("a2a").focus.filter(_.isObject)
              val key = ec.get[String]("a2aAgentId").toOption.filter(_.nonEmpty)
                .orElse(ec.get[String]("agentId").toOption.filter(_.nonEmpty))
                .orElse(ec.get[String]("id").toOption.filter(_.nonEmpty))
                .orElse(ec.get[String]("name").toOption.filter(_.nonEmpty))
                .getOrElse("")
              if (key.nonEmpty && (typ == "a2a" || proto == "a2a" || a2aBlock.isDefined) && !directoryAgents.contains(key)) {
                directoryAgents(key) = a2aBlock.getOrElse(entry)
              }
            }
          }
          directoryAgentCount = directoryAgents.size
        }
      }
    } catch { case _: Exception => directoryAgentCount = 0 }
  }

  def resolveAgent(agentId: String): Option[Json] = lock.synchronized {
    if (agentId.isEmpty) None else directoryAgents.get(agentId)
  }

  def setPolicy(policy: Json): Unit = lock.synchronized {
    val errs = validatePolicy(policy, allowRuntimeModifyCheck = false)
    if (errs.nonEmpty) {
      policyOpt = None
      policyError = errs.headOption
      policyDigestOpt = None
    } else {
      policyOpt = Some(policy)
      policyError = None
      policyDigestOpt = Some(policyDigest(policy))
    }
  }

  def agentCard(baseUrl: Option[String] = None): Json = {
    val url = baseUrl.filter(_.nonEmpty).getOrElse(s"https://127.0.0.1:$listenPort")
    Json.obj(
      "name"            -> "RealityEngine Perception Engine (Scala)".asJson,
      "description"     -> "Governed RealityEngine A2A v1.0.1 / OWASP ACS 0.1.5 perception endpoint".asJson,
      "url"             -> url.asJson,
      "version"         -> A2aVersion.asJson,
      "protocolVersion" -> "1.0".asJson,
      "instanceUuid"    -> instanceUuid.asJson,
      "capabilities"    -> Json.obj(
        "streaming"         -> false.asJson,
        "pushNotifications" -> false.asJson,
        "extensions"        -> Json.arr(
          Json.obj(
            "uri"         -> ExtensionUri.asJson,
            "description" -> "RealityEngine re-a2a-v0.1 frame, governance, and audit extension".asJson,
            "required"    -> true.asJson,
          )
        ),
      ),
      "defaultInputModes"  -> Json.arr("application/json".asJson),
      "defaultOutputModes" -> Json.arr("application/json".asJson),
      "skills" -> Json.arr(
        Json.obj(
          "id"          -> "perception-dispatch".asJson,
          "name"        -> "Perception Dispatch & Ingress".asJson,
          "description" -> "Governed A2A dispatch and completion ingress".asJson,
        )
      ),
    )
  }

  def statusJson(): Json = lock.synchronized {
    val agentIds = directoryAgents.keys.toVector.sorted
    val status = Json.obj(
      "participation" -> (if (enabledFlag) "active" else "not-active").asJson,
      "enabled"       -> enabledFlag.asJson,
      "reA2aVersion"  -> ReA2aVersion.asJson,
      "a2aVersion"    -> A2aVersion.asJson,
      "acsVersion"    -> AcsVersion.asJson,
      "policyDigest"  -> policyDigestOpt.fold(Json.Null)(Json.fromString),
      "directory"     -> Json.obj(
        "path"       -> directoryPath.asJson,
        "agentCount" -> directoryAgentCount.asJson,
        "agents"     -> agentIds.asJson,
      ),
      "openSessions"  -> sessionChains.size.asJson,
      "telemetry"     -> Json.obj(
        "dispatchesTotal"     -> dispatchesTotal.asJson,
        "dispatchesDelivered" -> dispatchesDelivered.asJson,
        "dispatchesParked"    -> dispatchesParked.asJson,
        "dispatchesFailed"    -> dispatchesFailed.asJson,
        "ingressTotal"        -> ingressTotal.asJson,
        "ingressCommitted"    -> ingressCommitted.asJson,
        "mcpCallsTotal"       -> mcpCallsTotal.asJson,
        "commitsAllowed"      -> commitsAllowed.asJson,
        "commitsDenied"       -> commitsDenied.asJson,
        "decisionsAllow"      -> decisionsAllow.asJson,
        "decisionsAsk"        -> decisionsAsk.asJson,
        "decisionsDeny"       -> decisionsDeny.asJson,
      ),
      "agbom"         -> Json.obj(
        "reA2aVersion" -> ReA2aVersion.asJson,
        "a2aVersion"   -> A2aVersion.asJson,
        "acsVersion"   -> AcsVersion.asJson,
        "mcpWrapped"   -> true.asJson,
        "tlsProfile"   -> "TLSv1.3".asJson,
        // The transport profile id, beside the negotiated protocol above.
        "boundaryTlsProfile" -> "re-transport-2026.11".asJson,
        "directoryAgents"    -> agentIds.asJson,
        "policyDigest"       -> policyDigestOpt.fold(Json.Null)(Json.fromString),
      ),
      "instanceUuid"  -> instanceUuid.asJson,
    )
    // Present only when a configured policy failed to load, never null (#1226).
    policyError.fold(status)(err => status.mapObject(_.add("policyError", err.asJson)))
  }

  def listAsks(statusFilter: Option[String] = None): Json = lock.synchronized {
    val items = askOrder.flatMap { id =>
      asks.get(id).filter { ask =>
        statusFilter.forall(sf => sf.isEmpty || ask.hcursor.get[String]("status").toOption.contains(sf))
      }
    }.toSeq
    Json.obj("asks" -> Json.arr(items: _*))
  }

  private def appendSessionAuditLocked(
    sessionId: String,
    hook: String,
    requestPayload: Json,
    decision: Json,
    clock: Json,
  ): Json = {
    val chain = sessionChains.getOrElse(sessionId, Vector.empty)
    val seq = chain.size
    val prevHash = chain.lastOption.flatMap(_.hcursor.get[String]("chainHash").toOption).getOrElse(GenesisPrevHash)
    val reqHash = sha256Jcs(requestPayload)
    val dc = decision.hcursor
    val rec = Json.obj(
      "seq"          -> seq.asJson,
      "prevHash"     -> prevHash.asJson,
      "requestHash"  -> reqHash.asJson,
      "hook"         -> hook.asJson,
      "disposition"  -> dc.downField("disposition").focus.getOrElse("deny".asJson),
      "reason"       -> dc.get[String]("reason").getOrElse("").asJson,
      "policyDigest" -> dc.downField("policyDigest").focus.getOrElse(GenesisPrevHash.asJson),
      "klineRef"     -> Json.Null,
      "clock"        -> clock,
      "entry"        -> Json.obj("requestId" -> dc.downField("requestId").focus.getOrElse(Json.Null)),
    )
    val chainHash = sha256Jcs(rec)
    val sessionKey = deriveSessionKey(masterKey, sessionId)
    val entry = rec.mapObject(_.add("chainHash", chainHash.asJson).add("signature", hmacSha256Jcs(sessionKey, rec).asJson))
    sessionChains(sessionId) = chain :+ entry
    entry
  }

  private val ForbiddenExtensionKeys: Set[String] = Set(
    "token", "bearertoken", "bearer_token", "bearer-token",
    "accesstoken", "access_token", "access-token", "authorization",
    "aauthtoken", "aauth_token", "aauth-token",
    "aauthaccess", "aauth_access", "aauth-access",
    "signature-key", "signaturekey", "signature_key",
    "signature-input", "signatureinput", "signature_input",
    "privatekey", "private_key",
  )

  private def isWordAscii(c: Char): Boolean =
    (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_'

  private def isB64uAscii(c: Char): Boolean = isWordAscii(c) || c == '-'

  private def containsCompactJwt(s: String): Boolean = {
    val n = s.length
    var i = 0
    while (i + 7 < n) {
      if (s.charAt(i) == 'e' && s.charAt(i + 1) == 'y' && s.charAt(i + 2) == 'J' &&
          (i == 0 || !isWordAscii(s.charAt(i - 1)))) {
        var p = i + 3
        val p1 = p
        while (p < n && isB64uAscii(s.charAt(p))) p += 1
        if (p > p1 && p < n && s.charAt(p) == '.') {
          p += 1
          val p2 = p
          while (p < n && isB64uAscii(s.charAt(p))) p += 1
          if (p > p2 && p < n && s.charAt(p) == '.') {
            p += 1
            val p3 = p
            while (p < n && isB64uAscii(s.charAt(p))) p += 1
            if (p > p3 && (p == n || !isB64uAscii(s.charAt(p)))) return true
          }
        }
      }
      i += 1
    }
    false
  }

  /** Fold ASCII A-Z to a-z only; leave all non-ASCII codepoints untouched (CI#1270). */
  private def asciiLower(s: String): String = {
    val sb = new StringBuilder(s.length)
    var i = 0
    while (i < s.length) {
      val c = s.charAt(i)
      sb.append(if (c >= 'A' && c <= 'Z') (c + 32).toChar else c)
      i += 1
    }
    sb.toString()
  }

  private def stringLeaksCredential(s: String): Boolean = {
    if (containsCompactJwt(s)) return true
    val low = asciiLower(s)
    low.contains("bearer ") || low.contains("sig=jwt;")
  }

  private def containsForbiddenTokenKey(node: Json): Boolean = node.fold(
    false,
    _ => false,
    _ => false,
    stringLeaksCredential,
    _.exists(containsForbiddenTokenKey),
    obj =>
      (obj.contains("kty") && obj.contains("d")) ||
        obj.toIterable.exists { case (k, v) =>
          ForbiddenExtensionKeys.contains(asciiLower(k)) || containsForbiddenTokenKey(v)
        },
  )

  private def jsonRpcError(id: Json, code: Int, message: String, data: Option[Json] = None): Json = {
    val errBase = Json.obj("code" -> code.asJson, "message" -> message.asJson)
    val err = data.fold(errBase)(d => errBase.mapObject(_.add("data", d)))
    Json.obj("jsonrpc" -> "2.0".asJson, "id" -> id, "error" -> err)
  }

  private def jsonRpcOk(id: Json, result: Json): Json =
    Json.obj("jsonrpc" -> "2.0".asJson, "id" -> id, "result" -> result)

  def resolveAsk(
    askId: String,
    body: Json,
    onDispatchStatus: (String, String) => Unit = (_, _) => (),
  ): (Int, Json) = {
    if (!body.isObject) {
      return (400, Json.obj("error" -> "ask resolution body must be a JSON object".asJson))
    }
    val c = body.hcursor
    val decision = c.get[String]("decision").getOrElse("")
    val approver = c.get[String]("approver").getOrElse("")
    val resReason = c.get[String]("reason").getOrElse("")
    if ((decision != "approve" && decision != "deny") || approver.isEmpty) {
      return (400, Json.obj("error" -> "decision ('approve'|'deny') and non-empty approver are required".asJson))
    }

    var dispatchId = ""
    val updatedAsk = lock.synchronized {
      asks.get(askId) match {
        case None => return (404, Json.obj("error" -> "Ask not found".asJson))
        case Some(ask) =>
          val ac = ask.hcursor
          if (!ac.get[String]("status").contains("pending")) {
            return (409, Json.obj("error" -> "Ask already resolved".asJson))
          }
          val preparer = ac.get[String]("preparer").getOrElse("")
          if (approver == preparer) {
            return (403, Json.obj("error" -> "approver must differ from preparer".asJson))
          }
          val now = System.currentTimeMillis()
          var nextAsk = ask.mapObject(
            _.add("status", (if (decision == "approve") "approved" else "denied").asJson)
              .add("approver", approver.asJson)
              .add("resolvedAt", now.asJson)
          )
          if (resReason.nonEmpty) {
            nextAsk = nextAsk.mapObject(_.add("resolutionReason", resReason.asJson))
          }
          asks(askId) = nextAsk

          val sessionId = ac.get[String]("sessionId").getOrElse("")
          dispatchId = ac.get[String]("dispatchId").getOrElse("")
          sequenceCounter += 1L
          val seq = sequenceCounter
          val clock = Json.obj("instance" -> instanceUuid.asJson, "lamport" -> seq.asJson, "step" -> seq.asJson)
          val govRec = Json.obj(
            "hook"         -> "steps/askResolution".asJson,
            "disposition"  -> (if (decision == "approve") "allow" else "deny").asJson,
            "reason"       -> (if (resReason.nonEmpty) resReason else decision).asJson,
            "policyDigest" -> policyDigestOpt.getOrElse(GenesisPrevHash).asJson,
            "requestId"    -> askId.asJson,
            "sessionId"    -> sessionId.asJson,
            "clock"        -> clock,
          )
          appendSessionAuditLocked(sessionId, "steps/askResolution", body, govRec, clock)
          nextAsk
      }
    }
    if (dispatchId.nonEmpty) {
      onDispatchStatus(dispatchId, if (decision == "approve") "unparked" else "failed")
    }
    (200, Json.obj("success" -> true.asJson, "ask" -> updatedAsk))
  }

  private def validateFrameProfile(ext: Json): Option[String] = {
    val ec = ext.hcursor
    val profileField = ec.downField("profile").focus
    val hasFrameProfile = profileField.exists { p =>
      p.asString.contains("frame") ||
      p.asArray.exists(_.exists(_.asString.contains("frame")))
    }
    if (!hasFrameProfile && ec.downField("frame").focus.isEmpty) {
      return None
    }
    val frame = ec.downField("frame").focus.filter(_.isObject).getOrElse(
      return Some("frame extension profile requires extension.frame object")
    )
    val fc = frame.hcursor
    val assetId = fc.get[String]("assetId").getOrElse("")
    val contId = fc.downField("continuation").get[String]("continuationId").getOrElse("")
    if (assetId.isEmpty || contId.isEmpty) {
      return Some("frame extension profile requires frame.assetId and frame.continuation.continuationId")
    }
    None
  }

  private def extractCommitValues(msg: Json): Option[Json] = {
    msg.hcursor.downField("parts").as[Vector[Json]].toOption.flatMap { parts =>
      parts.flatMap { part =>
        part.hcursor.downField("data").downField("values").focus.filter(_.isObject)
      }.headOption
    }
  }

  private def envGet(name: String): String =
    env.get(name).orElse(sys.env.get(name)).map(_.trim).getOrElse("")

  private def tlsProfileActive: Boolean =
    envGet("RE_TLS").equalsIgnoreCase("on") ||
    envGet("RE_TLS_CA").nonEmpty ||
    envGet("RE_TLS_CERT").nonEmpty

  private def defaultHttpTransport(url: String, headers: Map[String, String], rpc: Json): Json = {
    val conn = URI.create(url).toURL.openConnection().asInstanceOf[HttpURLConnection]
    conn match {
      case https: HttpsURLConnection =>
        val caOpt = Option(envGet("RE_TLS_CA")).filter(_.nonEmpty)
        val certOpt = Option(envGet("RE_TLS_CERT")).filter(_.nonEmpty)
        val keyOpt = Option(envGet("RE_TLS_KEY")).filter(_.nonEmpty)
        if (caOpt.isDefined) {
          val own = for {
            cert <- certOpt
            key  <- keyOpt
            ca   <- caOpt
          } yield LaneTls.Settings(cert, key, ca, Option(envGet("RE_TLS_CRL")).filter(_.nonEmpty))
          val host = URI.create(url).getHost
          if (LaneTls.isInternalHost(host)) {
            https.setSSLSocketFactory(LaneTls.internalSocketFactory(caOpt.get, Option(envGet("RE_TLS_CRL")).filter(_.nonEmpty), own))
          } else {
            LaneTls.customizeConnection(https)
          }
        } else {
          LaneTls.customizeConnection(https)
        }
      case _ => ()
    }
    conn.setRequestMethod("POST")
    conn.setConnectTimeout(15000)
    conn.setReadTimeout(15000)
    conn.setDoOutput(true)
    conn.setRequestProperty("Content-Type", "application/json")
    headers.foreach { case (k, v) => conn.setRequestProperty(k, v) }
    val payloadBytes = rpc.noSpaces.getBytes(StandardCharsets.UTF_8)
    val os = conn.getOutputStream
    try {
      os.write(payloadBytes)
      os.flush()
    } finally {
      os.close()
    }
    val statusCode = conn.getResponseCode
    val stream = if (statusCode >= 400) conn.getErrorStream else conn.getInputStream
    val respText = if (stream != null) {
      val src = Source.fromInputStream(stream, StandardCharsets.UTF_8.name())
      try src.mkString finally src.close()
    } else ""
    if (respText.nonEmpty) {
      parseJson(respText) match {
        case Right(parsed) if statusCode < 400 => parsed
        case Right(parsed) =>
          Json.obj("error" -> Json.obj("code" -> (-32000).asJson, "message" -> s"HTTP $statusCode".asJson, "data" -> parsed))
        case Left(_) if statusCode < 400 => Json.obj("raw" -> respText.asJson)
        case Left(_) =>
          Json.obj("error" -> Json.obj("code" -> (-32000).asJson, "message" -> s"HTTP $statusCode: $respText".asJson))
      }
    } else if (statusCode < 400) {
      Json.obj()
    } else {
      Json.obj("error" -> Json.obj("code" -> (-32000).asJson, "message" -> s"HTTP $statusCode".asJson))
    }
  }

  /** The K4 egress dispatch (A2A_FRAMEWORK_SPEC 7.3 and 7.4,
    * RealityEngine_CI#1229, on the C++/LSP model). Every call counts once in
    * dispatchesTotal and once in exactly one outcome, by the status it
    * returns, early refusals included (#1226).
    */
  def dispatchA2a(
    request: Json,
    onDispatchStatus: (String, String) => Unit = (_, _) => (),
    transportOpt: Option[(String, Map[String, String], Json) => Json] = None,
  ): Json = {
    val out = dispatchA2aUncounted(request, onDispatchStatus, transportOpt)
    lock.synchronized {
      dispatchesTotal += 1
      out.hcursor.get[String]("status").getOrElse("failed") match {
        case "delivered"            => dispatchesDelivered += 1
        case "parked" | "pending"   => dispatchesParked += 1
        case _                      => dispatchesFailed += 1
      }
    }
    out
  }

  private def dispatchA2aUncounted(
    request: Json,
    onDispatchStatus: (String, String) => Unit,
    transportOpt: Option[(String, Map[String, String], Json) => Json],
  ): Json = {
    if (!request.isObject) {
      return Json.obj("status" -> "failed".asJson, "error" -> "dispatch request must be an object".asJson)
    }
    val rc = request.hcursor
    def text(key: String): Option[String] = rc.get[String](key).toOption.filter(_.nonEmpty)
    val dispatchId = text("dispatchId").getOrElse("")
    if (dispatchId.isEmpty) {
      return Json.obj("status" -> "failed".asJson, "error" -> "dispatchId is required".asJson)
    }
    val attempt = rc.get[Long]("attempt").getOrElse(1L)
    val agentId = text("agentId").getOrElse("")
    val targetUrl = text("targetUrl")
      .orElse(if (agentId.nonEmpty) resolveAgent(agentId).flatMap(_.hcursor.get[String]("url").toOption).filter(_.nonEmpty) else None)
      .getOrElse("")
    if (targetUrl.isEmpty) {
      onDispatchStatus(dispatchId, "failed")
      return Json.obj("dispatchId" -> dispatchId.asJson, "status" -> "failed".asJson, "error" -> "agent_directory_unresolved".asJson)
    }
    val uuid = instanceUuid
    val preparer = text("preparer").getOrElse(uuid)
    val skill = text("skill").getOrElse("respond")
    val prompt = text("prompt").getOrElse("Execute RealityEngine step")
    val contextId = text("contextId").getOrElse(s"re:$uuid:$dispatchId")
    val messageId = s"re:$uuid:$dispatchId:$attempt"

    val extRaw = rc.downField("extension").focus.filter(_.isObject).flatMap(_.asObject).getOrElse(JsonObject.empty)
    val withProfile = if (extRaw.contains("profile")) extRaw else extRaw.add("profile", Json.arr("dispatch".asJson))
    val dispBase = withProfile("dispatch").flatMap(_.asObject).getOrElse(JsonObject.empty)
      .add("instanceUuid", uuid.asJson)
      .add("dispatchId", dispatchId.asJson)
      .add("skill", skill.asJson)
      .add("preparer", preparer.asJson)
    val dispObj = rc.downField("requiresApproval").focus.filter(_.isBoolean) match {
      case Some(ra) => dispBase.add("requiresApproval", ra)
      case None     => dispBase
    }
    val withDispatch = withProfile.add("dispatch", Json.fromJsonObject(dispObj))
    val extension = Json.fromJsonObject(
      if (withDispatch.contains("context")) withDispatch
      else withDispatch.add("context", Json.obj("scope" -> "dispatch".asJson, "contextId" -> contextId.asJson))
    )
    if (containsForbiddenTokenKey(extension)) {
      onDispatchStatus(dispatchId, "failed")
      return Json.obj("dispatchId" -> dispatchId.asJson, "status" -> "failed".asJson, "error" -> "token_in_extension_forbidden".asJson)
    }

    // 7.3: the five pre-send hooks in order, each decided against the same
    // payload with requestId <messageId>:<hook>. allow goes on, modify carries
    // its redaction forward, and deny, ask or defer stops the dispatch at that
    // hook; a hook not reached is not recorded.
    var preDecision = Json.Null
    var openEntry = Json.Null
    var disposition = "allow"
    var stopHook = ""
    var askId = ""
    var sendPrompt = prompt
    lock.synchronized {
      var payload = Json.obj(
        "request"   -> Json.obj("sessionId" -> dispatchId.asJson, "nonce" -> "".asJson, "timestampMs" -> System.currentTimeMillis().asJson),
        "caller"    -> rc.downField("caller").focus.filter(_.isObject).getOrElse(Json.obj("service" -> "perception-engine".asJson)),
        "target"    -> Json.obj("agentId" -> agentId.asJson, "url" -> targetUrl.asJson),
        "prompt"    -> Json.obj("text" -> prompt.asJson),
        "extension" -> extension,
      )
      val hooks = EgressPreSendHooks.iterator
      while (hooks.hasNext && stopHook.isEmpty) {
        val hook = hooks.next()
        sequenceCounter += 1L
        val clock = Json.obj("instance" -> uuid.asJson, "lamport" -> sequenceCounter.asJson, "step" -> sequenceCounter.asJson)
        val evalPayload = payload.hcursor.downField("request")
          .withFocus(_.mapObject(_.add("requestId", s"$messageId:$hook".asJson))).top.getOrElse(payload)
        val evalRes = evaluatePolicy(policyOpt, hook, evalPayload, clock = Some(clock), nowMs = Some(System.currentTimeMillis()))
        preDecision = evalRes.decision
        recordDispositionLocked(preDecision)
        openEntry = appendSessionAuditLocked(dispatchId, hook, evalPayload, preDecision, clock)
        disposition = preDecision.hcursor.get[String]("disposition").getOrElse("deny")
        if (disposition == "modify") {
          payload = evalRes.effectivePayload
          payload.hcursor.downField("prompt").get[String]("text").foreach(t => sendPrompt = t)
        } else if (disposition == "deny" || disposition == "ask" || disposition == "defer") {
          stopHook = hook
        }
      }
      if (disposition == "ask") {
        askId = s"ask-$sequenceCounter"
        asks(askId) = Json.obj(
          "askId"        -> askId.asJson,
          "dispatchId"   -> dispatchId.asJson,
          "sessionId"    -> dispatchId.asJson,
          "hook"         -> stopHook.asJson,
          "reason"       -> preDecision.hcursor.get[String]("reason").getOrElse("").asJson,
          "requestHash"  -> openEntry.hcursor.downField("requestHash").focus.getOrElse(Json.Null),
          "policyDigest" -> preDecision.hcursor.downField("policyDigest").focus.getOrElse(Json.Null),
          "preparer"     -> preparer.asJson,
          "status"       -> "pending".asJson,
        )
        askOrder += askId
        while (askOrder.size > 256) asks.remove(askOrder.remove(0))
      }
    }
    val openChain = openEntry.hcursor.downField("chainHash").focus.getOrElse(Json.Null)
    disposition match {
      case "deny" =>
        onDispatchStatus(dispatchId, "failed")
        return Json.obj(
          "dispatchId" -> dispatchId.asJson,
          "status"     -> "failed".asJson,
          "error"      -> s"acs:deny:$stopHook:${preDecision.hcursor.get[String]("reason").getOrElse("")}".asJson,
          "chainHash"  -> openChain,
          "decision"   -> preDecision,
        )
      case "ask" | "defer" =>
        onDispatchStatus(dispatchId, "parked")
        val parked = Json.obj(
          "dispatchId" -> dispatchId.asJson,
          "status"     -> "parked".asJson,
          "chainHash"  -> openChain,
          "decision"   -> preDecision,
        )
        return if (disposition == "ask") parked.mapObject(_.add("askId", askId.asJson)) else parked
      case _ => ()
    }

    // 7.4: the message.
    val rpc = Json.obj(
      "jsonrpc" -> "2.0".asJson,
      "id"      -> messageId.asJson,
      "method"  -> "SendMessage".asJson,
      "params"  -> Json.obj(
        "message" -> Json.obj(
          "messageId" -> messageId.asJson,
          "role"      -> "ROLE_USER".asJson,
          "contextId" -> contextId.asJson,
          "parts"     -> Json.arr(Json.obj("text" -> sendPrompt.asJson)),
          "metadata"  -> Json.obj(ExtensionUri -> extension),
        ),
        "configuration" -> Json.obj(),
      ),
    )
    val headers = Map("A2A-Version" -> "1.0", "A2A-Extensions" -> ExtensionUri)
    def fail(error: String): Json = {
      onDispatchStatus(dispatchId, "failed")
      Json.obj("dispatchId" -> dispatchId.asJson, "status" -> "failed".asJson, "error" -> error.asJson, "chainHash" -> openChain)
    }
    val respJson = transportOpt match {
      case Some(tx) =>
        try tx(targetUrl, headers, rpc)
        catch { case e: Exception => return fail(s"a2a:transport:${e.getMessage}") }
      case None =>
        A2AFramework.tlsRefusal(targetUrl, Set("on", "true", "1").contains(envGet("RE_TLS").toLowerCase), laneMaterialPresent) match {
          case Some(refusal) => return fail(refusal)
          case None => ()
        }
        val endpoint = if (targetUrl.endsWith("/")) targetUrl + "a2a" else targetUrl + "/a2a"
        try defaultHttpTransport(endpoint, headers, rpc)
        catch { case e: Exception => return fail(s"a2a:transport:${e.getMessage}") }
    }

    // 7.4: the reply's state maps to the ledger status.
    val taskObj = respJson.hcursor.downField("result").downField("task").focus.filter(_.isObject)
    var ledgerStatus = "failed"
    var errMsg = ""
    var taskId = ""
    var outContextId = contextId
    taskObj match {
      case Some(task) =>
        val tc = task.hcursor
        taskId = tc.get[String]("id").getOrElse("")
        tc.get[String]("contextId").toOption.filter(_.nonEmpty).foreach(c => outContextId = c)
        tc.downField("status").get[String]("state").getOrElse("") match {
          case "TASK_STATE_COMPLETED" | "completed"           => ledgerStatus = "delivered"
          case "TASK_STATE_INPUT_REQUIRED" | "input-required" => ledgerStatus = "parked"
          case "TASK_STATE_CANCELED" | "canceled"             => errMsg = "a2a:canceled"
          case "TASK_STATE_REJECTED" | "rejected"             => errMsg = "a2a:rejected"
          case other                                          => errMsg = s"a2a:failed:$other"
        }
      case None =>
        errMsg = respJson.hcursor.downField("error").focus.filter(_.isObject) match {
          case Some(e) => s"a2a:rpc:${e.hcursor.get[String]("message").toOption.filter(_.nonEmpty).getOrElse("error")}"
          case None    => "a2a:http:200"
        }
    }

    // 7.4: steps/toolCallResult, decided once on every reply.
    val sealEntry = lock.synchronized {
      sequenceCounter += 1L
      val rClock = Json.obj("instance" -> uuid.asJson, "lamport" -> sequenceCounter.asJson, "step" -> sequenceCounter.asJson)
      val rNow = System.currentTimeMillis()
      val rPayload = Json.obj(
        "request" -> Json.obj(
          "requestId"   -> s"$messageId:result".asJson,
          "sessionId"   -> dispatchId.asJson,
          "nonce"       -> "".asJson,
          "timestampMs" -> rNow.asJson,
        ),
        "ledgerStatus" -> ledgerStatus.asJson,
      )
      val rDecision = evaluatePolicy(policyOpt, "steps/toolCallResult", rPayload, clock = Some(rClock), nowMs = Some(rNow)).decision
      recordDispositionLocked(rDecision)
      val entry = appendSessionAuditLocked(dispatchId, "steps/toolCallResult", rPayload, rDecision, rClock)
      if (!rDecision.hcursor.get[String]("disposition").toOption.contains("allow")) {
        ledgerStatus = "failed"
        errMsg = "acs:deny:steps/toolCallResult"
      }
      entry
    }
    onDispatchStatus(dispatchId, ledgerStatus)
    val chainHash = sealEntry.hcursor.downField("chainHash").focus.getOrElse(Json.Null)
    val base = JsonObject(
      "dispatchId"      -> dispatchId.asJson,
      "status"          -> ledgerStatus.asJson,
      "messageId"       -> messageId.asJson,
      "contextId"       -> outContextId.asJson,
      "taskId"          -> taskId.asJson,
      "chainHash"       -> chainHash,
      "providerReceipt" -> Json.obj(
        "externalRunId" -> taskId.asJson,
        "contextId"     -> outContextId.asJson,
        "agentUrl"      -> targetUrl.asJson,
        "chainHash"     -> chainHash,
      ),
    )
    val withErr = if (errMsg.nonEmpty) base.add("error", errMsg.asJson) else base
    Json.fromJsonObject(taskObj.fold(withErr)(t => withErr.add("task", t)))
  }

  private def laneMaterialPresent: Boolean = {
    val paths = Seq(envGet("RE_TLS_CA"), envGet("RE_TLS_CERT"), envGet("RE_TLS_KEY"))
    paths.forall(p => p.nonEmpty && Files.isRegularFile(Paths.get(p)))
  }

  def wrapMcpCall(
    sessionId: String,
    mcpMethod: String,
    params: Json = Json.obj(),
    executorOpt: Option[(String, Json) => Json] = None,
  ): Json = {
    val hook = if (mcpMethod.startsWith("protocols/MCP/")) mcpMethod else s"protocols/MCP/$mcpMethod"
    val (decision, auditEntry, allowed) = lock.synchronized {
      mcpCallsTotal += 1
      sequenceCounter += 1L
      val seq = sequenceCounter
      val now = System.currentTimeMillis()
      val clock = Json.obj("instance" -> instanceUuid.asJson, "lamport" -> seq.asJson, "step" -> seq.asJson)
      val evalPayload = Json.obj(
        "request" -> Json.obj(
          "requestId"   -> s"mcp-$seq".asJson,
          "sessionId"   -> (if (sessionId.nonEmpty) sessionId else "default").asJson,
          "timestampMs" -> now.asJson,
        ),
        "extension" -> Json.obj("mcp" -> Json.obj("method" -> mcpMethod.asJson, "params" -> params)),
      )
      val evalRes = evaluatePolicy(policyOpt, hook, evalPayload, clock = Some(clock), nowMs = Some(now))
      val d = evalRes.decision
      recordDispositionLocked(d)
      val a = appendSessionAuditLocked(if (sessionId.nonEmpty) sessionId else "default", hook, evalPayload, d, clock)
      val ok = d.hcursor.get[String]("disposition").contains("allow")
      (d, a, ok)
    }
    if (!allowed) {
      Json.obj("allowed" -> false.asJson, "hook" -> hook.asJson, "decision" -> decision, "audit" -> auditEntry)
    } else {
      val execRes = executorOpt.map(_(mcpMethod, params)).getOrElse(Json.obj("method" -> mcpMethod.asJson, "ok" -> true.asJson))
      Json.obj("allowed" -> true.asJson, "hook" -> hook.asJson, "decision" -> decision, "audit" -> auditEntry, "result" -> execRes)
    }
  }

  private def isUuid36(u: String): Boolean = {
    if (u.length != 36) return false
    var i = 0
    while (i < 36) {
      val c = u.charAt(i)
      if (i == 8 || i == 13 || i == 18 || i == 23) {
        if (c != '-') return false
      } else if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F'))) {
        return false
      }
      i += 1
    }
    true
  }

  def resolveOriginAttribution(headersLower: Map[String, String]): OriginAttribution = {
    val verified = headersLower.get("x-aauth-verified").exists(_.trim.equalsIgnoreCase("true"))
    if (!verified) return OriginAttribution()
    val agentSub = headersLower.get("x-aauth-agent-sub").map(_.trim).filter(_.nonEmpty)
    val rawOpt = headersLower.get("x-aauth-origin-instance").map(_.trim).filter(_.nonEmpty)
    if (rawOpt.isEmpty) return OriginAttribution(agentSub = agentSub)
    val low = rawOpt.get.toLowerCase
    val prefix = "urn:uuid:"
    if (!low.startsWith(prefix) || low.length != prefix.length + 36) {
      return OriginAttribution(agentSub = agentSub, error = Some("invalid_origin_instance"))
    }
    val uuid = low.substring(prefix.length)
    if (!isUuid36(uuid)) {
      return OriginAttribution(agentSub = agentSub, error = Some("invalid_origin_instance"))
    }
    val ownRaw = instanceUuid.trim.toLowerCase
    val ownUuid = if (ownRaw.startsWith(prefix)) ownRaw.substring(prefix.length) else ownRaw
    if (uuid == ownUuid) {
      return OriginAttribution(agentSub = agentSub)
    }
    OriginAttribution(
      foreignOrigin = true,
      originInstance = Some(prefix + uuid),
      originUuid = Some(uuid),
      agentSub = agentSub,
    )
  }

  def inboundFramesJson(): Json = lock.synchronized {
    Json.obj(inboundFrames.toSeq: _*)
  }

  def handleRpc(
    headersLower: Map[String, String],
    body: Json,
    onDispatchStatus: (String, String) => Unit = (_, _) => (),
    onCommitIngress: (Json, Json) => Unit = (_, _) => (),
    onAttributedCommit: (Json, Json, OriginAttribution) => Unit = (_, _, _) => (),
  ): (Int, Json) = {
    if (!body.isObject) {
      return (400, jsonRpcError(Json.Null, -32600, "Invalid JSON-RPC request object"))
    }
    val c = body.hcursor
    val rpcId = c.downField("id").focus.getOrElse(Json.Null)
    val rawMethod = c.get[String]("method").getOrElse("")
    if (!c.get[String]("jsonrpc").contains("2.0") || rawMethod.isEmpty) {
      return (400, jsonRpcError(rpcId, -32600, "Invalid Request: expected jsonrpc '2.0' and method"))
    }
    val method = rawMethod match {
      case "SendMessage" => "message/send"
      case "GetTask"     => "tasks/get"
      case "CancelTask"  => "tasks/cancel"
      case other         => other
    }

    headersLower.get("a2a-version").foreach { ver =>
      if (ver != "1.0" && ver != A2aVersion) {
        return (400, jsonRpcError(rpcId, -32602, "Unsupported A2A-Version header"))
      }
    }
    headersLower.get("a2a-extensions") match {
      case Some(exts) if exts.contains(ExtensionUri) => ()
      case Some(_) => return (400, jsonRpcError(rpcId, -32602, "Missing required re-a2a-v0.1 URI in A2A-Extensions"))
      case None    => return (400, jsonRpcError(rpcId, -32602, "Missing A2A-Extensions header"))
    }

    val params = c.downField("params").focus.filter(_.isObject).getOrElse(Json.obj())

    if (method == "tasks/get") {
      val taskId = params.hcursor.get[String]("id").getOrElse("")
      return lock.synchronized {
        tasks.get(taskId) match {
          case Some(t) => (200, jsonRpcOk(rpcId, Json.obj("task" -> t)))
          case None    => (404, jsonRpcError(rpcId, -32004, "Task not found"))
        }
      }
    }

    if (method == "tasks/cancel") {
      val taskId = params.hcursor.get[String]("id").getOrElse("")
      return lock.synchronized {
        tasks.get(taskId) match {
          case Some(t) =>
            val updated = t.mapObject(_.add("status", Json.obj("state" -> "TASK_STATE_CANCELED".asJson)))
            tasks(taskId) = updated
            (200, jsonRpcOk(rpcId, Json.obj("task" -> updated)))
          case None => (404, jsonRpcError(rpcId, -32004, "Task not found"))
        }
      }
    }

    if (method != "message/send") {
      return (404, jsonRpcError(rpcId, -32601, s"Method not found: $method"))
    }
    if (!enabledFlag) {
      return (503, jsonRpcError(rpcId, -32002, "A2A participation is not-active"))
    }

    val msgOpt = params.hcursor.downField("message").focus.filter(_.isObject)
    if (msgOpt.isEmpty) {
      return (400, jsonRpcError(rpcId, -32602, "params.message object is required"))
    }
    val msg = msgOpt.get
    val extOpt = msg.hcursor.downField("metadata").downField(ExtensionUri).focus.filter(_.isObject)
    if (extOpt.isEmpty) {
      return (400, jsonRpcError(rpcId, -32602, "message.metadata must include re-a2a-v0.1 extension object"))
    }
    val ext = extOpt.get
    if (containsForbiddenTokenKey(ext)) {
      return (400, jsonRpcError(rpcId, -32602, "token_in_extension_forbidden"))
    }
    validateFrameProfile(ext).foreach { frameErr =>
      return (400, jsonRpcError(rpcId, -32602, frameErr))
    }

    val originAttr = resolveOriginAttribution(headersLower)
    originAttr.error.foreach { err =>
      return (400, jsonRpcError(rpcId, -32602, err))
    }

    val extCtx = ext.hcursor.downField("context").focus.getOrElse(Json.obj())
    val extDisp = ext.hcursor.downField("dispatch").focus.getOrElse(Json.obj())
    val sessionId = msg.hcursor.get[String]("contextId").toOption.filter(_.nonEmpty)
      .orElse(extCtx.hcursor.get[String]("contextId").toOption.filter(_.nonEmpty))
      .getOrElse("default")
    val auditSessionId =
      if (originAttr.foreignOrigin) s"foreign:${originAttr.originInstance.get}:$sessionId"
      else sessionId
    val dispatchId = extDisp.hcursor.get[String]("dispatchId").getOrElse("")
    val msgId = msg.hcursor.get[String]("messageId").getOrElse("")
    val rawPreparer = extDisp.hcursor.get[String]("preparer").toOption.filter(_.nonEmpty)
    val preparer =
      if (originAttr.foreignOrigin) {
        rawPreparer.filter(_ != instanceUuid).getOrElse(originAttr.originInstance.get)
      } else {
        rawPreparer
          .orElse(extDisp.hcursor.get[String]("instanceUuid").toOption.filter(_.nonEmpty))
          .getOrElse(instanceUuid)
      }
    val hook = ext.hcursor.get[String]("hook").toOption.filter(_.nonEmpty).getOrElse("steps/userMessage")

    var decision = Json.Null
    var auditEntry = Json.Null
    var askId = ""
    var taskObj = Json.Null
    var disposition = ""
    var commitDenied = false
    var commitDecision = Json.Null
    var commitAudit = Json.Null
    var commitValuesOpt: Option[Json] = None

    lock.synchronized {
      ingressTotal += 1
      sequenceCounter += 1L
      val seq = sequenceCounter
      val effDispatchId = if (dispatchId.nonEmpty) dispatchId else s"dispatch-$seq"
      val reqId = if (msgId.nonEmpty) msgId else s"req-$seq"
      val now = System.currentTimeMillis()
      val clock = Json.obj("instance" -> instanceUuid.asJson, "lamport" -> seq.asJson, "step" -> seq.asJson)
      val baseCaller = params.hcursor.downField("caller").focus.filter(_.isObject).getOrElse(Json.obj("service" -> "a2a-caller".asJson))
      val callerJson = if (originAttr.foreignOrigin) {
        var cObj = baseCaller.deepMerge(Json.obj(
          "originInstance" -> originAttr.originInstance.get.asJson,
          "foreignOrigin"  -> true.asJson,
        ))
        originAttr.agentSub.foreach { sub => cObj = cObj.deepMerge(Json.obj("agentSub" -> sub.asJson)) }
        cObj
      } else baseCaller
      val evalPayload = Json.obj(
        "request" -> Json.obj(
          "requestId"   -> reqId.asJson,
          "sessionId"   -> sessionId.asJson,
          "nonce"       -> msg.hcursor.get[String]("nonce").getOrElse("").asJson,
          "timestampMs" -> msg.hcursor.get[Long]("timestampMs").getOrElse(now).asJson,
        ),
        "caller"    -> callerJson,
        "extension" -> ext,
        "message"   -> msg,
      )
      val evalRes = evaluatePolicy(
        policyOpt, hook, evalPayload,
        clock = Some(clock),
        replayCache = Some(replayCache),
        nowMs = Some(now),
      )
      decision = evalRes.decision
      recordDispositionLocked(decision)
      auditEntry = appendSessionAuditLocked(auditSessionId, hook, evalPayload, decision, clock)
      disposition = decision.hcursor.get[String]("disposition").getOrElse("deny")

      if (disposition != "deny" && disposition != "ask") {
        extractCommitValues(msg).foreach { commitVals =>
          sequenceCounter += 1L
          val seqCommit = sequenceCounter
          val commitClock = Json.obj("instance" -> instanceUuid.asJson, "lamport" -> seqCommit.asJson, "step" -> seqCommit.asJson)
          val commitPayload = Json.obj(
            "request" -> Json.obj(
              "requestId"   -> s"$reqId-commit".asJson,
              "sessionId"   -> sessionId.asJson,
              "timestampMs" -> now.asJson,
            ),
            "caller"    -> callerJson,
            "extension" -> ext,
            "values"    -> commitVals,
          )
          val commitRes = evaluatePolicy(policyOpt, "steps/memoryStore", commitPayload, clock = Some(commitClock), nowMs = Some(now))
          commitDecision = commitRes.decision
          recordDispositionLocked(commitDecision)
          commitAudit = appendSessionAuditLocked(auditSessionId, "steps/memoryStore", commitPayload, commitDecision, commitClock)
          if (commitDecision.hcursor.get[String]("disposition").contains("allow")) {
            ingressCommitted += 1
            commitsAllowed += 1
            commitValuesOpt = Some(commitVals)
          } else {
            commitsDenied += 1
            commitDenied = true
          }
        }
      }

      val foreignFields = if (originAttr.foreignOrigin) {
        Json.obj("originInstance" -> originAttr.originInstance.get.asJson, "foreignOrigin" -> true.asJson)
      } else Json.obj()

      if (disposition == "ask") {
        askId = s"ask-$seq"
        val askObj = Json.obj(
          "askId"        -> askId.asJson,
          "dispatchId"   -> effDispatchId.asJson,
          "sessionId"    -> sessionId.asJson,
          "hook"         -> hook.asJson,
          "reason"       -> decision.hcursor.get[String]("reason").getOrElse("").asJson,
          "requestHash"  -> auditEntry.hcursor.downField("requestHash").focus.getOrElse(Json.Null),
          "policyDigest" -> decision.hcursor.downField("policyDigest").focus.getOrElse(Json.Null),
          "preparer"     -> preparer.asJson,
          "status"       -> "pending".asJson,
        ).deepMerge(foreignFields)
        asks(askId) = askObj
        askOrder += askId
        while (askOrder.size > 256) {
          asks.remove(askOrder.remove(0))
        }
      }

      val taskId = s"task-$seq"
      val taskState = disposition match {
        case "ask"  => "TASK_STATE_INPUT_REQUIRED"
        case "deny" => "TASK_STATE_FAILED"
        case _      => "TASK_STATE_COMPLETED"
      }
      taskObj = Json.obj(
        "id"        -> taskId.asJson,
        "contextId" -> sessionId.asJson,
        "status"    -> Json.obj("state" -> taskState.asJson),
        "artifacts" -> Json.arr(
          Json.obj(
            "artifactId" -> s"art-$seq".asJson,
            "parts" -> Json.arr(
              Json.obj("data" -> Json.obj("accepted" -> (disposition == "allow").asJson, "disposition" -> disposition.asJson))
            ),
            "metadata" -> Json.obj(ExtensionUri -> ext),
          )
        ),
      ).deepMerge(foreignFields)
      tasks(taskId) = taskObj
      taskOrder += taskId
      while (taskOrder.size > 256) {
        tasks.remove(taskOrder.remove(0))
      }

      if (disposition != "deny") {
        ext.hcursor.downField("frame").focus.filter(_.isObject).foreach { frameObj =>
          val assetId = frameObj.hcursor.get[String]("assetId").getOrElse("")
          val contId = frameObj.hcursor.downField("continuation").get[String]("continuationId").getOrElse("")
          val frameKey =
            if (originAttr.foreignOrigin) s"foreign:${originAttr.originInstance.get}:$assetId:$contId"
            else s"local:$assetId:$contId"
          val ownerInst = if (originAttr.foreignOrigin) originAttr.originInstance.get else instanceUuid
          val baseRec = Json.obj(
            "ownerInstance" -> ownerInst.asJson,
            "foreignOrigin" -> originAttr.foreignOrigin.asJson,
            "taskId"        -> taskId.asJson,
            "dispatchId"    -> effDispatchId.asJson,
            "sessionId"     -> sessionId.asJson,
            "frame"         -> frameObj,
          )
          val rec = originAttr.originInstance match {
            case Some(oi) if originAttr.foreignOrigin => baseRec.deepMerge(Json.obj("originInstance" -> oi.asJson))
            case _                                    => baseRec
          }
          if (!inboundFrames.contains(frameKey)) inboundFrameOrder += frameKey
          inboundFrames(frameKey) = rec
          while (inboundFrameOrder.size > 256) {
            inboundFrames.remove(inboundFrameOrder.remove(0))
          }
        }
      }
    }

    if (commitDenied) {
      return (403, jsonRpcError(rpcId, -32001, "Commit denied by steps/memoryStore", Some(Json.obj("decision" -> commitDecision, "audit" -> commitAudit))))
    }
    commitValuesOpt.foreach { vals =>
      onCommitIngress(vals, ext)
      onAttributedCommit(vals, ext, originAttr)
    }
    if (disposition == "deny") {
      return (403, jsonRpcError(rpcId, -32001, "Policy denied request", Some(Json.obj("decision" -> decision, "audit" -> auditEntry))))
    }
    val foreignResultFields = if (originAttr.foreignOrigin) {
      Json.obj("originInstance" -> originAttr.originInstance.get.asJson, "foreignOrigin" -> true.asJson)
    } else Json.obj()
    if (disposition == "ask") {
      if (dispatchId.nonEmpty) onDispatchStatus(dispatchId, "parked")
      return (200, jsonRpcOk(rpcId, Json.obj("task" -> taskObj, "askId" -> askId.asJson, "decision" -> decision, "audit" -> auditEntry).deepMerge(foreignResultFields)))
    }
    (200, jsonRpcOk(rpcId, Json.obj("task" -> taskObj, "decision" -> decision, "audit" -> auditEntry).deepMerge(foreignResultFields)))
  }
}
