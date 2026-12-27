package com.realityengine.acs

import com.realityengine.engine.Kline.{jcs, sha256Hex}
import io.circe.{Json, JsonObject}
import io.circe.parser.parse

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec
import scala.util.Try

/** The ACS Guardian vote on `POST /api/engine/process` (SURFACE_SPEC 1.7.0,
  * RealityEngine_CI#1175): a body with `acsVote` is decided by the instance's
  * per-call policy (a K7 decision table, A2A_FRAMEWORK_SPEC § 7.1) and
  * answered with a CI#929 verdict signed by the instance's own key. A vote
  * commits nothing: no step, no clock tick, no history record, no machine
  * touched. RealityEngine_CI's `config/acs-vote-golden.json` holds the vectors
  * every voter is held to. */
object AcsVote {
  val PolicyVersion = "re-a2a-policy-v0.1"
  private val Forbidden    = Set("triggerConfig", "severity", "paging", "runbook", "sla", "slaSeconds")
  private val Ops          = Set("eq", "ne", "in", "notIn", "prefix", "exists", "absent")
  private val Dispositions = Set("allow", "deny", "ask")
  /** The hooks a per-call policy may name: A2A_FRAMEWORK_SPEC § 7's table. */
  val Hooks: Set[String] = Set(
    "steps/sessionStart", "steps/agentTrigger", "steps/userMessage", "steps/turnStart",
    "steps/toolCallRequest", "steps/toolCallResult", "steps/agentResponse", "steps/memoryStore",
    "steps/turnEnd", "steps/sessionEnd",
    "protocols/MCP/initialize", "protocols/MCP/notifications/initialized", "protocols/MCP/ping",
    "protocols/MCP/tools/list", "protocols/MCP/resources/list", "protocols/MCP/prompts/list",
    "protocols/MCP/tools/call", "protocols/MCP/resources/read", "protocols/MCP/prompts/get",
    "protocols/MCP/notifications/resources/updated", "protocols/MCP/notifications/progress"
  )

  /** A refused vote: 400 for a malformed body, 503 for an instance that cannot vote. */
  final case class VoteError(status: Int, message: String)

  private def str(j: Json, k: String): Option[String] = j.hcursor.downField(k).as[String].toOption

  private def predErrors(node: Json, path: String): List[String] = node.asObject.filter(_.nonEmpty) match {
    case None => List(s"$path: predicate must be a non-empty object")
    case Some(m) =>
      Seq("all", "any").find(m.contains) match {
        case Some(k) =>
          m(k).flatMap(_.asArray) match {
            case None    => List(s"$path.$k: must be a list")
            case Some(l) => l.toList.zipWithIndex.flatMap { case (c, i) => predErrors(c, s"$path.$k[$i]") }
          }
        case None if m.contains("not") => predErrors(m("not").get, s"$path.not")
        case None =>
          val field = str(node, "field").filter(_.nonEmpty)
          val fieldErr = field match {
            case None                                              => List(s"$path.field: missing string field")
            case Some(f) if Forbidden.contains(f.takeWhile(_ != '.')) => List(s"$path: forbidden policy field '$f'")
            case _                                                 => Nil
          }
          fieldErr ++ (if (str(node, "op").exists(Ops.contains)) Nil else List(s"$path.op: invalid operator"))
      }
  }

  /** Every reason the document is refused at boot; empty when it loads. */
  def policyErrors(doc: Json): List[String] = {
    if (!doc.isObject) return List("policy document must be a JSON object")
    val version = if (str(doc, "policyVersion").contains(PolicyVersion)) Nil else List(s"policyVersion must equal '$PolicyVersion'")
    val default = doc.hcursor.downField("default").downField("disposition").as[String].toOption
    val defaultErr = if (default.exists(d => d == "allow" || d == "deny")) Nil else List("default.disposition must be 'allow' or 'deny'")
    val rulesErr = doc.hcursor.downField("rules").focus.flatMap(_.asArray) match {
      case None => List("'rules' must be a list")
      case Some(rules) =>
        rules.toList.zipWithIndex.flatMap { case (rule, i) =>
          if (!rule.isObject) List(s"rules[$i]: rule must be an object")
          else {
            val hook = if (str(rule, "hook").exists(Hooks.contains)) Nil else List(s"rules[$i].hook: unknown hook")
            val when = predErrors(rule.hcursor.downField("when").focus.getOrElse(Json.Null), s"rules[$i].when")
            val disp = rule.hcursor.downField("then").downField("disposition").as[String].toOption
            hook ++ when ++ (if (disp.exists(Dispositions.contains)) Nil else List(s"rules[$i].then.disposition must be one of allow, deny, ask"))
          }
        }
    }
    version ++ defaultErr ++ rulesErr
  }

  private def lookup(ctx: Json, dotted: String): Option[Json] =
    dotted.split('.').foldLeft(Option(ctx))((cur, part) => cur.flatMap(_.asObject).flatMap(_(part)))

  private def holds(pred: Json, ctx: Json): Boolean = {
    val m = pred.asObject.getOrElse(JsonObject.empty)
    m("all").flatMap(_.asArray) match {
      case Some(l) => return l.forall(holds(_, ctx))
      case None    =>
    }
    m("any").flatMap(_.asArray) match {
      case Some(l) => return l.exists(holds(_, ctx))
      case None    =>
    }
    if (m.contains("not")) return !holds(m("not").get, ctx)
    val op  = str(pred, "op").getOrElse("")
    val got = lookup(ctx, str(pred, "field").getOrElse(""))
    (op, got) match {
      case ("exists", g) => g.isDefined
      case ("absent", g) => g.isEmpty
      case (_, None)     => false
      case (o, Some(v)) =>
        val target = m("value").getOrElse(Json.Null)
        o match {
          case "eq"            => jcs(v) == jcs(target)
          case "ne"            => jcs(v) != jcs(target)
          case "in" | "notIn"  => target.asArray.exists(l => l.exists(t => jcs(t) == jcs(v)) == (o == "in"))
          case "prefix"        => (v.asString, target.asString) match {
            case (Some(s), Some(p)) => s.startsWith(p)
            case _                  => false
          }
          case _ => false
        }
    }
  }

  /** An instance that can vote: its policy, the policy's digest, its key and UUID. */
  final class Voter(policy: Json, key: Array[Byte], instanceUuid: String) {
    val digest: String = sha256Hex(jcs(policy))
    private val rules = policy.hcursor.downField("rules").focus.flatMap(_.asArray).getOrElse(Vector.empty)

    /** One `acsVote` body's signed `acsVerdict`. */
    def vote(acsVote: Json): Either[VoteError, Json] = {
      if (!acsVote.isObject) return Left(VoteError(400, "acsVote must be an object"))
      val voteId = str(acsVote, "voteId").filter(_.nonEmpty)
      val hook   = str(acsVote, "hook").filter(_.nonEmpty)
      if (voteId.isEmpty || hook.isEmpty)
        return Left(VoteError(400, "acsVote.voteId and acsVote.hook must be non-empty strings"))
      def part(k: String): Json = acsVote.hcursor.downField(k).focus.filter(_.isObject).getOrElse(Json.obj())
      val ctx = Json.obj("hook" -> Json.fromString(hook.get), "request" -> part("request"),
        "metadata" -> part("metadata"), "caller" -> part("caller"))
      // § 7.1: the first rule whose hook matches and whose `when` holds, else default.
      val (disposition, ruleId, reason) =
        rules.find(r => str(r, "hook") == hook && holds(r.hcursor.downField("when").focus.getOrElse(Json.Null), ctx)) match {
          case Some(r) =>
            val id   = str(r, "id").getOrElse("")
            val then = r.hcursor.downField("then").focus.getOrElse(Json.Null)
            (str(then, "disposition").getOrElse("deny"), id, str(then, "reason").getOrElse(id))
          case None =>
            val d = policy.hcursor.downField("default").focus.getOrElse(Json.Null)
            (str(d, "disposition").getOrElse("deny"), "", str(d, "reason").getOrElse("default"))
        }
      val signed = Json.obj(
        "voteId"        -> Json.fromString(voteId.get),
        "instanceUuid"  -> Json.fromString(instanceUuid),
        "corpusDigest"  -> Json.fromString(digest),
        "contextDigest" -> Json.fromString(sha256Hex(jcs(ctx))),
        "verdict"       -> Json.fromString(if (disposition == "allow") "allow" else "deny"),
        "chainHash"     -> Json.fromString(sha256Hex(jcs(Json.obj(
          "voteId" -> Json.fromString(voteId.get), "hook" -> Json.fromString(hook.get),
          "disposition" -> Json.fromString(disposition), "ruleId" -> Json.fromString(ruleId)))))
      )
      val mac = Mac.getInstance("HmacSHA256")
      mac.init(new SecretKeySpec(key, "HmacSHA256"))
      val signature = mac.doFinal(jcs(signed).getBytes(UTF_8)).map(b => f"${b & 0xff}%02x").mkString
      Right(signed.deepMerge(Json.obj(
        "signature"   -> Json.fromString(signature),
        "disposition" -> Json.fromString(disposition),
        "ruleId"      -> Json.fromString(ruleId),
        "reason"      -> Json.fromString(reason))))
    }
  }

  /** A voter for a policy document, a hex key and an instance UUID, or why not. */
  def voter(policy: Json, keyHex: String, instanceUuid: String): Either[String, Voter] = {
    val errors = policyErrors(policy)
    if (errors.nonEmpty) Left(s"the ACS policy is refused: ${errors.mkString("; ")}")
    else if (!keyHex.matches("[0-9a-fA-F]{64}")) Left("the ACS key must be 32 bytes as 64 hex characters")
    else if (instanceUuid.trim.isEmpty) Left("the instance has no UUID")
    else Right(new Voter(policy, keyHex.grouped(2).map(Integer.parseInt(_, 16).toByte).toArray, instanceUuid))
  }

  /** The voter from RE_ACS_POLICY_PATH and INSTANCE_ACS_KEY_FILE, read once at
    * boot, or why the instance cannot vote. */
  def voterFromEnv(instanceUuid: String, env: Map[String, String] = sys.env): Either[String, Voter] = {
    val path    = env.getOrElse("RE_ACS_POLICY_PATH", "").trim
    val keyFile = env.getOrElse("INSTANCE_ACS_KEY_FILE", "").trim
    def read(p: String, what: String): Either[String, String] =
      Try(new String(Files.readAllBytes(Paths.get(p)), UTF_8)).toEither.left.map(e => s"$what: ${e.getMessage}")
    if (path.isEmpty) Left("RE_ACS_POLICY_PATH is not set")
    else if (keyFile.isEmpty) Left("INSTANCE_ACS_KEY_FILE is not set")
    else for {
      text   <- read(path, "RE_ACS_POLICY_PATH")
      policy <- parse(text).left.map(e => s"RE_ACS_POLICY_PATH: ${e.getMessage}")
      key    <- read(keyFile, "INSTANCE_ACS_KEY_FILE")
      v      <- voter(policy, key.trim, instanceUuid)
    } yield v
  }
}
