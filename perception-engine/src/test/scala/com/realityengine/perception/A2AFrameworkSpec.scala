package com.realityengine.perception

import akka.http.scaladsl.model.StatusCodes
import akka.http.scaladsl.model.headers.RawHeader
import akka.http.scaladsl.testkit.ScalatestRouteTest
import akka.testkit.TestProbe
import com.realityengine.perception.a2a.{A2AFramework, A2AService}
import com.realityengine.perception.api.PerceptionRoutes
import com.realityengine.perception.engine.PerceptionEngine
import com.realityengine.perception.logging.AuditConfig
import com.realityengine.perception.store.SourceStore
import de.heikoseeberger.akkahttpcirce.FailFastCirceSupport._
import io.circe.Json
import io.circe.parser.{parse => parseJson}
import io.circe.syntax._
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.nio.file.Files

class A2AFrameworkSpec extends AnyWordSpec with Matchers with ScalatestRouteTest {

  import A2AFramework._

  private def mustParse(s: String): Json =
    parseJson(s).getOrElse(fail(s"Invalid test JSON: $s"))

  "A2AFramework JCS, HKDF/HMAC audit chain, and CI#929 verdict signing" should {
    "match golden V-C1/V-C2 and V-A1..V-A4 fixtures byte-for-byte" in {
      val jcsInput = mustParse("""{"z":1.0,"a":"café","b":-0.0,"nested":{"k2":[true,false,null],"k1":42}}""")
      jcs(jcsInput) shouldBe """{"a":"café","b":0,"nested":{"k1":42,"k2":[true,false,null]},"z":1}"""
      sha256Jcs(jcsInput) shouldBe "3e6913e93d2d99c64a89dac3380ae67e749407faeabdb3d2baedde717fc19b4c"

      val masterKey   = sha256Utf8("re-a2a-v0.1-fixture-master")
      val instanceKey = sha256Utf8("re-a2a-v0.1-fixture-instance")
      val sessionKey  = deriveSessionKey(masterKey, "disp-42")
      val steps = mustParse(
        """[
          |  {
          |    "hook": "steps/sessionStart",
          |    "disposition": "allow",
          |    "reason": "session-open",
          |    "policyDigest": "cb61a963c6ded526ee784279f6f574760425049326c8a5331d8e4cada93861f3",
          |    "klineRef": "kline-ifrs-99",
          |    "clock": { "instance": "inst-cpp-1-0001", "lamport": 100, "step": 1 },
          |    "requestPayload": { "sessionId": "disp-42", "step": 1 },
          |    "entry": { "event": "sessionStart" }
          |  },
          |  {
          |    "hook": "steps/sessionEnd",
          |    "disposition": "allow",
          |    "reason": "session-seal",
          |    "policyDigest": "cb61a963c6ded526ee784279f6f574760425049326c8a5331d8e4cada93861f3",
          |    "klineRef": "kline-ifrs-99",
          |    "clock": { "instance": "inst-cpp-1-0001", "lamport": 105, "step": 2 },
          |    "requestPayload": { "sessionId": "disp-42", "step": 2 },
          |    "entry": { "event": "sessionEnd" }
          |  }
          |]""".stripMargin
      ).asArray.get

      val chain = buildAuditChain(steps, Some(sessionKey))
      chain.size shouldBe 2
      chain(0).hcursor.get[String]("chainHash").toOption shouldBe
        Some("a1b1d844757e959b534cb1efd97c1dd4544ad551bf91b17b31ca1608cc65513c")
      chain(0).hcursor.get[String]("signature").toOption shouldBe
        Some("ad12c69b15e410c3ad51921c61d91c9994fddd5c3884a68bdcc0170dddfc74b4")
      chain(1).hcursor.get[String]("chainHash").toOption shouldBe
        Some("b49bf9e3393a17b62849d78198f62d1aa1cb7c4e43fbdc6b7d6f48ab1a696c17")
      chain(1).hcursor.get[String]("signature").toOption shouldBe
        Some("ed40a9cfe63762a0181afd5e497d19cafaab542be4827383f806d7c2299247d4")
      verifyAuditChain(chain, Some(sessionKey)) shouldBe empty

      val tampered = chain.updated(0, chain(0).mapObject(_.add("signature", ("f" * 64).asJson)))
      verifyAuditChain(tampered, Some(sessionKey)) should not be empty

      val vote = mustParse(
        """{
          |  "voteId": "vote-77",
          |  "instanceUuid": "inst-cpp-1-0001",
          |  "corpusDigest": "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
          |  "contextDigest": "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
          |  "verdict": "allow"
          |}""".stripMargin
      ).mapObject(_.add("chainHash", chain(1).hcursor.downField("chainHash").focus.get))
      val sig = signInstanceVerdict(instanceKey, vote)
      sig shouldBe "2c6818d8dd9bb442fdcc2b9dd1a93ffece8209e4bdf8b89c6e6dd1476d531479"
      verifyInstanceVerdict(instanceKey, vote, sig) shouldBe true
      verifyInstanceVerdict(instanceKey, vote, "0" * 64) shouldBe false
    }
  }

  "A2AFramework K7 policy evaluator" should {
    "match golden V-G2 and negative V-G1/V-G3/V-G4/V-G5 fixtures" in {
      val clock = mustParse("""{"instance":"inst-cpp-1-0001","lamport":200,"step":3}""")
      val pol = mustParse(
        """{
          |  "policyVersion": "re-a2a-policy-v0.1",
          |  "default": { "disposition": "deny", "reason": "no-rule" },
          |  "rules": [
          |    {
          |      "id": "allow-reply-from-langstack",
          |      "hook": "steps/userMessage",
          |      "when": {
          |        "all": [
          |          { "field": "caller.service", "op": "eq", "value": "localLangChainStack" },
          |          { "field": "extension.dispatch.skill", "op": "in", "value": ["re.reply"] }
          |        ]
          |      },
          |      "then": { "disposition": "allow", "reason": "langstack-reply" }
          |    },
          |    {
          |      "id": "ask-high-risk-trigger",
          |      "hook": "steps/agentTrigger",
          |      "when": { "field": "target.tier", "op": "eq", "value": "privileged" },
          |      "then": { "disposition": "ask", "reason": "requires-distinct-approver" }
          |    },
          |    {
          |      "id": "allow-commit",
          |      "hook": "steps/memoryStore",
          |      "when": { "field": "caller.service", "op": "eq", "value": "localLangChainStack" },
          |      "then": { "disposition": "allow", "reason": "commit-ok" }
          |    }
          |  ]
          |}""".stripMargin
      )
      validatePolicy(pol) shouldBe empty
      policyDigest(pol) shouldBe "cb61a963c6ded526ee784279f6f574760425049326c8a5331d8e4cada93861f3"

      val c1 = evaluatePolicy(Some(pol), "steps/userMessage",
        mustParse("""{"request":{"requestId":"req-1","sessionId":"disp-42"},"caller":{"service":"localLangChainStack"},"extension":{"dispatch":{"skill":"re.reply"}}}"""),
        clock = Some(clock))
      c1.decision.hcursor.get[String]("disposition").toOption shouldBe Some("allow")
      c1.decision.hcursor.get[String]("reason").toOption shouldBe Some("langstack-reply")

      val c2 = evaluatePolicy(Some(pol), "steps/agentTrigger",
        mustParse("""{"request":{"requestId":"req-2","sessionId":"disp-42"},"target":{"tier":"privileged"}}"""),
        clock = Some(clock))
      c2.decision.hcursor.get[String]("disposition").toOption shouldBe Some("ask")

      val c3 = evaluatePolicy(Some(pol), "steps/userMessage",
        mustParse("""{"request":{"requestId":"req-3","sessionId":"disp-42"},"caller":{"service":"unknownExternal"}}"""),
        clock = Some(clock))
      c3.decision.hcursor.get[String]("disposition").toOption shouldBe Some("deny")

      val c4 = evaluatePolicy(Some(pol), "steps/memoryStore",
        mustParse("""{"request":{"requestId":"req-4","sessionId":"disp-42"},"caller":{"service":"localLangChainStack"},"values":{"risk":0.75}}"""),
        clock = Some(clock))
      c4.decision.hcursor.get[String]("disposition").toOption shouldBe Some("allow")
      c4.effectivePayload.hcursor.downField("values").get[Double]("risk").toOption shouldBe Some(0.75)

      evaluatePolicy(None, "steps/userMessage", Json.obj()).decision.hcursor.get[String]("reason").toOption shouldBe
        Some("missing_policy_fail_closed")

      val badMod = mustParse(
        """{
          |  "policyVersion": "re-a2a-policy-v0.1",
          |  "default": { "disposition": "deny", "reason": "no-rule" },
          |  "rules": [
          |    {
          |      "id": "bad-modify-commit",
          |      "hook": "steps/memoryStore",
          |      "when": { "field": "caller.service", "op": "eq", "value": "localLangChainStack" },
          |      "then": { "disposition": "modify", "redact": ["prompt.text"] }
          |    },
          |    {
          |      "id": "bad-modify-immutable",
          |      "hook": "steps/userMessage",
          |      "when": { "field": "caller.service", "op": "eq", "value": "localLangChainStack" },
          |      "then": { "disposition": "modify", "redact": ["values.risk"] }
          |    }
          |  ]
          |}""".stripMargin
      )
      validatePolicy(badMod) should not be empty
      evaluatePolicy(Some(badMod), "steps/memoryStore",
        mustParse("""{"request":{"requestId":"m1","sessionId":"s2"},"caller":{"service":"localLangChainStack"}}"""))
        .decision.hcursor.get[String]("reason").toOption shouldBe Some("modify_unsupported")
      evaluatePolicy(Some(badMod), "steps/userMessage",
        mustParse("""{"request":{"requestId":"m2","sessionId":"s2"},"caller":{"service":"localLangChainStack"}}"""))
        .decision.hcursor.get[String]("reason").toOption shouldBe Some("modify_immutable_field_refused")

      val badSla = mustParse(
        """{"policyVersion":"re-a2a-policy-v0.1","default":{"disposition":"deny"},"rules":[{"id":"bad","hook":"steps/agentTrigger","when":{"field":"slaSeconds","op":"eq","value":60},"then":{"disposition":"allow"}}]}"""
      )
      validatePolicy(badSla) should not be empty

      val rc = new ReplayCache
      val rPol = mustParse(
        """{"policyVersion":"re-a2a-policy-v0.1","default":{"disposition":"deny","reason":"no-rule"},"rules":[{"id":"ok","hook":"steps/userMessage","when":{"field":"caller.service","op":"eq","value":"localLangChainStack"},"then":{"disposition":"allow","reason":"ok"}}]}"""
      )
      val p1 = mustParse("""{"request":{"requestId":"r1","sessionId":"sr","nonce":"n1","timestampMs":1765056000000},"caller":{"service":"localLangChainStack"}}""")
      val pSkew = mustParse("""{"request":{"requestId":"r2","sessionId":"sr","nonce":"n2","timestampMs":1765055000000},"caller":{"service":"localLangChainStack"}}""")
      evaluatePolicy(Some(rPol), "steps/userMessage", p1, replayCache = Some(rc), nowMs = Some(1765056000000L))
        .decision.hcursor.get[String]("disposition").toOption shouldBe Some("allow")
      evaluatePolicy(Some(rPol), "steps/userMessage", p1, replayCache = Some(rc), nowMs = Some(1765056000000L))
        .decision.hcursor.get[String]("reason").toOption shouldBe Some("replay_detected")
      evaluatePolicy(Some(rPol), "steps/userMessage", pSkew, replayCache = Some(rc), nowMs = Some(1765056000000L))
        .decision.hcursor.get[String]("reason").toOption shouldBe Some("clock_skew")
    }
  }

  "PerceptionRoutes K2 A2A endpoints" should {
    "serve agent card, status, JSON-RPC /a2a, asks guard, and parked/unparked dispatch statuses" in {
      val tmpDir = Files.createTempDirectory("scala-pe-a2a-spec")
      val engine = new PerceptionEngine(64)
      val store  = new SourceStore(tmpDir.toString)
      val probe  = TestProbe()
      val peRoutes = new PerceptionRoutes(
        engine           = engine,
        store            = store,
        broadcastActor   = probe.ref,
        realityEngineUrl = "https://127.0.0.1:5001",
        auditCfg         = AuditConfig(enabled = false, level = 0, service = "perception-engine"),
      )

      Get("/.well-known/agent-card.json") ~> peRoutes.routes ~> check {
        status shouldBe StatusCodes.OK
        val card = responseAs[Json]
        card.hcursor.get[String]("version").toOption shouldBe Some("1.0.1")
        val exts = card.hcursor.downField("capabilities").downField("extensions").as[Vector[Json]].getOrElse(Vector.empty)
        exts.exists(e =>
          e.hcursor.get[String]("uri").toOption.contains(ExtensionUri) &&
          e.hcursor.get[Boolean]("required").toOption.contains(true)
        ) shouldBe true
      }

      Get("/api/integrations/a2a/status") ~> peRoutes.routes ~> check {
        status shouldBe StatusCodes.OK
        val st = responseAs[Json]
        st.hcursor.get[String]("reA2aVersion").toOption shouldBe Some("re-a2a-v0.1")
        st.hcursor.get[String]("acsVersion").toOption shouldBe Some("0.1.5")
        st.hcursor.get[Boolean]("enabled").toOption shouldBe Some(true)
      }

      Get("/api/integrations/a2a/asks") ~> peRoutes.routes ~> check {
        status shouldBe StatusCodes.OK
        responseAs[Json].hcursor.downField("asks").as[Vector[Json]].isRight shouldBe true
      }

      val verHdr = RawHeader("A2A-Version", "1.0")
      val extHdr = RawHeader("A2A-Extensions", ExtensionUri)
      val askBody = Json.obj(
        "jsonrpc" -> "2.0".asJson,
        "id"      -> "rpc-ask".asJson,
        "method"  -> "message/send".asJson,
        "params"  -> Json.obj(
          "message" -> Json.obj(
            "messageId" -> "m-ask-1".asJson,
            "contextId" -> "sess-ask".asJson,
            "metadata"  -> Json.obj(
              ExtensionUri -> Json.obj(
                "dispatch" -> Json.obj(
                  "dispatchId"       -> "d-ask-1".asJson,
                  "preparer"         -> "prep-1".asJson,
                  "requiresApproval" -> true.asJson,
                ),
                "context" -> Json.obj("scope" -> "frame".asJson, "contextId" -> "sess-ask".asJson),
              )
            ),
          )
        ),
      )

      var askId = ""
      Post("/a2a", askBody).withHeaders(verHdr, extHdr) ~> peRoutes.routes ~> check {
        status shouldBe StatusCodes.OK
        val doc = responseAs[Json]
        askId = doc.hcursor.downField("result").get[String]("askId").getOrElse("")
        askId should not be empty
        doc.hcursor.downField("result").downField("task").downField("status").get[String]("state").toOption shouldBe
          Some("TASK_STATE_INPUT_REQUIRED")
      }

      // Self-approval returns 403
      Post(s"/api/integrations/a2a/asks/$askId", Json.obj("decision" -> "approve".asJson, "approver" -> "prep-1".asJson)) ~> peRoutes.routes ~> check {
        status shouldBe StatusCodes.Forbidden
      }

      // Distinct approver succeeds 200
      Post(s"/api/integrations/a2a/asks/$askId", Json.obj("decision" -> "approve".asJson, "approver" -> "rev-2".asJson)) ~> peRoutes.routes ~> check {
        status shouldBe StatusCodes.OK
        responseAs[Json].hcursor.downField("ask").get[String]("status").toOption shouldBe Some("approved")
      }

      // PATCH dispatch record supports parked and unparked statuses
      val baseRec = mustParse("""{"id":"d1","status":"recorded","attempts":0}""")
      val parked = PerceptionRoutes.patchDispatchRecord(baseRec, mustParse("""{"status":"parked"}"""), 10L)
      parked.hcursor.get[String]("status").toOption shouldBe Some("parked")
      val unparked = PerceptionRoutes.patchDispatchRecord(parked, mustParse("""{"status":"unparked"}"""), 11L)
      unparked.hcursor.get[String]("status").toOption shouldBe Some("unparked")
    }
  }

  "A2AService K4-K6 and K9-K11 remainder" should {
    "resolve directory agents, dispatch with K7/K11 checks, validate K5 frame+commit gate, wrap MCP calls, and expose telemetry/AgBOM" in {
      val tmpDirFile = Files.createTempFile("scala-a2a-dir", ".json")
      Files.writeString(
        tmpDirFile,
        """{"a2a":{"agents":{"localLangChainStack":{"url":"https://127.0.0.1:8090","mtls":true}}}}""",
      )
      val svc = new A2AService(
        instanceUuid = "inst-scala-k4-0001",
        listenPort = 5700,
        env = Map("RE_A2A_DIRECTORY_PATH" -> tmpDirFile.toString),
      )

      try {
        svc.resolveAgent("localLangChainStack").flatMap(_.hcursor.get[String]("url").toOption) shouldBe
          Some("https://127.0.0.1:8090")
        svc.resolveAgent("missing-agent") shouldBe None
      } finally {
        Files.deleteIfExists(tmpDirFile)
      }

      var seenUrl = ""
      var seenMsgId = ""
      val events = scala.collection.mutable.ArrayBuffer.empty[(String, String)]
      val dOk = svc.dispatchA2a(
        Json.obj("dispatchId" -> "disp-k4-1".asJson, "agentId" -> "localLangChainStack".asJson, "skill" -> "ifrs-steward".asJson),
        onDispatchStatus = (d, s) => events += ((d, s)),
        transportOpt = Some { (url, _, rpc) =>
          seenUrl = url
          seenMsgId = rpc.hcursor.downField("params").downField("message").get[String]("messageId").getOrElse("")
          Json.obj(
            "jsonrpc" -> "2.0".asJson,
            "id"      -> rpc.hcursor.downField("id").focus.getOrElse(Json.Null),
            "result"  -> Json.obj("task" -> Json.obj("id" -> "remote-scala-1".asJson, "status" -> Json.obj("state" -> "TASK_STATE_COMPLETED".asJson))),
          )
        },
      )
      dOk.hcursor.get[String]("status").toOption shouldBe Some("delivered")
      seenUrl shouldBe "https://127.0.0.1:8090"
      seenMsgId shouldBe "re:inst-scala-k4-0001:disp-k4-1:1"
      events.lastOption shouldBe Some(("disp-k4-1", "delivered"))

      val dAsk = svc.dispatchA2a(
        Json.obj("dispatchId" -> "disp-k4-ask".asJson, "agentId" -> "localLangChainStack".asJson, "requiresApproval" -> true.asJson),
      )
      dAsk.hcursor.get[String]("status").toOption shouldBe Some("parked")

      val tlsSvc = new A2AService("inst-scala-tls", 5701, Map("RE_TLS" -> "on"))
      val tlsFail = tlsSvc.dispatchA2a(
        Json.obj("dispatchId" -> "disp-tls-fail".asJson, "targetUrl" -> "http://a2a-negative.invalid:8090".asJson), // insecure-transport: negative-test
      )
      tlsFail.hcursor.get[String]("status").toOption shouldBe Some("failed")
      tlsFail.hcursor.get[String]("error").getOrElse("") should include("tls_profile_violation")

      val hdrs = Map("a2a-version" -> "1.0", "a2a-extensions" -> ExtensionUri)
      val badFrame = Json.obj(
        "jsonrpc" -> "2.0".asJson,
        "id"      -> "k5-bad".asJson,
        "method"  -> "SendMessage".asJson,
        "params"  -> Json.obj(
          "message" -> Json.obj(
            "messageId" -> "m-k5-bad".asJson,
            "metadata"  -> Json.obj(
              ExtensionUri -> Json.obj(
                "profile" -> Json.arr("frame".asJson),
                "frame"   -> Json.obj("assetId" -> "a1".asJson),
              )
            ),
          )
        ),
      )
      val (badCode, _) = svc.handleRpc(hdrs, badFrame)
      badCode shouldBe 400

      var commits = 0
      val goodCommit = Json.obj(
        "jsonrpc" -> "2.0".asJson,
        "id"      -> "k5-good".asJson,
        "method"  -> "SendMessage".asJson,
        "params"  -> Json.obj(
          "message" -> Json.obj(
            "messageId" -> "m-k5-good".asJson,
            "contextId" -> "sess-k5".asJson,
            "parts"     -> Json.arr(Json.obj("data" -> Json.obj("values" -> Json.obj("risk" -> 0.25.asJson)))),
            "metadata"  -> Json.obj(
              ExtensionUri -> Json.obj(
                "profile"  -> Json.arr("dispatch".asJson, "frame".asJson),
                "dispatch" -> Json.obj("dispatchId" -> "d-k5-good".asJson),
                "frame"    -> Json.obj("assetId" -> "asset-k5".asJson, "continuation" -> Json.obj("continuationId" -> "k1".asJson, "generation" -> 1.asJson)),
              )
            ),
          )
        ),
      )
      val (goodCode, _) = svc.handleRpc(hdrs, goodCommit, onCommitIngress = (_, _) => commits += 1)
      goodCode shouldBe 200
      commits shouldBe 1

      val mcpRes = svc.wrapMcpCall(
        "sess-mcp",
        "resources/read",
        Json.obj("uri" -> "https://pod.test/a.ttl".asJson),
        executorOpt = Some((m, _) => Json.obj("method" -> m.asJson, "ok" -> true.asJson)),
      )
      mcpRes.hcursor.get[Boolean]("allowed").toOption shouldBe Some(true)
      mcpRes.hcursor.get[String]("hook").toOption shouldBe Some("protocols/MCP/resources/read")

      val st = svc.statusJson()
      st.hcursor.downField("telemetry").get[Long]("dispatchesTotal").getOrElse(0L) should be >= 2L
      st.hcursor.downField("telemetry").get[Long]("mcpCallsTotal").getOrElse(0L) should be >= 1L
      st.hcursor.downField("agbom").get[Boolean]("mcpWrapped").toOption shouldBe Some(true)
    }

    // RealityEngine_CI#1229, A2A 7.3 (golden vector V-G7): the five pre-send
    // hooks are decided in order; deny/ask/defer stop the dispatch at that hook
    // and no later hook is decided; modify carries its redaction to later hooks.
    "decide the five egress pre-send hooks in order (#1229)" in {
      def rule(disp: String, hook: String, extra: (String, Json)*): Json = {
        val short = hook.stripPrefix("steps/")
        Json.obj(
          "id"   -> s"$disp-$short".asJson,
          "hook" -> hook.asJson,
          "when" -> Json.obj("field" -> "extension.dispatch.skill".asJson, "op" -> "eq".asJson, "value" -> s"$disp@$short".asJson),
          "then" -> Json.fromFields(Seq("disposition" -> disp.asJson, "reason" -> s"$disp-at-$short".asJson) ++ extra),
        )
      }
      val hooks = A2AFramework.EgressPreSendHooks
      val rules = hooks.map(h => rule("deny", h)) ++ List(
        rule("ask", "steps/agentTrigger"),
        rule("defer", "steps/turnStart", "deferMs" -> 5000.asJson),
        rule("modify", "steps/userMessage", "redact" -> Json.arr("prompt.text".asJson)),
        Json.obj(
          "id"   -> "deny-redacted-prompt".asJson,
          "hook" -> "steps/toolCallRequest".asJson,
          "when" -> Json.obj("field" -> "prompt.text".asJson, "op" -> "eq".asJson, "value" -> "[REDACTED]".asJson),
          "then" -> Json.obj("disposition" -> "deny".asJson, "reason" -> "saw-redacted-prompt".asJson),
        ),
      )
      val policy = Json.obj(
        "policyVersion" -> "re-a2a-policy-v0.1".asJson,
        "default"       -> Json.obj("disposition" -> "allow".asJson, "reason" -> "default-allow".asJson),
        "rules"         -> Json.fromValues(rules),
      )
      policyDigest(policy) shouldBe "f9e51d27c0d3859f2049a94da3c1d4bdbbb7f0ea4aee2f96ba42e00f73146bb6"
      val svc = new A2AService("inst-scala-1229", 5700, Map.empty)
      svc.setPolicy(policy)
      def allows: Long = svc.statusJson().hcursor.downField("telemetry").get[Long]("decisionsAllow").getOrElse(-1L)
      var n = 0
      def dispatch(skill: String): Json = {
        n += 1
        svc.dispatchA2a(
          Json.obj("dispatchId" -> s"disp-1229-$n".asJson, "targetUrl" -> "https://agent.localhost/a2a".asJson,
            "agentId" -> "agent-1".asJson, "skill" -> skill.asJson),
          transportOpt = Some { (_, _, rpc) =>
            Json.obj("jsonrpc" -> "2.0".asJson, "id" -> rpc.hcursor.downField("id").focus.getOrElse(Json.Null),
              "result" -> Json.obj("task" -> Json.obj("id" -> "t".asJson, "status" -> Json.obj("state" -> "TASK_STATE_COMPLETED".asJson))))
          },
        )
      }
      def str(j: Json, k: String): Option[String] = j.hcursor.get[String](k).toOption

      var before = allows
      str(dispatch("respond"), "status") shouldBe Some("delivered")
      (allows - before) shouldBe 6L
      hooks.zipWithIndex.foreach { case (h, i) =>
        val short = h.stripPrefix("steps/")
        before = allows
        val out = dispatch(s"deny@$short")
        str(out, "status") shouldBe Some("failed")
        str(out, "error") shouldBe Some(s"acs:deny:$h:deny-at-$short")
        (allows - before) shouldBe i.toLong
      }
      before = allows
      val asked = dispatch("ask@agentTrigger")
      str(asked, "status") shouldBe Some("parked")
      val askId = str(asked, "askId").get
      val pending = svc.listAsks(Some("pending")).hcursor.downField("asks").focus.flatMap(_.asArray).getOrElse(Vector.empty)
      pending.find(a => str(a, "askId").contains(askId)).flatMap(str(_, "hook")) shouldBe Some("steps/agentTrigger")
      (allows - before) shouldBe 1L
      before = allows
      val deferred = dispatch("defer@turnStart")
      str(deferred, "status") shouldBe Some("parked")
      deferred.hcursor.downField("decision").get[String]("hook").toOption shouldBe Some("steps/turnStart")
      (allows - before) shouldBe 3L
      str(dispatch("modify@userMessage"), "error") shouldBe Some("acs:deny:steps/toolCallRequest:saw-redacted-prompt")
      // 7.4: the message, the reply mapping, toolCallResult and the result object.
      Seq(
        ("TASK_STATE_COMPLETED", "delivered", None),
        ("TASK_STATE_INPUT_REQUIRED", "parked", None),
        ("TASK_STATE_CANCELED", "failed", Some("a2a:canceled")),
        ("TASK_STATE_REJECTED", "failed", Some("a2a:rejected")),
        ("TASK_STATE_WORKING", "failed", Some("a2a:failed:TASK_STATE_WORKING")),
      ).foreach { case (state, status, error) =>
        var sent = Json.Null
        val out = svc.dispatchA2a(
          Json.obj("dispatchId" -> s"disp-1229-$state".asJson, "targetUrl" -> "https://agent.localhost/a2a".asJson),
          transportOpt = Some { (_, _, rpc) =>
            sent = rpc
            Json.obj("jsonrpc" -> "2.0".asJson, "id" -> rpc.hcursor.downField("id").focus.getOrElse(Json.Null),
              "result" -> Json.obj("task" -> Json.obj("id" -> s"t-$state".asJson, "status" -> Json.obj("state" -> state.asJson))))
          },
        )
        str(out, "status") shouldBe Some(status)
        str(out, "error") shouldBe error
        str(out, "taskId") shouldBe Some(s"t-$state")
        out.hcursor.downField("providerReceipt").get[String]("externalRunId").toOption shouldBe Some(s"t-$state")
        out.hcursor.downField("providerReceipt").downField("chainHash").focus shouldBe out.hcursor.downField("chainHash").focus
        str(sent, "method") shouldBe Some("SendMessage")
        val m = sent.hcursor.downField("params").downField("message")
        m.get[String]("role").toOption shouldBe Some("ROLE_USER")
        m.downField("parts").downArray.get[String]("text").toOption shouldBe Some("Execute RealityEngine step")
      }
      str(svc.dispatchA2a(Json.obj("targetUrl" -> "https://agent.localhost/a2a".asJson)), "error") shouldBe Some("dispatchId is required")
      str(svc.dispatchA2a(Json.obj("dispatchId" -> "d-x".asJson, "agentId" -> "nobody".asJson)), "error") shouldBe Some("agent_directory_unresolved")
      A2AFramework.tlsRefusal("http://a.invalid", reTlsOn = true, laneOk = true) shouldBe // insecure-transport: negative-test
        Some("tls_profile_violation: RE_TLS=on refuses plaintext target URL")
      A2AFramework.tlsRefusal("https://a.invalid", reTlsOn = true, laneOk = false) shouldBe
        Some("tls_profile_violation: RE_TLS=on requires RE_TLS_CA, RE_TLS_CERT, and RE_TLS_KEY")
      svc.setPolicy(mustParse("""{"policyVersion":"re-a2a-policy-v0.1","default":{"disposition":"allow","reason":"default-allow"},"rules":[{"id":"deny-result","hook":"steps/toolCallResult","when":{"field":"ledgerStatus","op":"eq","value":"delivered"},"then":{"disposition":"deny","reason":"no-results"}}]}"""))
      val denied = svc.dispatchA2a(
        Json.obj("dispatchId" -> "d-deny-result".asJson, "targetUrl" -> "https://agent.localhost/a2a".asJson),
        transportOpt = Some { (_, _, rpc) =>
          Json.obj("jsonrpc" -> "2.0".asJson, "id" -> rpc.hcursor.downField("id").focus.getOrElse(Json.Null),
            "result" -> Json.obj("task" -> Json.obj("id" -> "t".asJson, "status" -> Json.obj("state" -> "TASK_STATE_COMPLETED".asJson))))
        },
      )
      str(denied, "status") shouldBe Some("failed")
      str(denied, "error") shouldBe Some("acs:deny:steps/toolCallResult")
    }

    // RealityEngine_CI#1226 (owner ruling 2026-12-29): the default policy is
    // A2A_FRAMEWORK_SPEC 7.2's document (golden vector V-G6), and both status
    // routes have exactly SURFACE_SPEC's shapes.
    "run the A2A_FRAMEWORK_SPEC 7.2 default policy (#1226)" in {
      val default = A2AFramework.defaultPolicy()
      policyDigest(default) shouldBe "f01637e5cc69704e65bab224499794708f55abb727ef1cdb955190055963d348"
      val clock = Json.obj("instance" -> "inst-cpp-1-0001".asJson, "lamport" -> 300.asJson, "step" -> 1.asJson)
      for {
        hook <- Seq("steps/agentTrigger", "steps/userMessage", "steps/toolCallRequest", "steps/memoryStore")
        req  <- Seq(true, false)
      } {
        val payload = Json.obj(
          "request"   -> Json.obj("requestId" -> "req-default".asJson, "sessionId" -> "disp-default".asJson),
          "caller"    -> Json.obj("service" -> "localLangChainStack".asJson),
          "extension" -> Json.obj("dispatch" -> Json.obj("dispatchId" -> "disp-default".asJson, "requiresApproval" -> req.asJson)),
        )
        val want = if (req && hook != "steps/memoryStore") "ask" else "allow"
        withClue(s"$hook requiresApproval=$req: ") {
          evaluatePolicy(Some(default), hook, payload, clock = Some(clock)).decision
            .hcursor.get[String]("disposition").toOption shouldBe Some(want)
        }
      }
    }

    "serve the SURFACE_SPEC a2a/status and integrations/status shapes (#1226)" in {
      def keys(j: Json): String = j.asObject.map(_.keys.toVector.sorted.mkString(",")).getOrElse("")
      val svc = new A2AService("inst-scala-status-1226", 5700, Map.empty)
      val st  = svc.statusJson()
      keys(st) shouldBe "a2aVersion,acsVersion,agbom,directory,enabled,instanceUuid,openSessions,participation,policyDigest,reA2aVersion,telemetry"
      keys(st.hcursor.downField("agbom").focus.get) shouldBe
        "a2aVersion,acsVersion,boundaryTlsProfile,directoryAgents,mcpWrapped,policyDigest,reA2aVersion,tlsProfile"
      keys(st.hcursor.downField("telemetry").focus.get) shouldBe
        "commitsAllowed,commitsDenied,decisionsAllow,decisionsAsk,decisionsDeny,dispatchesDelivered,dispatchesFailed,dispatchesParked,dispatchesTotal,ingressCommitted,ingressTotal,mcpCallsTotal"
      val missing = Files.createTempDirectory("scala-pe-1226").resolve("absent.json").toString
      val bad = new A2AService("inst-scala-status-1226b", 5700, Map("RE_A2A_POLICY_PATH" -> missing)).statusJson()
      bad.hcursor.get[String]("policyError").isRight shouldBe true

      val tmpDir = Files.createTempDirectory("scala-pe-1226-routes")
      val peRoutes = new PerceptionRoutes(
        engine           = new PerceptionEngine(64),
        store            = new SourceStore(tmpDir.toString),
        broadcastActor   = TestProbe().ref,
        realityEngineUrl = "https://127.0.0.1:5001",
        auditCfg         = AuditConfig(enabled = false, level = 0, service = "perception-engine"),
      )
      Get("/api/integrations/status") ~> peRoutes.routes ~> check {
        status shouldBe StatusCodes.OK
        val body = responseAs[Json]
        keys(body) shouldBe "acp,carekit,completionEndpoint,error,healthkit,integrationCount,integrations,loaded,ollama,openai,path,sourceMappingCount,sourceMappings"
        val mappings = body.hcursor.downField("sourceMappings").as[Vector[Json]].getOrElse(Vector.empty)
        body.hcursor.get[Int]("sourceMappingCount").toOption shouldBe Some(mappings.size)
        val ids = mappings.flatMap(_.hcursor.get[String]("id").toOption)
        ids shouldBe ids.sorted
        mappings.headOption.foreach(m => keys(m) shouldBe "id,region,sensorId,sensorIdTemplate,ttlMs")
        keys(body.hcursor.downField("healthkit").focus.get) shouldBe "bridgeId,ingestEndpoint,registryKey,statusEndpoint,tokenConfigured"
        keys(body.hcursor.downField("carekit").focus.get) shouldBe "bridgeId,defaultSourceMappingId,ingestEndpoint,statusEndpoint,tokenConfigured"
        keys(body.hcursor.downField("ollama").focus.get) shouldBe "baseUrl,completionSourceMappingId,dispatchEndpoint,model,statusEndpoint"
        keys(body.hcursor.downField("openai").focus.get) shouldBe "baseUrl,completionSourceMappingId,dispatchEndpoint,hasApiKey,model,statusEndpoint"
      }
    }

    "reject every AAUTH-17 V-X2 credential leak case and allow clean extensions (#299)" in {
      val svc = new A2AService("inst-scala-vx2", 5700, Map.empty)
      val headers = Map("a2a-version" -> "1.0", "a2a-extensions" -> ExtensionUri)
      val cases: Seq[(String, Json)] = Seq(
        "token in capabilityScope" -> Json.obj("frame" -> Json.obj("capabilityScope" -> Json.obj("token" -> "secret-bearer-leak".asJson))),
        "bearerToken" -> Json.obj("bearerToken" -> "secret-bearer-leak".asJson),
        "accessToken" -> Json.obj("frame" -> Json.obj("accessToken" -> "opaque-access-leak".asJson)),
        "signature-key" -> Json.obj("frame" -> Json.obj("signature-key" -> "sig=jwt; jwt=\"eyJhbGciOiJFZDI1NTE5In0.eyJzdWIiOiJhIn0.c2ln\"".asJson)),
        "aauthAccess" -> Json.obj("frame" -> Json.obj("capabilityScope" -> Json.obj("aauthAccess" -> "eyJhbGciOiJFZDI1NTE5In0.eyJzdWIiOiJhIn0.c2ln".asJson))),
        "signature-input" -> Json.obj("dispatch" -> Json.obj("signature-input" -> "sig=(\"@method\")".asJson)),
        "private_key" -> Json.obj("dispatch" -> Json.obj("private_key" -> "raw-key".asJson)),
        "private JWK kty+d" -> Json.obj("dispatch" -> Json.obj("jwk" -> Json.obj("kty" -> "OKP".asJson, "crv" -> "Ed25519".asJson, "x" -> "pub".asJson, "d" -> "priv".asJson))),
        "Authorization header" -> Json.obj("headers" -> Json.obj("Authorization" -> "Bearer leaked-header".asJson)),
        "compact JWT string" -> Json.obj("dispatch" -> Json.obj("note" -> "eyJhbGciOiJFZDI1NTE5In0.eyJzdWIiOiJhIn0.c2ln".asJson)),
        "Bearer string" -> Json.obj("dispatch" -> Json.obj("note" -> "Bearer leaked-value".asJson)),
        "sig=jwt; string" -> Json.obj("dispatch" -> Json.obj("note" -> "sig=jwt; jwt=\"abc\"".asJson)),
        "ASCII uppercase TOKEN" -> Json.obj("dispatch" -> Json.obj("TOKEN" -> "secret".asJson)),
        "ASCII uppercase SIG=JWT;" -> Json.obj("dispatch" -> Json.obj("note" -> "SIG=JWT; jwt=\"abc\"".asJson)),
      )
      for ((label, ext) <- cases) {
        val rpc = Json.obj(
          "jsonrpc" -> "2.0".asJson,
          "id" -> "rpc-vx2".asJson,
          "method" -> "message/send".asJson,
          "params" -> Json.obj(
            "message" -> Json.obj(
              "messageId" -> "m-vx2".asJson,
              "contextId" -> "s-vx2".asJson,
              "metadata" -> Json.obj(ExtensionUri -> ext),
            ),
          ),
        )
        val (st, body) = svc.handleRpc(headers, rpc)
        withClue(s"V-X2 case '$label': ") {
          st shouldBe 400
          body.hcursor.downField("error").get[String]("message").toOption shouldBe Some("token_in_extension_forbidden")
        }
      }

      // CI#1270: ASCII-only case folding — non-ASCII Kelvin sign (U+212A) and
      // Turkish dotted-I (U+0130) must NOT fold into forbidden ASCII keys/snippets.
      val allowedNonAscii: Seq[(String, Json)] = Seq(
        "Kelvin sign toKen" -> Json.obj("dispatch" -> Json.obj("dispatchId" -> "d-vx2-u1".asJson, "to\u212Aen" -> "not-a-credential".asJson)),
        "Kelvin sign Kty+d" -> Json.obj("dispatch" -> Json.obj("dispatchId" -> "d-vx2-u2".asJson, "jwk" -> Json.obj("\u212Aty" -> "OKP".asJson, "d" -> "not-a-jwk".asJson))),
        "Turkish dotted-I key and string" -> Json.obj("dispatch" -> Json.obj("dispatchId" -> "d-vx2-u3".asJson, "author\u0130zation" -> "s\u0130g=jwt; note".asJson)),
      )
      for ((label, ext) <- allowedNonAscii) {
        val rpc = Json.obj(
          "jsonrpc" -> "2.0".asJson,
          "id" -> s"rpc-vx2-u-$label".asJson,
          "method" -> "message/send".asJson,
          "params" -> Json.obj(
            "message" -> Json.obj(
              "messageId" -> s"m-vx2-u-$label".asJson,
              "contextId" -> "s-vx2-u".asJson,
              "metadata" -> Json.obj(ExtensionUri -> ext),
            ),
          ),
        )
        val (st, _) = svc.handleRpc(headers, rpc)
        withClue(s"V-X2 ASCII-only folding allows '$label': ") {
          st shouldBe 200
        }
      }

      val cleanRpc = Json.obj(
        "jsonrpc" -> "2.0".asJson,
        "id" -> "rpc-vx2-clean".asJson,
        "method" -> "message/send".asJson,
        "params" -> Json.obj(
          "message" -> Json.obj(
            "messageId" -> "m-vx2-clean".asJson,
            "contextId" -> "s-vx2-clean".asJson,
            "metadata" -> Json.obj(
              ExtensionUri -> Json.obj(
                "profile" -> Json.arr("dispatch".asJson, "frame".asJson),
                "dispatch" -> Json.obj("dispatchId" -> "d-clean".asJson, "jwk" -> Json.obj("kty" -> "OKP".asJson, "crv" -> "Ed25519".asJson, "x" -> "pub".asJson)),
                "frame" -> Json.obj(
                  "assetId" -> "asset-1".asJson,
                  "continuation" -> Json.obj("continuationId" -> "k-1".asJson),
                  "generation" -> 1.asJson,
                  "echo" -> Json.obj("tag" -> "e1".asJson),
                  "capabilityScope" -> Json.obj("frameId" -> "asset-1".asJson, "scopes" -> Json.arr("pod:read".asJson)),
                ),
              ),
            ),
          ),
        ),
      )
      val (cleanSt, _) = svc.handleRpc(headers, cleanRpc)
      cleanSt shouldBe 200
    }

    "enforce AAUTH-16 foreign-instance Source and frame attribution and isolation (#300)" in {
      val ownUuid = "11111111-1111-4111-8111-111111111111"
      val foreignUuidA = "22222222-2222-4222-8222-222222222222"
      val foreignUrnA = s"urn:uuid:$foreignUuidA"
      val foreignUuidB = "33333333-3333-4333-8333-333333333333"
      val foreignUrnB = s"urn:uuid:$foreignUuidB"
      val preservedInst = "44444444-4444-4444-8444-444444444444"

      val svc = new A2AService(ownUuid, 5700, Map.empty)
      svc.setPolicy(A2AFramework.defaultPolicy)
      val pe = new com.realityengine.perception.engine.PerceptionEngine(8)

      // Seed locally owned Source "asset-shared"
      pe.addSource(com.realityengine.perception.models.SensorSourceConfig(
        id = "asset-shared",
        name = "local-asset-shared",
        region = com.realityengine.perception.models.Region(0, 1),
        active = true,
        sensorId = "asset-shared",
        lastValue = Vector(0.9),
        lastUpdated = Some(System.currentTimeMillis()),
        ttlMs = 30000L,
        origin = Some("localai"),
      ))

      def makeRpc(id: String, assetId: String, contId: String, gen: Int, frameInst: String, value: Double, reqApproval: Boolean = false): Json =
        Json.obj(
          "jsonrpc" -> "2.0".asJson,
          "id" -> id.asJson,
          "method" -> "SendMessage".asJson,
          "params" -> Json.obj(
            "message" -> Json.obj(
              "messageId" -> s"m-$id".asJson,
              "contextId" -> "sess-shared".asJson,
              "parts" -> Json.arr(Json.obj("data" -> Json.obj("values" -> Json.obj("score" -> value.asJson)))),
              "metadata" -> Json.obj(
                ExtensionUri -> Json.obj(
                  "profile" -> Json.arr("dispatch".asJson, "frame".asJson),
                  "dispatch" -> Json.obj(
                    "dispatchId" -> s"disp-$id".asJson,
                    "sensorId" -> assetId.asJson,
                    "requiresApproval" -> reqApproval.asJson,
                  ),
                  "frame" -> Json.obj(
                    "assetId" -> assetId.asJson,
                    "instanceUuid" -> frameInst.asJson,
                    "continuation" -> Json.obj("continuationId" -> contId.asJson, "generation" -> gen.asJson),
                  ),
                ),
              ),
            ),
          ),
        )

      val commitCb: (Json, Json, com.realityengine.perception.a2a.OriginAttribution) => Unit = (vals, ext, origin) => {
        pe.registerA2AIngressSource(vals, ext, origin.originInstance, origin.foreignOrigin)
      }

      // 1. Own-instance ingress
      val localHdrs = Map("a2a-version" -> "1.0", "a2a-extensions" -> ExtensionUri, "x-aauth-verified" -> "true")
      val (localSt, localRes) = svc.handleRpc(localHdrs, makeRpc("local-1", "asset-local", "k-1", 1, ownUuid, 0.75), (_, _) => (), (_, _) => (), commitCb)
      localSt shouldBe 200
      localRes.hcursor.downField("result").downField("foreignOrigin").focus shouldBe None
      val localSrc = pe.getSource("asset-local").collect { case s: com.realityengine.perception.models.SensorSourceConfig => s }
      localSrc.map(_.foreignOrigin) shouldBe Some(false)
      localSrc.flatMap(_.origin) shouldBe Some("a2a")

      // Record local frame for asset-shared:k-1 without overwriting seeded local Source
      svc.handleRpc(localHdrs, makeRpc("local-shared", "asset-shared", "k-1", 1, ownUuid, 0.9))._1 shouldBe 200

      // 2. Unverified X-AAuth-Origin-Instance ignored
      val unvHdrs = Map("a2a-version" -> "1.0", "a2a-extensions" -> ExtensionUri, "x-aauth-origin-instance" -> foreignUrnA)
      val (unvSt, unvRes) = svc.handleRpc(unvHdrs, makeRpc("unv-1", "asset-unv", "k-unv", 1, ownUuid, 0.5), (_, _) => (), (_, _) => (), commitCb)
      unvSt shouldBe 200
      unvRes.hcursor.downField("result").downField("foreignOrigin").focus shouldBe None

      // 3. Verified self-URN treated as own-instance
      val selfHdrs = Map("a2a-version" -> "1.0", "a2a-extensions" -> ExtensionUri, "x-aauth-verified" -> "true", "x-aauth-origin-instance" -> s"urn:uuid:$ownUuid")
      val (selfSt, selfRes) = svc.handleRpc(selfHdrs, makeRpc("self-1", "asset-self", "k-self", 1, ownUuid, 0.4), (_, _) => (), (_, _) => (), commitCb)
      selfSt shouldBe 200
      selfRes.hcursor.downField("result").downField("foreignOrigin").focus shouldBe None

      // 4. Verified malformed X-AAuth-Origin-Instance refused 400
      val badHdrs = Map("a2a-version" -> "1.0", "a2a-extensions" -> ExtensionUri, "x-aauth-verified" -> "true", "x-aauth-origin-instance" -> "not-a-valid-urn")
      val (badSt, badRes) = svc.handleRpc(badHdrs, makeRpc("bad-1", "asset-bad", "k-bad", 1, ownUuid, 0.1), (_, _) => (), (_, _) => (), commitCb)
      badSt shouldBe 400
      badRes.hcursor.downField("error").get[String]("message").toOption shouldBe Some("invalid_origin_instance")

      // 5. Verified cross-instance ingress colliding with local asset-shared & k-1
      val foreignHdrsA = Map(
        "a2a-version" -> "1.0",
        "a2a-extensions" -> ExtensionUri,
        "x-aauth-verified" -> "true",
        "x-aauth-origin-instance" -> foreignUrnA,
        "x-aauth-agent-sub" -> "aauth:peer@agents.realityengine.local",
      )
      val (fStA, fResA) = svc.handleRpc(foreignHdrsA, makeRpc("foreign-a", "asset-shared", "k-1", 9, preservedInst, 0.2), (_, _) => (), (_, _) => (), commitCb)
      fStA shouldBe 200
      val resC = fResA.hcursor.downField("result")
      resC.get[Boolean]("foreignOrigin").toOption shouldBe Some(true)
      resC.get[String]("originInstance").toOption shouldBe Some(foreignUrnA)
      resC.downField("task").get[String]("originInstance").toOption shouldBe Some(foreignUrnA)
      val artFrame = resC.downField("task").downField("artifacts").downArray.downField("metadata").downField(ExtensionUri).downField("frame")
      artFrame.get[String]("instanceUuid").toOption shouldBe Some(preservedInst)
      artFrame.downField("continuation").get[Int]("generation").toOption shouldBe Some(9)

      // Local Source untouched, foreign Source isolated and attributed
      val stillLocal = pe.getSource("asset-shared").collect { case s: com.realityengine.perception.models.SensorSourceConfig => s }.get
      stillLocal.foreignOrigin shouldBe false
      stillLocal.origin shouldBe Some("localai")
      stillLocal.lastValue shouldBe Vector(0.9)

      val foreignSrcIdA = s"foreign:$foreignUuidA:asset-shared"
      val foreignSrcA = pe.getSource(foreignSrcIdA).collect { case s: com.realityengine.perception.models.SensorSourceConfig => s }.get
      foreignSrcA.foreignOrigin shouldBe true
      foreignSrcA.originInstance shouldBe Some(foreignUrnA)
      foreignSrcA.origin shouldBe Some(s"a2a.foreign.$foreignUuidA")
      foreignSrcA.lastValue shouldBe Vector(0.2)

      // Direct ownership conflict refused
      an[IllegalArgumentException] should be thrownBy {
        pe.addSource(foreignSrcA.copy(id = "asset-shared"))
      }

      // Frame isolation
      val frames = svc.inboundFramesJson()
      val localFrameRec = frames.hcursor.downField("local:asset-shared:k-1")
      val foreignFrameRec = frames.hcursor.downField(s"foreign:$foreignUrnA:asset-shared:k-1")
      localFrameRec.get[String]("ownerInstance").toOption shouldBe Some(ownUuid)
      localFrameRec.downField("frame").downField("continuation").get[Int]("generation").toOption shouldBe Some(1)
      foreignFrameRec.get[String]("ownerInstance").toOption shouldBe Some(foreignUrnA)
      foreignFrameRec.get[String]("originInstance").toOption shouldBe Some(foreignUrnA)
      foreignFrameRec.downField("frame").get[String]("instanceUuid").toOption shouldBe Some(preservedInst)

      // Foreign ask attribution: preparer is foreign URN, never own UUID
      val (askSt, askRes) = svc.handleRpc(foreignHdrsA, makeRpc("foreign-ask", "asset-ask", "k-ask", 2, preservedInst, 0.3, reqApproval = true))
      askSt shouldBe 200
      val askId = askRes.hcursor.downField("result").get[String]("askId").toOption.get
      val pending = svc.listAsks(Some("pending")).hcursor.downField("asks").as[Vector[Json]].toOption.get
      val foreignAsk = pending.find(_.hcursor.get[String]("askId").toOption.contains(askId)).get
      foreignAsk.hcursor.get[String]("preparer").toOption shouldBe Some(foreignUrnA)
      foreignAsk.hcursor.get[String]("originInstance").toOption shouldBe Some(foreignUrnA)
      foreignAsk.hcursor.get[Boolean]("foreignOrigin").toOption shouldBe Some(true)

      // Second distinct foreign instance isolated
      val foreignHdrsB = Map("a2a-version" -> "1.0", "a2a-extensions" -> ExtensionUri, "x-aauth-verified" -> "true", "x-aauth-origin-instance" -> foreignUrnB)
      val (fStB, _) = svc.handleRpc(foreignHdrsB, makeRpc("foreign-b", "asset-shared", "k-1", 12, foreignUuidB, 0.6), (_, _) => (), (_, _) => (), commitCb)
      fStB shouldBe 200
      pe.getSource(s"foreign:$foreignUuidB:asset-shared") shouldBe defined
      pe.getSource(foreignSrcIdA).collect { case s: com.realityengine.perception.models.SensorSourceConfig => s.lastValue } shouldBe Some(Vector(0.2))
    }
  }
}
