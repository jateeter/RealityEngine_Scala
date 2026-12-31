package com.realityengine.perception.api

import akka.actor.{ActorRef, ActorSystem}
import akka.http.scaladsl.model.{ContentTypes, HttpEntity, HttpResponse, StatusCode, StatusCodes}
import akka.http.scaladsl.server.Directives._
import akka.http.scaladsl.server.{Directive0, Route}
import akka.stream.Materializer
import com.realityengine.perception.{MachineCorpus, VectorAggregator}
import com.realityengine.perception.engine.{CloneComposition, OsreFold, PerceptionEngine}
import com.realityengine.perception.metrics.SemanticMetrics
import com.realityengine.perception.models._
import com.realityengine.perception.models.PerceptionJsonCodecs._
import com.realityengine.perception.store.SourceStore
import de.heikoseeberger.akkahttpcirce.FailFastCirceSupport._
import akka.http.scaladsl.marshalling.{Marshaller, ToEntityMarshaller}
import akka.http.scaladsl.model.MediaTypes
import io.circe.Encoder
import io.circe.Json
import io.circe.Printer
import io.circe.syntax._
import sttp.client3._

import akka.http.scaladsl.model.sse.ServerSentEvent
import akka.http.scaladsl.marshalling.sse.EventStreamMarshalling._
import akka.stream.scaladsl.{BroadcastHub, Keep, Source}
import akka.stream.OverflowStrategy
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration._
import scala.util.{Failure, Success, Try}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import com.realityengine.perception.logging.{AuditConfig, AuditLogger}
import com.realityengine.perception.a2a.A2AService
import com.realityengine.perception.triggers.TriggerDispatcher
import com.realityengine.perception.healthkit.HealthKitScope

class PerceptionRoutes(
  engine: PerceptionEngine,
  store: SourceStore,
  broadcastActor: ActorRef,
  realityEngineUrl: String,
  auditCfg: AuditConfig,
  // PE_SOURCE_ACTIVATE_ON_LOAD, threaded through so the runtime bootstrap route
  // seeds sources the same way startup does. Without it the setting was honoured
  // on boot and ignored by POST /api/sources/bootstrap-from-machines, so a
  // machine added to the running corpus got an inactive source here and an
  // active one on C++ and LSP — the same corpus presenting different stimulus
  // per runtime (RealityEngine_CI corpus parity sweep, 2026-08-19).
  activateOnLoad: Boolean = false,
  // The integrations configuration file, else INTEGRATIONS_CONFIG, else
  // config/integrations.json; and the outbound HTTP backend, else the lane's.
  // Both default to what a running PE uses; a test names its own (#916).
  integrationsConfig: Option[String] = None,
  outboundBackend: Option[SttpBackend[Identity, Any]] = None,
)(implicit system: ActorSystem, mat: Materializer, ec: ExecutionContext) {

  private val integrationsConfigPath =
    integrationsConfig.getOrElse(sys.env.getOrElse("INTEGRATIONS_CONFIG", "config/integrations.json"))

  // Blocking sttp backend runs on calling thread (routes are already on a
  // dedicated blocking dispatcher when needed — see doPush).

  // Canonical JSON key order: sorted.
  //
  // C++ emits every object key-sorted because its Json::Object is a
  // std::map; Scala and LSP preserved insertion order, and their two
  // insertion orders differed from each other. Three key orderings for the
  // same object meant nothing could ever be byte-identical
  // (RealityEngine_CI#91).
  //
  // Sorting is the rule all runtimes can honour without declaring a field
  // order for every object type. FailFastCirceSupport's marshaller takes the
  // Printer implicitly, so this covers every `complete(json)` response.
  implicit val canonicalJsonPrinter: Printer = Printer.noSpaces.copy(sortKeys = true)

  // Canonical number rendering, applied to the whole document on the way out.
  // Named `marshaller` deliberately: that is the name FailFastCirceSupport
  // exports, so this local definition shadows it rather than competing with it
  // as an equally-specific implicit (which resolves to neither).
  implicit def marshaller[A](implicit encoder: Encoder[A]): ToEntityMarshaller[A] =
    Marshaller.StringMarshaller.wrap(MediaTypes.`application/json`)(value =>
      canonicalJsonPrinter.print(CanonicalJson.canonicalizeNumbers(encoder(value))))

  // BaseCirceSupport also exports a Json-specific `jsonMarshaller`, which is
  // more specific than the generic one above and would otherwise win for every
  // `complete(Json.obj(...))` -- that is how /api/sources kept emitting
  // "[[0.0,1.0]]" while /api/state, completed with a case class, did not.
  implicit def jsonMarshaller(implicit printer: Printer): ToEntityMarshaller[Json] =
    Marshaller.StringMarshaller.wrap(MediaTypes.`application/json`)(json =>
      printer.print(CanonicalJson.canonicalizeNumbers(json)))

  // Lane TLS (#210): an https call to an internal peer uses the lane CA and
  // this instance's certificate; nothing changes with the lane off.
  // Every outbound call to an internal peer carries the participant clock (#600).
  private val sttpBackend = com.realityengine.perception.clock.ParticipantClock.backend(
    outboundBackend.getOrElse(HttpURLConnectionBackend(customizeConnection = com.realityengine.tls.LaneTls.customizeConnection)),
    com.realityengine.tls.LaneTls.isInternalHost)

  // The frame starter (SURFACE_SPEC "Frame starter", #972); its role at boot
  // from PE_FRAME_STARTER / PE_FRAME_ORACLE, off unless configured.
  private val frameStarter = new FrameStarter(realityEngineUrl, sttpBackend)
  sys.env.get("PE_FRAME_SELECT").filter(_.nonEmpty).foreach { sel =>
    io.circe.parser.parse(sel).toOption.flatMap(frameStarter.parseSelect) match {
      case Some(v) => frameStarter.setSelect(v)
      case None    => System.err.println("frame starter: PE_FRAME_SELECT refused: an array of {machine, sequence?} is required")
    }
  }
  sys.env.get("PE_FRAME_STARTER").filter(_.nonEmpty).foreach { role =>
    frameStarter.set(Some(Json.fromString(role)), sys.env.get("PE_FRAME_ORACLE").filter(_.nonEmpty).map(Json.fromString))
      .foreach { case (_, why) => System.err.println(s"frame starter: PE_FRAME_STARTER=$role refused: $why") }
  }

  // K2 / K7 / K8 A2A Framework service (RealityEngine_CI re-a2a-v0.1, #256, #237).
  private val a2aListenPort: Int =
    sys.env.get("PERCEPTION_ENGINE_PORT").orElse(sys.env.get("PORT")).flatMap(_.toIntOption).getOrElse(5000)
  val a2aService: A2AService = new A2AService(
    com.realityengine.perception.clock.ParticipantClock.clock.instance,
    a2aListenPort,
  )

  private def updateDispatchStatus(dispatchId: String, status: String): Unit = {
    val now = System.currentTimeMillis()
    val patchBody = Json.obj("status" -> status.asJson)
    val updated = dispatchLedger.updateAndGet(_.map { r =>
      if (r.hcursor.get[String]("id").toOption.contains(dispatchId))
        PerceptionRoutes.patchDispatchRecord(r, patchBody, now)
      else r
    })
    updated.find(_.hcursor.get[String]("id").toOption.contains(dispatchId)).foreach { r =>
      broadcast(Json.obj(
        "type"       -> "dispatch.record.updated".asJson,
        "dispatchId" -> dispatchId.asJson,
        "status"     -> r.hcursor.downField("status").focus.getOrElse(Json.Null),
        "target"     -> r.hcursor.downField("target").focus.getOrElse(Json.Null),
        "attempts"   -> r.hcursor.downField("attempts").focus.getOrElse(Json.fromInt(0)),
        "timestamp"  -> now.asJson,
      ))
    }
  }

  private def completeA2a(status: Int, body: Json): Route = {
    val sc = status match {
      case 200 => StatusCodes.OK
      case 400 => StatusCodes.BadRequest
      case 403 => StatusCodes.Forbidden
      case 404 => StatusCodes.NotFound
      case 409 => StatusCodes.Conflict
      case 503 => StatusCodes.ServiceUnavailable
      case _   => StatusCodes.InternalServerError
    }
    complete(sc -> body)
  }

  // RC-5: thread-safe timer and state refs
  // Machine facts the PE resolves the merge mapping against — provenance and
  // the governance contract.  Populated from the same machine list that seeds
  // sources, so whoever seeds also arms the merge batch.
  private val machineCorpus = new AtomicReference[MachineCorpus](MachineCorpus.empty)

  def setMachineCorpus(corpus: MachineCorpus): Unit = machineCorpus.set(corpus)

  private val autoTimer    = new AtomicReference[Option[akka.actor.Cancellable]](None)
  @volatile private var autoIntervalMs: Long = 1000L
  private val lastPush     = new AtomicReference[Json](Json.Null)
  // A-1: prevents push cycles from stacking when doPush takes longer than the interval
  private val pushInFlight = new AtomicBoolean(false)

  // In-memory dispatch ledger (ring buffer, capped at dispatchLedgerLimit entries).
  // A diagnostic window, not an audit trail (INTEGRATION_ROADMAP.md §6 Q2):
  // default 256 in every runtime. It was 100 here and in LSP, 256 in C++, so one
  // run left different ledger histories on different engines.
  private val dispatchLedgerLimit = sys.env.get("TRIGGER_DISPATCH_LEDGER_LIMIT").flatMap(_.toIntOption).filter(_ > 0).getOrElse(256)
  private val dispatchLedger      = new AtomicReference[Vector[Json]](Vector.empty)

  // localAI/MCP invocation ledger (RealityEngine_Machines#152). Mirrors the
  // dispatch ledger above — bounded, oldest first — so a long-running PE cannot
  // grow without bound and both ledgers read alike across runtimes.
  private val localAiLedgerLimit = sys.env.get("LOCALAI_INVOCATION_LEDGER_LIMIT").flatMap(_.toIntOption).getOrElse(256)
  private val localAiLedger      = new AtomicReference[Vector[Json]](Vector.empty)

  private def recordLocalAiInvocation(rec: Json): Unit =
    localAiLedger.updateAndGet(v => (v :+ rec).takeRight(localAiLedgerHardLimit))

  // takeRight on every append is O(n) but n is 256; the alternative is a mutable
  // deque behind a lock, which buys nothing at this size and costs the atomic
  // update's simplicity.
  private def localAiLedgerHardLimit: Int = localAiLedgerLimit

  // In-memory push history (ring buffer, capped at pushHistoryLimit entries)
  private val pushHistoryLimit = sys.env.get("PUSH_HISTORY_LIMIT").flatMap(_.toIntOption).getOrElse(100)
  private val pushHistory      = new AtomicReference[Vector[Json]](Vector.empty)

  // Semantic audit ring buffer — re:PerceptionEvent records emitted on push
  // (RealityEngine_Machines docs/SEMANTIC_AUDIT_CONTRACT.md, milestone M5).
  private val semanticAuditCapacity = 1000
  // A bounded ArrayDeque under a lock, not a ConcurrentLinkedDeque: that
  // class's size() walks every node, and this was called on every append, once
  // per active source per push: 13% of the PE's CPU per push at 1,002 machines
  // (RealityEngine_CI#1167).
  private val semanticAudit = new java.util.ArrayDeque[Json](semanticAuditCapacity + 1)

  private def recordSemanticAudit(record: Json): Unit = semanticAudit.synchronized {
    semanticAudit.addLast(record)
    if (semanticAudit.size() > semanticAuditCapacity) semanticAudit.pollFirst()
  }

  // MQTT bridge — boots from env vars at construction; also startable via POST /api/mqtt/enable.
  // mqttBrokerUrlRef is kept separately for the status endpoint display.
  import com.realityengine.perception.mqtt.{MqttBridge, MqttMappingRule, MqttSources}
  private val mqttBridgeRef    = new AtomicReference[Option[MqttBridge]](None)
  private val mqttBrokerUrlRef = new AtomicReference[Option[String]](None)

  private def bootstrapSummaryJson(created: Int, errors: Vector[String], machinesSeen: Int, skipped: Int): String = {
    val errorsJson = errors.asJson.noSpaces
    s"""{"created":$created,"errors":$errorsJson,"machinesSeen":$machinesSeen,"skipped":$skipped,"success":true}"""
  }

  private def bootstrapSourcesFromMachines(machines: Vector[Json]): (Int, Int) = {
    val machineIds = machines.flatMap(_.hcursor.get[String]("id").toOption).filter(_.nonEmpty).toSet

    engine.getSources.collect { case t: TestSourceConfig => (t.machineId, t.id) }
      .groupBy(_._1)
      .foreach { case (_, entries) =>
        if (entries.length > 1) entries.foreach { case (_, id) => engine.removeSource(id) }
      }

    engine.getSources.collect {
      case s: SensorSourceConfig if machineIds.contains(s.sensorId) && s.name.startsWith("Machine:") => s.id
    }.foreach(engine.removeSource)

    var created = 0
    var skipped = 0
    var existingMachineIds = engine.getSources.collect { case t: TestSourceConfig => t.machineId }.toSet

    // One builder for both seeding paths — see MachineCorpus.testSourceFor.
    machines.foreach { m =>
      MachineCorpus.testSourceFor(m, activateOnLoad)
        .filterNot(src => existingMachineIds.contains(src.machineId)) match {
        case Some(src) =>
          engine.addSource(src)
          existingMachineIds = existingMachineIds + src.machineId
          created += 1
        case None =>
          skipped += 1
      }
    }

    (created, skipped)
  }

  /** Declares the MQTT integration's sources at registration — see
    * [[MqttSources.declarable]] for which rules qualify. The rest declare on
    * first signal, via the same idempotent `declareSource` call in `mqttIngest`.
    *
    * Returns how many rules were declarable up front.
    */
  private def declareMqttSources(rules: Vector[MqttMappingRule]): Int = {
    val declarable = MqttSources.declarable(rules)
    declarable.foreach(engine.declareSource)
    declarable.length
  }

  private def mqttIngest(sensorId: String, offset: Int, length: Int,
                          values: Vector[Double], ttlMs: Long,
                          topic: String, mappingId: String): Unit = {
    // Idempotent: declared at registration for every rule that fixes its own
    // id and topic, and here for the rest. Either way the record exists
    // inactive before updateSensorValue earns it activity.
    engine.declareSource(MqttSources.source(sensorId, topic, offset, length, ttlMs))
    engine.updateSensorValue(sensorId, values)
    broadcast(Json.obj(
      "type"      -> "mqtt-ingest".asJson,
      "payload"   -> Json.obj(
        "sensorId"  -> sensorId.asJson,
        "mappingId" -> mappingId.asJson,
        "topic"     -> topic.asJson,
        "offset"    -> offset.asJson,
        "length"    -> length.asJson,
        "values"    -> values.asJson,
        "ttlMs"     -> ttlMs.asJson,
        "timestamp" -> System.currentTimeMillis().asJson,
      ),
    ))
    broadcastState()
  }

  // Env-driven MQTT boot — mirrors RealityEngine_Manager and RealityEngine_CPP startup behaviour.
  MqttBridge.fromEnvironment().foreach { cfg =>
    val bridge = new MqttBridge(cfg.brokerUrl, cfg.clientId, cfg.rules, mqttIngest, () => doPush(), cfg.username, cfg.password)
    Try(bridge.start()) match {
      case scala.util.Failure(e) =>
        System.err.println(s"[mqtt-bridge] failed to start at boot: ${e.getMessage}")
      case scala.util.Success(_) =>
        mqttBridgeRef.set(Some(bridge))
        mqttBrokerUrlRef.set(Some(cfg.brokerUrl))
        val declared = declareMqttSources(cfg.rules)
        println(s"[mqtt-bridge] started — broker=${cfg.brokerUrl} mappings=${cfg.rules.size} declared=$declared")
    }
  }

  // SSE broadcast hub — mirrors /ws but as Server-Sent Events for /api/events
  // Open /api/events streams; broadcast builds an event only when one is open.
  private val sseSubscribers = new java.util.concurrent.atomic.AtomicInteger(0)
  private val (ssePEQueue, ssePEBroadcast) = {
    Source.queue[Json](16, OverflowStrategy.dropHead)
      .toMat(BroadcastHub.sink[Json](bufferSize = 1))(Keep.both)
      .run()
  }

  // ── Integration configuration ─────────────────────────────────────────────

  private val ollamaBaseUrl      = sys.env.getOrElse("OLLAMA_BASE_URL",   "http://localhost:11434")
  // Canonical default shared by every runtime; override per engine with
  // OLLAMA_MODEL. See RealityEngine_CI/docs/OLLAMA_INTEGRATION.md.
  private val ollamaModel        = sys.env.getOrElse("OLLAMA_MODEL",      "nemotron-3-nano:4b-mlx")

  // Model families Ollama refuses `format` for ("structured output is
  // unavailable"). The same list and rule are in the C++, LSP and TypeScript
  // PEs: all engines must send or omit `format` identically for a model
  // (RealityEngine_CI docs/OLLAMA_INTEGRATION.md, "Structured output").
  private def ollamaSupportsStructuredOutput(model: String): Boolean =
    PerceptionRoutes.supportsStructuredOutput(model)
  private val ollamaCompletionSourceMappingId = sys.env.getOrElse("OLLAMA_COMPLETION_SOURCE_MAPPING_ID", "agent-completion-risk")
  // The OpenAI route speaks the Responses API to the engine's local LLM by
  // default, never a cloud provider, and the key is optional (owner ruling
  // 2026-11-01, SURFACE_SPEC.md § Integrations; RealityEngine_CI#692): the
  // Ollama base URL's /v1, so on the TLS lane it follows OLLAMA_BASE_URL to
  // Ollama's front rather than naming a plaintext URL of its own.
  private val openAiBaseUrl      = sys.env.getOrElse("OPENAI_BASE_URL",
    s"${ollamaBaseUrl.reverse.dropWhile(_ == '/').reverse}/v1").reverse.dropWhile(_ == '/').reverse
  private val openAiApiKey       = sys.env.get("OPENAI_API_KEY").filter(_.nonEmpty)
  private val openAiModel        = sys.env.getOrElse("OPENAI_MODEL",      "nemotron-3-nano:4b-mlx")
  private val openAiCompletionSourceMappingId = sys.env.getOrElse("OPENAI_COMPLETION_SOURCE_MAPPING_ID", "agent-completion-risk")
  private val acpEnabled         = sys.env.get("ACP_ENABLED").forall(v => Set("true", "1", "yes").contains(v.toLowerCase))
  private val acpEndpointUrl     = sys.env.get("OPENCLAW_GATEWAY_URL")
    .orElse(sys.env.get("ACP_GATEWAY_URL"))
    .orElse(sys.env.get("ACP_ENDPOINT_URL"))
  private val acpSessionKey      = sys.env.get("OPENCLAW_ACP_SESSION").orElse(sys.env.get("ACP_SESSION_KEY"))
  private val acpAgentId         = sys.env.get("ACP_TARGET_AGENT")
    .orElse(sys.env.get("ACP_AGENT_ID"))
    .getOrElse("openclaw")
  private val acpCompletionSourceMappingId = sys.env.getOrElse("ACP_COMPLETION_SOURCE_MAPPING_ID", "acp-openclaw-completion")
  private val hkBridgeToken      = sys.env.get("HEALTHKIT_BRIDGE_TOKEN")
  private val hkBridgeId         = sys.env.getOrElse("HEALTHKIT_BRIDGE_ID", "healthkit-ios-bridge")
  // Per source (owner, 2026-11-12; RealityEngine_CI docs/TRANSPORT_SECURITY.md):
  // a source named here (PIM's scope pushes) must present a lane certificate on
  // the device routes too. C++, LSP, Rust and the TypeScript PE read the same.
  private val hkCertificateSources = PerceptionRoutes.certificateSources(sys.env.get("HEALTHKIT_CLIENT_CERTIFICATE_REQUIRED"))
  private def deviceCertificate(named: Option[String]): Directive0 =
    PerceptionRoutes.deviceCertificate(named.filter(_.nonEmpty).getOrElse(hkBridgeId), hkCertificateSources)
  private val hkDefaultMappingId = sys.env.getOrElse("HEALTHKIT_DEFAULT_SOURCE_MAPPING_ID", "healthkit-activity")
  private val hkEnabled          = sys.env.get("HEALTHKIT_ENABLED").exists(v => v == "true" || v == "1")
  private val ckBridgeToken      = sys.env.get("CAREKIT_BRIDGE_TOKEN")
  private val ckBridgeId         = sys.env.getOrElse("CAREKIT_BRIDGE_ID", "carekit-ios-bridge")
  private val ckEnabled          = sys.env.get("CAREKIT_ENABLED").exists(v => v == "true" || v == "1")
  private val ckDefaultMappingId = sys.env.getOrElse("CAREKIT_DEFAULT_SOURCE_MAPPING_ID", "carekit-task")
  private val localAiApiUrl      = sys.env.getOrElse("LOCAL_AI_API_URL",  "http://localhost:4000")
  private val triggerDispatchMode = sys.env.get("TRIGGER_DISPATCH_MODE").filter(_.nonEmpty).getOrElse("dry-run")
  private val triggerGraphqlEndpoint =
    sys.env.get("TRIGGER_GRAPHQL_URL").filter(_.nonEmpty).getOrElse(localAiApiUrl.stripSuffix("/") + "/graphql")
  private def truthyEnv(v: String): Boolean = Set("1", "true", "TRUE", "yes", "YES").contains(v)
  private val triggersEnabled = sys.env.get("TRIGGERS_ENABLED").exists(truthyEnv)

  // ── Binding cache (trigger dispatch) ──────────────────────────────────────
  // Option A (RealityEngine_CI#972): no copy of the RE's machine catalog. One
  // entry per machine that a governed merge entry has needed, filled by
  // GET /api/machines/:id on the RE the first time, never the corpus. Kept
  // until invalidated per machine (mutation swap or step.redeployed notice).
  // machineCatalog* report it (SURFACE_SPEC "Trigger status").
  private val bindingCache            = scala.collection.concurrent.TrieMap.empty[String, Json]
  private val bindingCacheFilledAt    = new java.util.concurrent.atomic.AtomicLong(0L)
  /** None: the RE could not be asked. Some(None): it does not hold the machine. */
  private def lookupMachine(machineId: String): Option[Option[Json]] =
    bindingCache.get(machineId) match {
      case Some(m) => Some(Some(m))
      case None =>
        try {
          val resp = basicRequest.get(uri"$realityEngineUrl/api/machines".addPath(machineId)).response(asString).send(sttpBackend)
          if (resp.code.code == 404) Some(None)
          else if (!resp.isSuccess) None
          else resp.body.toOption.flatMap(b => io.circe.parser.parse(b).toOption)
                 .flatMap(_.hcursor.downField("machine").focus.filter(_.isObject)) match {
            case Some(m) => bindingCache.put(machineId, m); bindingCacheFilledAt.set(System.currentTimeMillis()); Some(Some(m))
            case None    => Some(None)
          }
        } catch { case _: Exception => None }
    }
  // ── The mutation Source (SURFACE_SPEC "Re-deployment", #972) ─────────────
  private final class MutationSource(val id: String) {
    var machineId = ""
    var cell = -1
    var queue = Vector.empty[String]
    var presenting = false
    var swapsRefused = 0L
  }
  private val mutationSources = scala.collection.mutable.LinkedHashMap.empty[String, MutationSource]

  private def reRefusalStatus(answer: Json): Int = {
    val e = answer.hcursor.get[String]("error").getOrElse("")
    if (e == "Machine not found") 404
    else if (e.startsWith("a clone") || e.startsWith("no prepared form")) 409
    else if (e.contains("not disjoint") || e.contains("keeps the machine's name")) 422
    else 400
  }

  private def reJson(req: sttp.client3.Request[Either[String, String], Any]): Option[Json] =
    try req.send(sttpBackend).body.fold(Some(_), Some(_)).flatMap(b => io.circe.parser.parse(b).toOption)
    catch { case _: Exception => None }

  /** POST /api/machines/:id/mutation: the RE names the machine and its
    * notification cell, then prepares the mutation (the body, unread). */
  private def acceptMutation(key: String, body: Json): (Int, Json) = {
    val named = reJson(basicRequest.get(uri"$realityEngineUrl/api/machines".addPath(key, "prepared")).response(asString))
    named.flatMap(_.hcursor.get[String]("machine").toOption) match {
      case None => 404 -> Json.obj("error" -> Json.fromString("Machine not found"))
      case Some(name) =>
        named.flatMap(_.hcursor.get[Int]("notificationCell").toOption) match {
          case None => 409 -> Json.obj("error" -> Json.fromString("machine declares no notification cell"))
          case Some(cell) =>
            val answer = reJson(basicRequest.post(uri"$realityEngineUrl/api/machines".addPath(key, "prepare"))
              .body(body.noSpaces).contentType("application/json").response(asString))
              .getOrElse(Json.obj("error" -> Json.fromString("the RE did not answer")))
            answer.hcursor.get[String]("digest").toOption match {
              case None => reRefusalStatus(answer) -> answer
              case Some(digest) =>
                val src = mutationSources.synchronized {
                  val m = mutationSources.getOrElseUpdate(name, {
                    val h = java.security.MessageDigest.getInstance("SHA-256").digest(name.getBytes("UTF-8"))
                    new MutationSource("mutation-" + h.map(b => f"${b & 0xff}%02x").mkString.take(16))
                  })
                  m.machineId = named.flatMap(_.hcursor.get[String]("id").toOption).getOrElse("")
                  m.cell = cell
                  m.queue :+= digest
                  m
                }
                202 -> Json.obj("success" -> Json.True, "machine" -> Json.fromString(name),
                  "digest" -> Json.fromString(digest), "source" -> Json.fromString(src.id))
            }
        }
    }
  }

  /** Once per push, after the RE answered step k: a Source that presented in
    * that step withdraws; queued digests are swapped in acceptance order, the
    * binding cache entry drops (A3), and the Source presents 1.0 on its cell
    * in ISRE(k+1). It never writes 0.0: the machine's clearer ends the notice. */
  private def injectMutations(): Unit = mutationSources.synchronized {
    mutationSources.foreach { case (name, src) =>
      if (src.presenting) { engine.removeSource(src.id); src.presenting = false }
      if (src.queue.nonEmpty) {
        val results = src.queue.map { digest =>
          reJson(basicRequest.post(uri"$realityEngineUrl/api/machines".addPath(name, "swap"))
            .body(Json.obj("digest" -> Json.fromString(digest)).noSpaces).contentType("application/json").response(asString))
            .exists(_.hcursor.get[Boolean]("success").contains(true))
        }
        src.queue = Vector.empty
        src.swapsRefused += results.count(!_)
        if (results.contains(true)) {
          bindingCache.remove(src.machineId)
          engine.removeSource(src.id)
          engine.addSource(SensorSourceConfig(
            id = src.id, name = s"mutation: $name", region = Region(src.cell, 1), active = true,
            sensorId = src.id, lastValue = Vector(1.0), lastUpdated = Some(System.currentTimeMillis()),
            ttlMs = 86400000L, origin = Some("mutation")))
          src.presenting = true
        }
      }
    }
  }

  private def observeCorpus(step: Json): Unit = {
    val names = step.hcursor.downField("redeployed").as[Vector[Json]].getOrElse(Vector.empty)
      .flatMap(_.hcursor.get[String]("machine").toOption)
      .filter(_.nonEmpty)
      .toSet
    if (names.nonEmpty) {
      bindingCache.foreach { case (id, m) =>
        if (names.contains(id) || m.hcursor.get[String]("name").exists(names.contains)) {
          bindingCache.remove(id)
        }
      }
    }
  }

  private val hkScope = new HealthKitScope

  private def hkIngestBridge(body: Json): String = body.hcursor.get[String]("bridgeId").getOrElse(hkBridgeId)

  private def hkTokenOk(body: Json, authHeader: Option[String]): Boolean = {
    val bearerToken = authHeader.collect {
      case h if h.regionMatches(true, 0, "Bearer ", 0, 7) => h.drop(7).trim
    }
    hkBridgeToken.forall { expected =>
      val bodyToken = body.hcursor.get[String]("bridgeToken").toOption.orElse(body.hcursor.get[String]("token").toOption)
      bodyToken.contains(expected) || bearerToken.contains(expected)
    }
  }

  private val triggerDispatcher = new TriggerDispatcher(
    enabled          = triggersEnabled,
    mode             = triggerDispatchMode,
    graphqlEndpoint  = triggerGraphqlEndpoint,
    realityEngineUrl = realityEngineUrl,
    lookup           = lookupMachine,
    semanticsBase    = name => SemanticMetrics.baseIriFor(Some(name)),
    onSemantics      = (joined, escalation) => SemanticMetrics.recordDispatch(joined, escalation),
  )

  // ── ACP / OpenClaw settings, with C++'s precedence: built-in default, then
  // the acp integration entry of INTEGRATIONS_CONFIG, then the environment. ──
  private val acpEntry: Json = try {
    val src = scala.io.Source.fromFile(integrationsConfigPath)
    val text = try src.mkString finally src.close()
    io.circe.parser.parse(text).toOption
      .flatMap(_.hcursor.downField("integrations").as[Vector[Json]].toOption)
      .flatMap(_.find(i => i.hcursor.get[String]("kind").toOption.exists(k => k == "acp" || k == "openclaw-acp")))
      .getOrElse(Json.obj())
  } catch { case _: Exception => Json.obj() }
  private def acpSetting(key: String, env: Seq[String], default: String): String =
    env.reverse.flatMap(sys.env.get).headOption
      .orElse(acpEntry.hcursor.get[String](key).toOption)
      .getOrElse(default)
  private val acpCfgEnabled  = sys.env.get("ACP_ENABLED").map(truthyEnv)
    .orElse(acpEntry.hcursor.get[Boolean]("enabled").toOption).getOrElse(true)
  private val acpCfgPlatform = acpSetting("platform", Seq("ACP_PLATFORM"), "OpenClaw")
  private val acpCfgSurface  = acpSetting("surface", Seq("ACP_SURFACE"), "xACP")
  private val acpCfgCommand  = acpSetting("command", Seq("ACP_COMMAND", "OPENCLAW_ACP_COMMAND"), "openclaw acp")
  private val acpCfgGateway  = acpSetting("gatewayUrl", Seq("ACP_GATEWAY_URL", "OPENCLAW_GATEWAY_URL"), "ws://127.0.0.1:18789")
  private val acpCfgSession  = acpSetting("sessionKey", Seq("ACP_SESSION_KEY", "OPENCLAW_ACP_SESSION"), "agent:main:main")
  private val acpCfgTarget   = acpSetting("targetAgent", Seq("ACP_TARGET_AGENT"), "openclaw")
  private val acpCfgMapping  = acpSetting("completionSourceMappingId", Seq("ACP_COMPLETION_SOURCE_MAPPING_ID"), "acp-openclaw-completion")
  private val localAiMachinesDir = sys.env.get("LOCAL_AI_MACHINES_DIR")

  // Bundled yuma-agriculture demo mapping registry — mirrors
  // RealityEngine_CPP/config/mqtt-mappings.yuma-agriculture.json.
  // Uses band normalization so each cell emits 1.0 (in range) or 0.0 (out of
  // range), producing the 4-bit status pattern the agriculture machines expect.
  private val mqttExampleMappings: Json = io.circe.parser.parse("""
    {"version":"1.0","defaults":{"ttlMs":60000,"qos":0,"acceptRetained":true,"pushMode":"debounced","debounceMs":500},"mappings":[
      {"id":"agx001-ph-ok",        "topicFilter":"LATERAL/WaterSuite/DEV0000001/SensorReadings/v1",     "sensorIdTemplate":"agx001.water.ph.ok",        "region":{"offset":40, "length":1},"extract":{"type":"json","pointer":"/data/wpH"},        "normalize":{"mode":"band","min":6.5,  "max":8.5 }},
      {"id":"agx001-ec-ok",        "topicFilter":"LATERAL/WaterSuite/DEV0000001/SensorReadings/v1",     "sensorIdTemplate":"agx001.water.ec.ok",        "region":{"offset":41, "length":1},"extract":{"type":"json","pointer":"/data/wEC"},         "normalize":{"mode":"band","min":0.5,  "max":3.0 }},
      {"id":"agx001-orp-ok",       "topicFilter":"LATERAL/WaterSuite/DEV0000001/SensorReadings/v1",     "sensorIdTemplate":"agx001.water.orp.ok",       "region":{"offset":42, "length":1},"extract":{"type":"json","pointer":"/data/wORP"},        "normalize":{"mode":"band","min":200,  "max":600 }},
      {"id":"agx001-turbidity-ok", "topicFilter":"LATERAL/WaterSuite/DEV0000001/SensorReadings/v1",     "sensorIdTemplate":"agx001.water.turbidity.ok", "region":{"offset":43, "length":1},"extract":{"type":"json","pointer":"/data/wTurbidity"}, "normalize":{"mode":"band","min":0,    "max":100 }},
      {"id":"agx005-do-ok",        "topicFilter":"LATERAL/DOSuite/DEV0000017/SensorReadings/v1",        "sensorIdTemplate":"agx005.do.level.ok",        "region":{"offset":84, "length":1},"extract":{"type":"json","pointer":"/data/wDO"},         "normalize":{"mode":"band","min":5,    "max":25  }},
      {"id":"agx005-do-temp-ok",   "topicFilter":"LATERAL/DOSuite/DEV0000017/SensorReadings/v1",        "sensorIdTemplate":"agx005.do.temp.ok",         "region":{"offset":85, "length":1},"extract":{"type":"json","pointer":"/data/wDOTemp"},     "normalize":{"mode":"band","min":60,   "max":85  }},
      {"id":"agx005-do-watch",     "topicFilter":"LATERAL/DOSuite/DEV0000017/SensorReadings/v1",        "sensorIdTemplate":"agx005.do.watch",           "region":{"offset":86, "length":1},"extract":{"type":"json","pointer":"/data/wDO"},         "normalize":{"mode":"band","min":3,    "max":5   }},
      {"id":"agx005-temp-watch",   "topicFilter":"LATERAL/DOSuite/DEV0000017/SensorReadings/v1",        "sensorIdTemplate":"agx005.do.temp.watch",      "region":{"offset":87, "length":1},"extract":{"type":"json","pointer":"/data/wDOTemp"},     "normalize":{"mode":"band","min":85,   "max":95  }},
      {"id":"agx026-temp-ok",      "topicFilter":"LATERAL/AmbientSuite/DEV0000009/SensorReadings/v1",   "sensorIdTemplate":"agx026.temp.ok",            "region":{"offset":184,"length":1},"extract":{"type":"json","pointer":"/data/aTemp"},       "normalize":{"mode":"band","min":65,   "max":85  }},
      {"id":"agx026-humidity-ok",  "topicFilter":"LATERAL/AmbientSuite/DEV0000009/SensorReadings/v1",   "sensorIdTemplate":"agx026.humidity.ok",        "region":{"offset":185,"length":1},"extract":{"type":"json","pointer":"/data/aHum"},        "normalize":{"mode":"band","min":40,   "max":70  }},
      {"id":"agx026-temp-watch",   "topicFilter":"LATERAL/AmbientSuite/DEV0000009/SensorReadings/v1",   "sensorIdTemplate":"agx026.temp.watch",         "region":{"offset":186,"length":1},"extract":{"type":"json","pointer":"/data/aTemp"},       "normalize":{"mode":"band","min":85,   "max":95  }},
      {"id":"agx026-humidity-watch","topicFilter":"LATERAL/AmbientSuite/DEV0000009/SensorReadings/v1",  "sensorIdTemplate":"agx026.humidity.watch",     "region":{"offset":187,"length":1},"extract":{"type":"json","pointer":"/data/aHum"},        "normalize":{"mode":"band","min":20,   "max":40  }},
      {"id":"agx032-co2-ok",       "topicFilter":"LATERAL/AmbientSuite/DEV0000009/SensorReadings/v1",   "sensorIdTemplate":"agx032.co2.ok",             "region":{"offset":228,"length":1},"extract":{"type":"json","pointer":"/data/aCO2"},        "normalize":{"mode":"band","min":600,  "max":1500}},
      {"id":"agx032-co2-watch",    "topicFilter":"LATERAL/AmbientSuite/DEV0000009/SensorReadings/v1",   "sensorIdTemplate":"agx032.co2.watch",          "region":{"offset":229,"length":1},"extract":{"type":"json","pointer":"/data/aCO2"},        "normalize":{"mode":"band","min":1500, "max":3000}},
      {"id":"agx032-co2-danger",   "topicFilter":"LATERAL/AmbientSuite/DEV0000009/SensorReadings/v1",   "sensorIdTemplate":"agx032.co2.danger",         "region":{"offset":230,"length":1},"extract":{"type":"json","pointer":"/data/aCO2"},        "normalize":{"mode":"band","min":3000, "max":5000}},
      {"id":"agx032-temp-ok",      "topicFilter":"LATERAL/AmbientSuite/DEV0000009/SensorReadings/v1",   "sensorIdTemplate":"agx032.temp.ok",            "region":{"offset":231,"length":1},"extract":{"type":"json","pointer":"/data/aTemp"},       "normalize":{"mode":"band","min":65,   "max":85  }}
    ]}""").getOrElse(Json.obj())

  // ── localAI invoke allow-list ─────────────────────────────────────────────
  // allowedOperations on the localai integration of INTEGRATIONS_CONFIG: the
  // curated policy every runtime reads (SURFACE_SPEC.md, localAI invoke
  // contract). None configured allows nothing. This runtime used a hand-written
  // OpenAI-shaped list, most of which localAIStack does not serve.
  private val (localAiAllowedOps: Vector[Json], localAiAllowedSource: Option[String]) = {
    val cfgPath = integrationsConfigPath
    try {
      val src  = scala.io.Source.fromFile(cfgPath)
      val text = try src.mkString finally src.close()
      io.circe.parser.parse(text).toOption.flatMap { json =>
        json.hcursor.downField("integrations").as[Vector[Json]].getOrElse(Vector.empty)
          .find(_.hcursor.get[String]("kind").toOption.contains("localai"))
          .flatMap(_.hcursor.downField("allowedOperations").as[Vector[Json]].toOption)
          .map(ops => (ops, Some(cfgPath)))
      }.getOrElse((Vector.empty[Json], None))
    } catch { case _: Exception => (Vector.empty[Json], None) }
  }

  // ── Source mapping registry ───────────────────────────────────────────────

  private val sourceMappings: scala.collection.concurrent.TrieMap[String, Json] = {
    val m       = new scala.collection.concurrent.TrieMap[String, Json]()
    val cfgPath = integrationsConfigPath
    try {
      val src  = scala.io.Source.fromFile(cfgPath)
      val text = try src.mkString finally src.close()
      io.circe.parser.parse(text).toOption.foreach { json =>
        json.hcursor.downField("sourceMappings").as[Vector[Json]].getOrElse(Vector.empty).foreach { sm =>
          sm.hcursor.get[String]("id").toOption.foreach(id => m.put(id, sm))
        }
      }
    } catch { case _: Exception => }
    m
  }

  /** Loading the source-mapping registry is the boot-time half of integration
    * registration: `INTEGRATIONS_CONFIG` is where ACP/OpenClaw, Ollama, OpenAI,
    * HealthKit and CareKit declare which perceptual-space region each of their
    * signals owns. Declaring here is what gives those integrations a
    * declared-inactive state at all — before this they had none, because the
    * source record was conjured `active = true` by the first value to arrive
    * (RealityEngine_CI#163 point 2a).
    *
    * A mapping is declarable when it carries a region and names its sensor
    * without interpolation. Most do not: `agent.{agent}.completion` and
    * `carekit.{taskId}.{sampleType}` name one source per agent and per task, so
    * the set is not knowable from configuration alone and those still declare
    * on first ingest — inactive, through the same idempotent `declareSource`.
    */
  /** Whether the integration that owns a mapping is enabled on this runtime.
    *
    * Registration is an integration declaring its sources (RealityEngine_CI
    * SURFACE_SPEC.md). An integration that is not running has not registered,
    * so its sources are not part of the set — declaring them anyway puts
    * membership in the PE that no integration owns.
    *
    * It showed up as three `healthkit.*` sensors on a run started with no
    * HealthKit bridge: cpp-1 and lsp-1 held 12 sources, scala-1 held 15
    * (RealityEngine_Scala#63). They were inactive, so they contributed no
    * values, but membership is compared and three runtimes disagreeing about
    * it is a divergence before any stimulus.
    *
    * Unknown origins declare. This gates the integrations that have an
    * enable flag; anything else keeps its existing behaviour rather than
    * being silently suppressed by a default this function chose.
    */
  private def mappingIntegrationEnabled(origin: Option[String]): Boolean =
    PerceptionRoutes.integrationEnabled(origin, hkEnabled, ckEnabled, acpEnabled)

  private def declareMappedSources(): Int = {
    val declared = sourceMappings.values.toVector.flatMap { m =>
      val c = m.hcursor
      val sensorId = c.get[String]("sensorId").toOption.filter(_.nonEmpty)
        .orElse(c.get[String]("sensorIdTemplate").toOption.filter(t => t.nonEmpty && !t.contains("{")))
      // Same derivation the `origin` field below uses, so the gate and the
      // recorded origin cannot disagree about which integration owns a mapping.
      val owner = c.get[String]("origin").toOption
        .orElse(c.get[String]("id").toOption.map(_.takeWhile(ch => ch != ':' && ch != '-')))
      for {
        sid    <- sensorId
        region <- c.get[Region]("region").toOption
        if mappingIntegrationEnabled(owner)
      } yield engine.declareSource(SensorSourceConfig(
        id          = sid,
        name        = c.get[String]("name").getOrElse(sid),
        region      = region,
        active      = false,
        sensorId    = sid,
        lastValue   = Vector.empty,
        lastUpdated = None,
        ttlMs       = c.get[Long]("ttlMs").getOrElse(300000L),
        origin      = c.get[String]("origin").toOption
                       .orElse(c.get[String]("id").toOption.map(_.takeWhile(ch => ch != ':' && ch != '-'))),
      ))
    }
    declared.length
  }

  {
    val n = declareMappedSources()
    if (n > 0) println(s"[integrations] declared $n source(s) from the source-mapping registry")
  }

  // ── Integration helpers ───────────────────────────────────────────────────

  private def resolveTemplate(template: String, tokens: Map[String, String]): String =
    tokens.foldLeft(template) { case (t, (k, v)) => t.replace(s"{$k}", v) }

  private def resolveCompletion(body: Json): Either[String, CompletionResolution.Target] =
    CompletionResolution.resolve(body, sourceMappings.get)

  private def ingestCompletion(body: Json): Json =
    resolveCompletion(body).fold(err => Json.obj("error" -> err.asJson), ingestResolved(body, _))

  /** Commit a resolved completion with its clock and causedBy (RealityEngine_CI#600):
    * the dispatch's clock when its record is still in the ledger, else the
    * sender's well-formed echo, else null. Answers the ingest record and the
    * completion envelope C++ and LSP return, the clock and causedBy in it.
    * The completions route and the in-PE Ollama and OpenAI commits share it,
    * so neither of the latter commits without a clock again (#916). `own` is
    * the dispatch's clock: the completions route looks it up by the body's
    * dispatchId; an in-PE commit already holds the record it resolved.
    */
  private def commitWithClock(body: Json, target: CompletionResolution.Target, own: Option[Json]): (Json, Json) =
    commitWithClockWritten(body, target, own, requireWritten = false).getOrElse((Json.Null, Json.Null))

  private def commitWithClockWritten(body: Json, target: CompletionResolution.Target, own: Option[Json],
                                     requireWritten: Boolean): Option[(Json, Json)] = {
    val causedBy        = com.realityengine.perception.clock.ParticipantClock.causedBy(own, body.hcursor.downField("causedBy").focus)
    val completionClock = com.realityengine.perception.clock.ParticipantClock.event()
    ingestResolvedWritten(body, target, Some(completionClock -> causedBy), requireWritten).map { record =>
    val source = engine.getSource(target.sensorId)
      .map(s => engine.reported(s).asJson).getOrElse(Json.Null)
    val reply = CompletionResolution.envelope(body, target, source, System.currentTimeMillis())
      .hcursor.downField("completion")
      .withFocus(_.mapObject(_.add("clock", completionClock).add("causedBy", causedBy)))
      .top.getOrElse(Json.Null)
    (record, reply)
    }
  }

  /** Holds a dispatch record in the ledger, as trigger dispatch does. For tests. */
  private[api] def holdDispatchRecord(record: Json): Unit =
    dispatchLedger.updateAndGet(l => (l :+ record).takeRight(dispatchLedgerLimit))

  /** An in-PE Ollama or OpenAI commit (RealityEngine_CI#916), as C++ makes it.
    *
    * Only when the body asks (commitCompletion, default true) and a mapping
    * names where the values go; then the caller's values when given, else the
    * reply's content read through the mapping. The commit names `record`, the
    * dispatch record the route resolved (dispatchId or its `id` alias), and
    * carries that record's clock as causedBy. Answers whether it committed, the
    * ingest record and the completion envelope, or why it could not; a refused
    * commit fails the dispatch, as on C++. `resolve` is the configured mapping
    * resolution, a parameter so a test can name its own mapping.
    */
  private[api] def commitDispatchCompletion(
      provider: String, agentId: String, sourceMappingId: String, body: Json, content: Json,
      mapping: Option[Json], metadata: Json, record: Option[Json],
      resolve: Json => Either[String, CompletionResolution.Target] = resolveCompletion,
  ): Either[String, (Boolean, Json, Json)] = {
    val commitP = body.hcursor.get[Boolean]("commitCompletion").getOrElse(true) && sourceMappingId.nonEmpty
    if (!commitP) Right((false, Json.Null, Json.Null))
    else for {
      values <- committedValues(body, content, mapping)
      commit  = PerceptionRoutes.inPeCommitBody(provider, agentId, sourceMappingId, values, metadata, record)
      target <- resolve(commit).left.map(e => s"completion ingest failed: $e")
      // Refused as C++ ingest_signal refuses them, before anything is written or
      // broadcast: no values, or no sensor to write them to (no region to declare
      // one at, and none declared under that sensorId). ingestResolved does not
      // report either, so the commit read as made when nothing was.
      _ <- Either.cond(target.values.nonEmpty, (), "completion ingest failed: values must be a non-empty array")
      _ <- Either.cond(target.region.isDefined || engine.getSources.exists {
             case s: com.realityengine.perception.models.SensorSourceConfig => s.sensorId == target.sensorId
             case _ => false
           }, (), s"completion ingest failed: no sensor ${target.sensorId} and no region to declare it at")
      written <- commitWithClockWritten(commit, target, record.flatMap(_.hcursor.downField("clock").focus), requireWritten = true)
                   .toRight(s"completion ingest failed: sensor ${target.sensorId} was not written (another source holds that id)")
    } yield {
      val (ingested, completion) = written
      (true, ingested, completion)
    }
  }

  private def ingestResolved(body: Json, t: CompletionResolution.Target,
                             clocks: Option[(Json, Json)] = None): Json =
    ingestResolvedWritten(body, t, clocks, requireWritten = false).getOrElse(Json.Null)

  /** ingestResolved, answering None, before anything is broadcast, when
    * `requireWritten` and the sensor update did not land (a non-sensor source
    * holds the id, so nothing was declared or written). The in-PE commits ask
    * for it, so a commit that wrote nothing fails the dispatch as on C++ (#916);
    * the completions route keeps its behaviour, which #233 covers.
    */
  private def ingestResolvedWritten(body: Json, t: CompletionResolution.Target,
                                    clocks: Option[(Json, Json)], requireWritten: Boolean): Option[Json] = {
    val CompletionResolution.Target(smId, provider, _, sensorId, name, region, values, ttl) = t

    // Declare the sensor source at the resolved region. Idempotent, and
    // inactive: the completion arriving immediately below is what earns it
    // activity. Templates that interpolate the agent name cannot be declared
    // from configuration alone, so this is where those first appear —
    // declared, then activated by their value, never conjured live.
    region.foreach { case (offset, length) =>
      engine.declareSource(com.realityengine.perception.models.SensorSourceConfig(
        id          = sensorId,
        name        = name,
        region      = com.realityengine.perception.models.Region(offset, length),
        active      = false,
        sensorId    = sensorId,
        lastValue   = Vector.empty,
        lastUpdated = None,
        ttlMs       = ttl,
        origin      = Some(provider),
      ))
    }

    val written = engine.updateSensorValue(sensorId, values)
    if (requireWritten && !written) return None
    val ts     = System.currentTimeMillis()
    val record = Json.obj(
      "id"              -> s"compl-$ts".asJson,
      "type"            -> "completion".asJson,
      "timestamp"       -> ts.asJson,
      "sensorId"        -> sensorId.asJson,
      "sourceMappingId" -> smId.asJson,
      "body"            -> body
    )
    // Completions are not dispatch records and do not go in the dispatch
    // ledger: C++ and LSP keep it to records built from envelopes, and the
    // record key set is 3-of-3 (SURFACE_SPEC.md, Dispatch surface shapes).
    val event = Json.obj("type" -> "agent.completion.received".asJson, "record" -> record)
    broadcast(clocks.fold(event) { case (clock, causedBy) => event.mapObject(_.add("clock", clock).add("causedBy", causedBy)) })
    Some(record)
  }

  /** The configured integrations, `{id, kind, enabled}` in file order, and
    * whether the file loaded (with its error when it did not).
    */
  private lazy val configuredIntegrations: (Boolean, Option[String], Vector[Json]) = {
    val cfgPath = integrationsConfigPath
    try {
      val src  = scala.io.Source.fromFile(cfgPath)
      val text = try src.mkString finally src.close()
      io.circe.parser.parse(text) match {
        case Left(err) => (false, Some(err.message), Vector.empty)
        case Right(json) =>
          val items = json.hcursor.downField("integrations").as[Vector[Json]].getOrElse(Vector.empty).map { item =>
            val c = item.hcursor
            Json.obj(
              "enabled" -> c.get[Boolean]("enabled").getOrElse(false).asJson,
              "id"      -> c.get[String]("id").getOrElse("").asJson,
              "kind"    -> c.get[String]("kind").getOrElse("").asJson,
            )
          }
          (true, None, items)
      }
    } catch { case e: Exception => (false, Some(String.valueOf(e.getMessage)), Vector.empty) }
  }

  /** `GET /api/integrations/status`: the summary of the loaded
    * INTEGRATIONS_CONFIG, byte-compared 5-of-5 (RealityEngine_CI SURFACE_SPEC.md
    * "A2A Framework Surface", owner ruling RealityEngine_CI#1226). Each
    * integration's sub-object is its configuration summary; probe results and
    * contracts stay on its own status route.
    */
  private def integrationsStatusJson: Json = {
    val (loaded, error, integrations) = configuredIntegrations
    val mappings = sourceMappings.toVector.sortBy(_._1).map { case (id, m) =>
      val c = m.hcursor
      Json.obj(
        "id"               -> id.asJson,
        "region"           -> c.downField("region").focus.filter(_.isObject).getOrElse(Json.Null),
        "sensorId"         -> c.get[String]("sensorId").getOrElse("").asJson,
        "sensorIdTemplate" -> c.get[String]("sensorIdTemplate").getOrElse("").asJson,
        "ttlMs"            -> c.downField("ttlMs").focus.filter(_.isNumber).getOrElse(Json.Null),
      )
    }
    Json.obj(
      "loaded"             -> loaded.asJson,
      "path"               -> integrationsConfigPath.asJson,
      "error"              -> error.fold(Json.Null)(Json.fromString),
      "integrationCount"   -> integrations.size.asJson,
      "sourceMappingCount" -> mappings.size.asJson,
      "integrations"       -> Json.arr(integrations: _*),
      "sourceMappings"     -> Json.arr(mappings: _*),
      "completionEndpoint" -> "/api/integrations/completions".asJson,
      "ollama"             -> Json.obj(
        "baseUrl"                   -> ollamaBaseUrl.asJson,
        "completionSourceMappingId" -> ollamaCompletionSourceMappingId.asJson,
        "dispatchEndpoint"          -> "/api/integrations/ollama/dispatch".asJson,
        "model"                     -> ollamaModel.asJson,
        "statusEndpoint"            -> "/api/integrations/ollama/status".asJson,
      ),
      "openai"             -> Json.obj(
        "baseUrl"                   -> openAiBaseUrl.asJson,
        "completionSourceMappingId" -> openAiCompletionSourceMappingId.asJson,
        "dispatchEndpoint"          -> "/api/integrations/openai/dispatch".asJson,
        "hasApiKey"                 -> openAiApiKey.isDefined.asJson,
        "model"                     -> openAiModel.asJson,
        "statusEndpoint"            -> "/api/integrations/openai/status".asJson,
      ),
      "acp"                -> acpStatusJson,
      "healthkit"          -> Json.obj(
        "bridgeId"        -> hkBridgeId.asJson,
        "ingestEndpoint"  -> "/api/integrations/healthkit/ingest".asJson,
        "registryKey"     -> "healthkit:<typeIdentifier>".asJson,
        "statusEndpoint"  -> "/api/integrations/healthkit/status".asJson,
        "tokenConfigured" -> hkBridgeToken.isDefined.asJson,
      ),
      "carekit"            -> Json.obj(
        "bridgeId"               -> ckBridgeId.asJson,
        "defaultSourceMappingId" -> ckDefaultMappingId.asJson,
        "ingestEndpoint"         -> "/api/integrations/carekit/ingest".asJson,
        "statusEndpoint"         -> "/api/integrations/carekit/status".asJson,
        "tokenConfigured"        -> ckBridgeToken.isDefined.asJson,
      ),
    )
  }

  private def acpStatusJson: Json = Json.obj(
    "enabled"                   -> acpCfgEnabled.asJson,
    "platform"                  -> acpCfgPlatform.asJson,
    "surface"                   -> acpCfgSurface.asJson,
    "adapter"                   -> "openclaw-xacp".asJson,
    "command"                   -> acpCfgCommand.asJson,
    "gatewayUrl"                -> acpCfgGateway.asJson,
    "sessionKey"                -> acpCfgSession.asJson,
    "targetAgent"               -> acpCfgTarget.asJson,
    "completionSourceMappingId" -> acpCfgMapping.asJson,
    "dispatchEndpoint"          -> "/api/integrations/acp/dispatch".asJson,
    "completionEndpoint"        -> "/api/integrations/completions".asJson,
    "noWaitDispatch"            -> true.asJson,
    "contract"                  -> Json.obj(
      "dispatch"   -> "Record an ACP/OpenClaw handoff receipt only; do not run or wait for the harness in the PE cycle.".asJson,
      "completion" -> "External ACP/OpenClaw adapters commit finished results through /api/integrations/completions.".asJson
    )
  )

  private def probeHttp(url: String): (Boolean, String) =
    try {
      val resp = basicRequest.get(uri"$url").response(asString).send(sttpBackend)
      (resp.isSuccess, resp.body.fold(identity, identity))
    } catch { case e: Exception => (false, e.getMessage) }

  private def decodePointerToken(token: String): String =
    token.replace("~1", "/").replace("~0", "~")

  private def evalJsonPointer(doc: Json, pointer: String): Option[Json] = {
    if (pointer.isEmpty) Some(doc)
    else if (!pointer.startsWith("/")) None
    else {
      pointer.drop(1).split("/", -1).foldLeft(Option(doc)) { (cursor, raw) =>
        cursor.flatMap { json =>
          val token = decodePointerToken(raw)
          json.asObject.flatMap(_.apply(token))
            .orElse(json.asArray.flatMap { arr =>
              token.toIntOption.filter(i => i >= 0 && i < arr.length).map(arr)
            })
        }
      }
    }
  }

  private def numericLeaf(json: Json): Option[Double] =
    json.asNumber.map(_.toDouble)
      .orElse(json.asBoolean.map(if (_) 1.0 else 0.0))
      .orElse(json.asString.flatMap(s => Try(s.toDouble).toOption))
      .filter(_.isFinite)

  private def clamp01(value: Double): Double =
    if (!value.isFinite) 0.0 else math.max(0.0, math.min(1.0, value))

  private def normalizeCompletionValues(values: Vector[Double], mapping: Json): Vector[Double] = {
    val normalize = mapping.hcursor.downField("normalize")
    val mode      = normalize.get[String]("mode").getOrElse("passthrough")
    val clamp     = normalize.get[Boolean]("clamp").getOrElse(false)
    values.map { value =>
      val normalized = mode match {
        case "minmax" =>
          val min  = normalize.get[Double]("min").getOrElse(0.0)
          val max  = normalize.get[Double]("max").getOrElse(0.0)
          val span = max - min
          if (span == 0.0) 0.0 else (value - min) / span
        case "linear" =>
          value * normalize.get[Double]("scale").getOrElse(1.0) + normalize.get[Double]("offset").getOrElse(0.0)
        case _ => value
      }
      if (clamp) clamp01(normalized) else normalized
    }
  }

  private def finiteValues(values: Vector[Double]): Either[String, Vector[Double]] =
    if (values.forall(_.isFinite)) Right(values) else Left("provider completion value is not finite")

  private def fallbackValues(doc: Json): Either[String, Vector[Double]] =
    doc.hcursor.downField("values").as[Vector[Double]]
      .orElse(doc.hcursor.downField("completion").downField("values").as[Vector[Double]])
      .left.map(_ => "provider response did not include completion values")
      .flatMap(finiteValues)

  /** The values an in-PE commit writes: the caller's, when the body carries an
    * array, as C++, Rust and Go take them; else the reply's content read
    * through the mapping (RealityEngine_CI#916).
    */
  private def committedValues(body: Json, content: Json, mapping: Option[Json]): Either[String, Json] =
    body.hcursor.downField("values").focus.filter(_.isArray) match {
      case Some(values) => PerceptionRoutes.validateCompletionValues(values).map(_.asJson)
      case None         => completionValuesFromContent(content, mapping).map(_.asJson)
    }

  private def completionValuesFromContent(doc: Json, mapping: Option[Json]): Either[String, Vector[Double]] =
    mapping match {
      case Some(m) if m.hcursor.downField("extract").get[String]("type").toOption.contains("json") =>
        val extract = m.hcursor.downField("extract")
        val pointers = extract.downField("pointers").as[Vector[String]].toOption
          .getOrElse(extract.get[String]("pointer").toOption.toVector)
        if (pointers.isEmpty) fallbackValues(doc).map(normalizeCompletionValues(_, m))
        else {
          pointers.foldLeft(Right(Vector.empty): Either[String, Vector[Double]]) { (acc, pointer) =>
            for {
              values <- acc
              leaf   <- evalJsonPointer(doc, pointer).toRight(s"missing required JSON pointer: $pointer")
              number <- numericLeaf(leaf).toRight(s"JSON pointer resolved to a non-finite value: $pointer")
            } yield values :+ number
          }.map(normalizeCompletionValues(_, m))
        }
      case Some(m) => fallbackValues(doc).map(normalizeCompletionValues(_, m))
      case None    => fallbackValues(doc)
    }

  private def topLevelPointerKey(pointer: String): String =
    pointer.stripPrefix("/").split("/", 2).headOption.map(decodePointerToken).filter(_.nonEmpty).getOrElse("value")

  private def completionSchema(mapping: Option[Json]): Json = {
    val pointers = mapping.toVector.flatMap { m =>
      val extract = m.hcursor.downField("extract")
      if (extract.get[String]("type").toOption.contains("json"))
        extract.downField("pointers").as[Vector[String]].toOption
          .getOrElse(extract.get[String]("pointer").toOption.toVector)
      else Vector.empty
    }
    if (pointers.nonEmpty) {
      val keys = pointers.map(topLevelPointerKey)
      Json.obj(
        "type" -> "object".asJson,
        "additionalProperties" -> false.asJson,
        "properties" -> Json.obj(keys.map(k => k -> Json.obj("type" -> Json.arr("number".asJson, "boolean".asJson))): _*),
        "required" -> Json.arr(keys.map(_.asJson): _*),
      )
    } else {
      Json.obj(
        "type" -> "object".asJson,
        "additionalProperties" -> false.asJson,
        "properties" -> Json.obj("values" -> Json.obj("type" -> "array".asJson, "items" -> Json.obj("type" -> "number".asJson))),
        "required" -> Json.arr("values".asJson),
      )
    }
  }

  // For a model Ollama will not constrain with `format`: the keys that
  // completionSchema would require, as plain words plus an example shape,
  // appended to the system prompt. Built from the mapping's pointers in
  // declaration order so the text is byte-identical in the C++, LSP and
  // TypeScript PEs (RealityEngine_CI docs/OLLAMA_INTEGRATION.md, "Structured
  // output"): the same model must see the same prompt from every engine.
  private def completionContractPrompt(mapping: Option[Json]): String = {
    val pointers = mapping.toVector.flatMap { m =>
      val extract = m.hcursor.downField("extract")
      if (extract.get[String]("type").toOption.contains("json"))
        extract.downField("pointers").as[Vector[String]].toOption
          .getOrElse(extract.get[String]("pointer").toOption.toVector)
      else Vector.empty
    }
    val keys = pointers.map(topLevelPointerKey).distinct
    val lead = "\n\nRespond with ONLY one JSON object, with no prose and no markdown fences, that has exactly "
    if (keys.isEmpty) lead + "this key, an array of numbers: values. For example: {\"values\": [0]}"
    else lead + "these keys, each a number or boolean: " + keys.mkString(", ") +
      ". For example: {" + keys.map(k => "\"" + k + "\": 0").mkString(", ") + "}"
  }

  private def openAiTextFormat(mapping: Option[Json]): Json =
    Json.obj("format" -> Json.obj(
      "type"   -> "json_schema".asJson,
      "name"   -> "reality_engine_completion".asJson,
      "strict" -> true.asJson,
      "schema" -> completionSchema(mapping),
    ))

  private def openAiOutputText(response: Json): String =
    response.hcursor.get[String]("output_text").getOrElse {
      response.hcursor.downField("output").downArray.downField("content").downArray.get[String]("text").getOrElse("")
    }

  private def assertOpenAiReady(response: Json): Either[String, Unit] = {
    response.hcursor.downField("error").focus.filter(!_.isNull).map(_.noSpaces) match {
      case Some(error) => Left(error)
      case None =>
        val status = response.hcursor.get[String]("status").getOrElse("")
        if (status.nonEmpty && status != "completed") Left(s"OpenAI response did not complete: $status")
        else {
          val refused = response.hcursor.get[String]("refusal").toOption.exists(_.nonEmpty) ||
            response.hcursor.downField("output").values.toVector.flatten
              .flatMap(_.hcursor.downField("content").values.toVector.flatten)
              .exists(part => part.hcursor.get[String]("type").toOption.contains("refusal") || part.hcursor.get[String]("refusal").toOption.exists(_.nonEmpty))
          if (refused) Left("OpenAI response refused") else Right(())
        }
    }
  }

  private def receipt(provider: String, status: String, model: String, externalRunId: Option[String] = None, error: Option[String] = None): Json =
    Json.obj(
      "provider"      -> provider.asJson,
      "adapter"       -> provider.asJson,
      "status"        -> status.asJson,
      "externalRunId" -> externalRunId.asJson,
      "error"         -> error.asJson,
      "providerReceipt" -> Json.obj("model" -> model.asJson),
    )

  // ── Auto-push scheduler ───────────────────────────────────────────────────

  def startAuto(intervalMs: Long): Unit = {
    stopAuto()
    autoIntervalMs = intervalMs
    import scala.concurrent.duration._
    val delay = intervalMs.millis
    autoTimer.set(Some(system.scheduler.scheduleWithFixedDelay(delay, delay) { () =>
      if (pushInFlight.compareAndSet(false, true)) {
        doPush().onComplete { _ => pushInFlight.set(false) }
      }
    }))
  }

  def stopAuto(): Unit = {
    autoTimer.getAndSet(None).foreach(_.cancel())
  }

  def isAutoRunning: Boolean = autoTimer.get().isDefined

  // ── Push ──────────────────────────────────────────────────────────────────

  /** @param compact omit the machine results from the emitted step, as
    *   `POST /api/push {"compact": true}` asks for. Note this deliberately
    *   does not change what we ask the Reality Engine for: machineResults is
    *   what VectorAggregator gates the perceptual space and the mergeBatch on
    *   below, so requesting less would quietly change what a push *does*
    *   rather than what it reports.
    * @param only the caller's subset selector (RealityEngine_CI#367). Applied
    *   to the reply, for the same reason `compact` is: the Reality Engine
    *   filters `machineResults` by the selector like every other field, so
    *   forwarding it would hand `VectorAggregator.aggregate` a subset of the
    *   corpus's outputs and move the next InputSpaceVector. Measured on C++,
    *   which did forward it: 408 machines fed the aggregator unfiltered and 0
    *   fed it with a selector present.
    */
  /** The request's well-formed RE-Clock as {instance, lamport}, else null: the
    * causedBy a source write records (RealityEngine_CI#603). */
  private def presentedClock: akka.http.scaladsl.server.Directive1[Json] =
    optionalHeaderValueByName("RE-Clock").map { v =>
      v.flatMap { h =>
        com.realityengine.perception.clock.InstanceClock.parseHeader(h).map { lamport =>
          val inst = h.split(";", -1)(0).trim.stripPrefix("instance=")
          Json.obj("instance" -> Json.fromString(inst), "lamport" -> Json.fromLong(lamport))
        }
      }.getOrElse(Json.Null)
    }

  private var clonePrevious=Vector.empty[CloneComposition.Allocation]
  private val cloneDefinitionCache=scala.collection.mutable.Map.empty[String,Vector[CloneComposition.Rule]]
  private def cloneGet(path: String): Json = {
    val response=basicRequest.get(sttp.model.Uri.unsafeParse(realityEngineUrl+path)).response(asString).send(sttpBackend)
    if(!response.isSuccess)throw CloneComposition.Fault(502,s"clone lookup failed: ${response.code} $path")
    io.circe.parser.parse(response.body.toOption.getOrElse("")).getOrElse(throw CloneComposition.Fault(502,"invalid clone response"))
  }
  private def liveClones(definitions: Boolean): Vector[CloneComposition.Allocation] = {
    val cs=CloneComposition.allocations(cloneGet("/api/engine/clones"))
    if (!definitions) return cs
    val live=cs.map(_.key).toSet
    engine.synchronized {cloneDefinitionCache.filterInPlace((k,_)=>live(k))}
    val resolved=cs.map { c =>
      engine.synchronized(cloneDefinitionCache.get(c.key)) match {
        case Some(rules) => c.copy(rules=rules)
        case None =>
          val id=java.net.URLEncoder.encode(c.id,"UTF-8").replace("+","%20")
          val data=cloneGet(s"/api/machines/$id/export")
          val loaded=CloneComposition.withRules(c,data.hcursor.downField("machine").focus.filter(_.isObject).getOrElse(data))
          engine.synchronized {cloneDefinitionCache.update(c.key,loaded.rules)}
          loaded
      }
    }
    resolved
  }
  private def cloneResolved(body: Json): Either[(StatusCode,String),(Json,CompletionResolution.Target)] = try {
    val routed=if(body.hcursor.downField("cloneId").succeeded || body.hcursor.downField("generation").succeeded) {
      val cs=liveClones(false);val b=CloneComposition.completion(body,cs)
      b
    }else body
    resolveCompletion(routed).left.map(e=>(StatusCodes.NotFound,e)).map(t=>(routed,t))
  } catch {
    case e: CloneComposition.Fault => Left((StatusCode.int2StatusCode(e.status),e.message))
    case e: Exception => Left((StatusCodes.BadGateway,s"clone lookup failed: ${e.getMessage}"))
  }
  def doPush(compact: Boolean = false, only: Option[Json] = None): Future[PushResult] = Future {
    val clones=liveClones(true)

    val isre = com.realityengine.perception.isre.IsreRecorder.current
    val (vector, isreCells, isreFolds) = engine.synchronized {
      val live=clones.map(_.key).toSet;val prior=clonePrevious.map(_.key).toSet
      engine.getSources.foreach {
        case src: SensorSourceConfig if src.sensorId.startsWith("clone-completion:") && !live(src.sensorId.stripPrefix("clone-completion:")) => engine.removeSource(src.id)
        case _ =>
      }
      (clonePrevious++clones).filter(c=> !live(c.key) || !prior(c.key)).foreach(c=>engine.clearCloneBlock(c.block))

      // The push is the transition: record what this assembly resolved. A read
      // of /api/state assembles too, and must not count (§4.4b).
      val v = engine.assembleVector()
      engine.recordContention()
      // The step's ISRE composition, recorded once the RE answers (CI#603).
      if (isre.capture) (v, engine.composition, engine.foldsJson) else (v, Vector.empty, Vector.empty[Json])
    }
    val algoStr = MatchAlgorithm.asString(engine.matchAlgorithm)

    val bodyJson = Json.obj(
      "vector"                 -> vector.asJson,
      "cloneGenerations" -> CloneComposition.generations(clones),
      "matchAlgorithm"         -> algoStr.asJson,
      "includeMachineResults"  -> true.asJson,
      "includePerceptualSpace" -> true.asJson,
    ).noSpaces

    // Push directly to the Reality Engine — VB is a passive SSE observer, not in the path
    val request = basicRequest
      .post(uri"$realityEngineUrl/api/perceive")
      .contentType("application/json")
      .body(bodyJson)
      .response(asString)

    request.send(sttpBackend) match {
      case resp if resp.isSuccess =>
        engine.advance()
        com.realityengine.perception.clock.ParticipantClock.commitPush() // a completed push is the PE's commit (#600)
        val ts = System.currentTimeMillis()
        // `lastPush` is set below, once `parsed` holds the step — it is the
        // step object now, not this timestamp (SURFACE_SPEC.md, #407).

        // Semantic audit (SEMANTIC_AUDIT_CONTRACT.md): one re:PerceptionEvent
        // per active source whose region this push wrote into the universal
        // Reality Event, attributed to the upstream that produced it and
        // joined to the corpus ABox when the source names a machine.
        // The manifest's bases once per push, not once per source (#1167).
        val bases = SemanticMetrics.bases
        engine.getSources.filter(_.active).foreach { src =>
          val machineName = src match {
            case t: TestSourceConfig => Option(t.machineName).filter(_.nonEmpty)
            case _                   => None
          }
          val integration = src match {
            case s: SensorSourceConfig => s.origin.filter(_.nonEmpty).getOrElse("sensor")
            case _: TestSourceConfig   => "test"
            case _                     => "unattributed"
          }
          val base = machineName.flatMap(bases.get)
          SemanticMetrics.recordPerceptionEvent(integration, base.isDefined)
          recordSemanticAudit(Json.obj(
            "type"        -> "re:PerceptionEvent".asJson,
            "at"          -> ts.asJson,
            "sourceId"    -> src.id.asJson,
            "machineName" -> machineName.map(_.asJson).getOrElse(Json.Null),
            "machineIri"  -> base.map(b => s"$b#machine".asJson).getOrElse(Json.Null),
            "offset"      -> src.region.offset.asJson,
            "length"      -> src.region.length.asJson,
            "integration" -> integration.asJson,
          ))
        }

        val parsed = resp.body.toOption
          .flatMap(b => io.circe.parser.parse(b).toOption)
          .getOrElse(Json.Null)
        // The step itself, which carries its own `timestamp`, so the "when"
        // this field used to hold is still readable as `lastPush.timestamp`.
        lastPush.set(parsed)
        // The composition record: a stored message, a tick of its own, flushed
        // before the push is answered (CI#603).
        parsed.hcursor.downField("clock").focus.filter(_.isObject).foreach { reClock =>
          if (isre.capture)
            try engine.synchronized(isre.record(reClock, com.realityengine.perception.clock.ParticipantClock.event(), isreCells, isreFolds))
            catch { case e: Throwable =>
              System.err.println(s"ISRE composition capture stopped: ${e.getMessage}"); isre.capture = false }
        }

        // RE returns SimulationStep directly (perceptualSpace at top level).
        // Aggregate gated machine CES output vectors from machineResults into
        // the perceptual space before updating the persistent vector — this is
        // the PE-side gate that ensures machine outputs are explicitly merged
        // into the next InputSpaceVector before the next PE→RE→PE cycle.
        parsed.hcursor.get[Vector[Double]]("perceptualSpace") match {
          case Right(ps) if ps.nonEmpty =>
            val machineResults = parsed.hcursor.downField("machineResults").focus.getOrElse(Json.Null)
            val nextPs         = VectorAggregator.aggregate(ps, machineResults)
            engine.publishReply(CloneComposition.fold(nextPs,clones),
              OsreFold.cellsWithMachine(parsed, machineCorpus.get().foldOperator))
            engine.synchronized {clonePrevious=clones}
          case _ => engine.setOsreFoldCells(OsreFold.cellsWithMachine(parsed, machineCorpus.get().foldOperator))
        }
        // The OSRE cells this push produced, read before the reply is narrowed
        // (ARBITER_CONTRACT.md §4.4b).
        // Drop only redeployed machines from the binding cache; keep unchanged entries warm.
        observeCorpus(parsed)
        // Step k has committed: the mutation Sources inject here, before
        // ISRE(k+1) is presented (#972).
        injectMutations()
        // The step's K-line facts go to the frame starter, off the push path (#972).
        frameStarter.enqueue(parsed)

        // Consume the Reality Engine's mergeBatch; do not rebuild it.
        //
        // This used to `deepMerge` a locally reconstructed batch over the RE's,
        // which silently discarded the authoritative one. The RE composes that
        // batch at the end of the machine's atomic step — folded value, joined
        // governance, deprecation mark, provenance union — and emits it
        // unconditionally. Rebuilding it here from `machineResults` could only
        // ever produce a subset: `machineResults` carries no CES lifecycle data,
        // so the reconstruction could not express `deprecation` at all, and
        // Manager's trigger envelope reads that field
        // (perception-engine/backend/src/triggers/envelopeBuilder.ts).
        //
        // The C++ and LSP Perception Engines both read the RE's batch. This one
        // rebuilding it was the outlier, and it is the same defect shape as
        // RealityEngine_CI#154 one level up: the PE recomputing something the RE
        // is authoritative for, and losing information doing it.
        //
        // The reconstruction this used to keep, for an RE that sent no batch, is
        // gone with the catalog copy (option A, #972): every current RE sends one.
        val withMergeBatch = parsed
        // Narrowed after the aggregation and the dispatch/audit passes above,
        // so asking for less never means the engine did less — only that it
        // reported less. Before the redaction, because the selector is defined
        // in terms of machineResults: `selectedIds` resolves the caller's
        // machine *names* to this runtime's minted ids, and there is nowhere
        // else in the step those two are carried together.
        // Trigger dispatch reads the RE's batch -- after the aggregation, before
        // the reply is narrowed, so asking for less never means dispatching less.
        val created = triggerDispatcher.dispatchStep(withMergeBatch)
        if (created.nonEmpty) {
          dispatchLedger.updateAndGet(l => (l ++ created).takeRight(dispatchLedgerLimit))
          created.foreach { r =>
            val c = r.hcursor
            broadcast(Json.obj(
              "type"          -> "trigger.envelope.created".asJson,
              "envelopeId"    -> c.downField("envelopeId").focus.getOrElse(Json.Null),
              "correlationId" -> c.downField("correlationId").focus.getOrElse(Json.Null),
              "dispatchId"    -> c.downField("id").focus.getOrElse(Json.Null),
              "target"        -> c.downField("target").focus.getOrElse(Json.Null),
              "mode"          -> triggerDispatchMode.asJson
            ))
          }
        }
        val selected = PushRequest.applySelector(withMergeBatch, only)
        val stepJson = Some(
          if (compact) PushRequest.redactMachineResults(selected)
          else selected
        )

        val result = PushResult(
          success    = true,
          step       = stepJson,
          timestamp  = ts,
          globalStep = engine.globalStep,
          error      = None,
        )
        broadcastState()
        broadcast(Json.obj("type" -> "push-result".asJson).deepMerge(encodePushResult(result)))

        result

      case resp =>
        val msg = resp.body.fold(identity, identity)
        System.err.println(s"[doPush] Push failed (step ${engine.globalStep}): $msg")
        val result = PushResult(success = false, step = None, timestamp = System.currentTimeMillis(),
          globalStep = engine.globalStep, error = Some(msg))
        broadcast(Json.obj("type" -> "push-result".asJson).deepMerge(encodePushResult(result)))
        result
    }
  }(system.dispatchers.lookup("blocking-io-dispatcher")).recover {
    case e: Exception => PushResult(success=false,step=None,timestamp=System.currentTimeMillis(),globalStep=engine.globalStep,error=Some(e.getMessage))
  }(system.dispatcher)

  // ── Broadcast helpers ─────────────────────────────────────────────────────

  private def broadcastState(): Unit =
    broadcast(Json.obj(
      "type"  -> "state-update".asJson,
      "state" -> encodeEngineState(engine.getState(lastPush.get(), AutoConfig(isAutoRunning, autoIntervalMs))),
    ))

  /** Send an event to every /ws and /api/events client.
   *
   *  By name, and built only when a client is connected: a push broadcasts
   *  the engine state and the whole push result, and building and
   *  serializing them for nobody was up to 16% of the PE's CPU per push at
   *  1,002 machines (RealityEngine_CI#1167). An event with no listener is
   *  dropped, as the WebSocket actor always did; the SSE hub used to buffer
   *  up to 17 of them for whichever client connected next, which replayed
   *  stale events to it (C++ and LSP send a new client only what follows). */
  private def broadcast(json: => Json): Unit = {
    val ws  = WsBroadcastActor.connectedClients.get() > 0
    val sse = sseSubscribers.get() > 0
    if (ws || sse) {
      val event = json
      if (ws)  broadcastActor ! WsBroadcastActor.BroadcastMsg(event.noSpaces)
      if (sse) ssePEQueue.offer(event)
    }
    ()
  }

  private def saveAndBroadcast(): Future[Unit] = Future {
    // getSources, deliberately: the store caches the *stored* flag. Persisting
    // the reported one would make a read mutate state — a sensor whose TTL
    // happened to lapse during a save would come back from the store demoted,
    // and the demotion would outlive the restart that reset it.
    store.save(engine.getSources)
    broadcastState()
  }(system.dispatchers.lookup("blocking-io-dispatcher"))

  private def resetAndBroadcast(): Unit = {
    engine.reset()
    lastPush.set(Json.Null)
    broadcastState()
  }

  // ── Routes ────────────────────────────────────────────────────────────────

  val routes: Route = AuditLogger.directive(auditCfg) { concat(

    // ── The PE's participant clock (RealityEngine_CI#600) ───────────────────
    // {instance, lamport, commit, step} at the newest completed push: commit
    // counts completed pushes and step is the globalStep.
    path("api" / "clock") {
      get { complete(com.realityengine.perception.clock.ParticipantClock.json(engine.globalStep)) }
    },

    // ── Health ──────────────────────────────────────────────────────────────
    path("api" / "health") {
      // The ISRE composition store's budget warnings, when there are any.
      get { complete {
        val w = com.realityengine.perception.isre.IsreRecorder.current.store.healthWarnings
        Json.fromFields(List(
          "status"    -> "healthy".asJson,
          "timestamp" -> System.currentTimeMillis().asJson,
          "version"   -> "1.0.0".asJson
        ) ++ (if (w.nonEmpty) List("warnings" -> w.asJson) else Nil))
      } }
    },

    // ── State ───────────────────────────────────────────────────────────────
    path("api" / "state") {
      get { complete(engine.getState(lastPush.get(), AutoConfig(isAutoRunning, autoIntervalMs))) }
    },

    // ── Prometheus metrics (PE_METRICS_CONTRACT.md) ────────────────────────
    // The semantic_* block must stay byte-identical across PE runtimes after
    // normalizing the runtime label; SemanticMetrics owns the exact wording.
    path("api" / "metrics") {
      get {
        complete(HttpEntity(ContentTypes.`text/plain(UTF-8)`,
          SemanticMetrics.render(
            sources            = engine.getSources.length,
            globalStep         = engine.globalStep,
            vectorSize         = engine.vectorDimension,
            // The metric stays a timestamp; it now reads the one inside the step.
            lastPushMs         = lastPush.get().hcursor.get[Long]("timestamp").getOrElse(0L),
            auditBufferRecords = semanticAudit.synchronized(semanticAudit.size()),
          ) + SemanticMetrics.renderMqtt(mqttBridgeRef.get())))
      }
    },

    // ── Semantic audit trail (SEMANTIC_AUDIT_CONTRACT.md, milestone M5) ────
    path("api" / "audit" / "semantics") {
      get { parameters("limit".as[Int].withDefault(100)) { limit =>
        val bounded = math.max(0, math.min(limit, semanticAuditCapacity))
        val records = {
          import scala.jdk.CollectionConverters._
          semanticAudit.synchronized(semanticAudit.asScala.toVector).takeRight(bounded)
        }
        complete(Json.obj("records" -> Json.arr(records: _*), "count" -> records.length.asJson))
      } }
    },

    // ── Push ────────────────────────────────────────────────────────────────
    path("api" / "push") {
      post {
        // extractStrictEntity, not entity(as[...]): no unmarshaller is
        // involved, so this cannot be captured by implicit scope. It reads
        // the bytes whatever the content type, and an absent body is simply
        // empty — which matters because this route took no entity at all
        // before, so callers post empty bodies and non-JSON content types.
        //
        // as[String] looks like the obvious choice and is a trap here:
        // FailFastCirceSupport._ is imported at the top of this file and
        // supplies a FromEntityUnmarshaller for any Decoder, so as[String]
        // resolves to "decode a JSON string" and answers a JSON *object*
        // with 400 "Got value '{"compact":true}' with wrong type, expecting
        // string" — rejecting exactly the request it was added to read.
        extractStrictEntity(3.seconds) { strict =>
          val raw = strict.data.utf8String
          onComplete(doPush(PushRequest.compactFrom(raw), PushRequest.onlyFrom(raw))) {
            case Success(r) =>
              val id     = s"push-${System.currentTimeMillis()}-${java.util.UUID.randomUUID().toString.take(8)}"
              val record = r.asJson.deepMerge(Json.obj("id" -> id.asJson))
              pushHistory.updateAndGet(h => (h :+ record).takeRight(pushHistoryLimit))
              complete(record)
            case Failure(e) => complete(StatusCodes.InternalServerError ->
              Json.obj("error" -> e.getMessage.asJson))
          }
        }
      }
    },
    path("api" / "push" / Segment) { id =>
      get {
        pushHistory.get().find(_.hcursor.get[String]("id").toOption.contains(id)) match {
          case Some(r) => complete(r)
          case None    => complete(StatusCodes.NotFound ->
            Json.obj("error" -> s"Push record $id not found".asJson))
        }
      }
    },

    // ── Auto start/stop ──────────────────────────────────────────────────────
    path("api" / "auto" / "start") {
      post { entity(as[Json]) { body =>
        val ms = body.hcursor.get[Long]("intervalMs").getOrElse(1000L)
        val interval = if (ms > 0) ms else 1000L
        startAuto(interval)
        complete(Json.obj("success" -> true.asJson, "intervalMs" -> interval.asJson))
      }}
    },
    path("api" / "auto" / "stop") {
      post {
        stopAuto()
        complete(Json.obj("success" -> true.asJson))
      }
    },

    // ── Config ──────────────────────────────────────────────────────────────
    path("api" / "config") {
      patch { entity(as[Json]) { body =>
        // The ISRE composition controls (RealityEngine_CI#603): validated
        // before anything changes, so a refused request changes nothing.
        val isre     = com.realityengine.perception.isre.IsreRecorder.current
        val capture  = body.hcursor.downField("isreCapture").focus.filterNot(_.isNull)
        val maxBytes = body.hcursor.downField("isreStoreMaxBytes").focus.filterNot(_.isNull)
        def whole(j: Json) = j.asNumber.map(_.toDouble).exists(d => d >= 0 && d <= 9007199254740991.0 && d == math.floor(d))
        def ok = Json.obj("success" -> true.asJson,
          "matchAlgorithm" -> MatchAlgorithm.asString(engine.matchAlgorithm).asJson,
          "isreCapture" -> isre.capture.asJson, "isreStoreMaxBytes" -> isre.storeMaxBytes.asJson,
          "frameStarter" -> frameStarter.roleNow.asJson, "frameOracle" -> frameStarter.oracleNow,
          "frameSelect" -> frameStarter.selectJson)
        // The frame starter (#972): applied first, so a refusal changes nothing.
        val starterField = body.hcursor.downField("frameStarter").focus.filterNot(_.isNull)
        val oracleField  = body.hcursor.downField("frameOracle").focus.filterNot(_.isNull)
        val selectField  = body.hcursor.downField("frameSelect").focus.filterNot(_.isNull)
        val selectParsed = selectField.map(frameStarter.parseSelect)
        val starterRefused =
          if (selectParsed.exists(_.isEmpty)) Some(400 -> "frameSelect requires an array of {machine, sequence?}")
          else {
            selectParsed.flatten.foreach(frameStarter.setSelect)
            if (starterField.isEmpty && oracleField.isEmpty) None else frameStarter.set(starterField, oracleField)
          }
        def applyIsre(): Unit = {
          capture.flatMap(_.asBoolean).foreach(isre.capture = _)
          maxBytes.flatMap(_.asNumber).foreach { n =>
            isre.storeMaxBytes = n.toDouble.toLong
            isre.store.refreshWarnings(isre.storeMaxBytes)
          }
        }
        val algo = body.hcursor.get[String]("matchAlgorithm")
        if (starterRefused.nonEmpty)
          complete(StatusCode.int2StatusCode(starterRefused.get._1) -> Json.obj("error" -> starterRefused.get._2.asJson))
        else if (capture.exists(!_.isBoolean))
          complete(StatusCodes.BadRequest -> Json.obj("error" -> "isreCapture requires a boolean".asJson))
        else if (maxBytes.exists(j => !whole(j)))
          complete(StatusCodes.BadRequest ->
            Json.obj("error" -> "isreStoreMaxBytes requires a whole number in [0, 9007199254740991]".asJson))
        else if (algo.exists(s => s != "gte" && s != "equals"))
          complete(StatusCodes.BadRequest ->
            Json.obj("error" -> s"""matchAlgorithm must be "gte" or "equals"""".asJson))
        else if (capture.contains(Json.True) && isre.taxonomy.isEmpty)
          complete(StatusCodes.Conflict -> Json.obj("error" ->
            s"isreCapture requires re-source-kinds/${com.realityengine.perception.isre.Isre.TaxonomyVersion} in the corpus".asJson))
        else algo match {
          case Right(s) =>
            engine.setMatchAlgorithm(MatchAlgorithm.fromString(s))
            applyIsre()
            onComplete(saveAndBroadcast()) { _ => complete(ok) }
          case Left(_) =>
            applyIsre()
            complete(ok)
        }
      }}
    },

    // ── The frame starter (SURFACE_SPEC "Frame starter", #972) ──────────────
    path("api" / "frames" / "started") {
      get { complete(frameStarter.startedJson) }
    },
    path("api" / "frames" / "requests") {
      post { entity(as[Json]) { body =>
        val (status, answer) = frameStarter.request(body)
        complete(StatusCode.int2StatusCode(status) -> answer)
      }}
    },

    // ── The PE half of K-lines (CI#603; SURFACE_SPEC "Routes (PE)") ─────────
    path("api" / "isre-composition" / "stats") {
      get { complete(com.realityengine.perception.isre.IsreRecorder.current.stats) }
    },
    path("api" / "isre-composition" / "export") {
      post { entity(as[Json]) { body =>
        val from = body.hcursor.get[Double]("from").map(_.toLong).getOrElse(0L)
        val to   = body.hcursor.get[Double]("to").map(_.toLong).getOrElse(-1L)
        val bundle = engine.synchronized(com.realityengine.perception.isre.IsreRecorder.current.exportBundle(from, to))
        complete(HttpResponse(entity = HttpEntity(
          akka.http.scaladsl.model.MediaType.applicationWithFixedCharset("x-ndjson", akka.http.scaladsl.model.HttpCharsets.`UTF-8`).toContentType,
          bundle)))
      }}
    },
    path("api" / "isre-composition") {
      get { parameters("from".optional, "to".optional, "limit".optional) { (f, t, l) =>
        def whole(v: Option[String], d: Long): Option[Long] = v.filter(_.nonEmpty) match {
          case None => Some(d)
          case Some(x) if x.forall(_.isDigit) && x.length <= 18 => Some(x.toLong)
          case _ => None
        }
        (whole(f, 0L), whole(t, -1L), whole(l, 100L)) match {
          case (Some(from), Some(to), Some(limit)) =>
            complete(engine.synchronized(com.realityengine.perception.isre.IsreRecorder.current.list(from, to, limit.toInt)))
          case _ =>
            complete(StatusCodes.BadRequest -> Json.obj("error" -> "from, to and limit are non-negative integers".asJson))
        }
      }}
    },

    // ── Reset ───────────────────────────────────────────────────────────────
    // clearAudit — opt-in, default false (SURFACE_SPEC.md; RealityEngine_CI#1025).
    // Absent or false, the dispatch and localAI ledgers survive the reset; true
    // clears both. extractStrictEntity allows bodyless POSTs without rejection.
    path("api" / "reset") {
      post {
        parameter("clearAudit".?) { clearQueryRaw =>
          extractStrictEntity(3.seconds) { strict =>
            val clearQuery = clearQueryRaw.map(v => v.equalsIgnoreCase("true") || v == "1")
            val raw = strict.data.utf8String
            val clearBody = io.circe.parser.parse(raw).toOption.flatMap { json =>
              val c = json.hcursor.downField("clearAudit")
              c.as[Boolean].toOption.orElse(
                c.as[String].toOption.map(v => v.equalsIgnoreCase("true") || v == "1")
              )
            }
            val clearAudit = clearQuery.orElse(clearBody).getOrElse(false)
            resetAndBroadcast()
            if (clearAudit) {
              dispatchLedger.set(Vector.empty)
              localAiLedger.set(Vector.empty)
            }
            complete(Json.obj(
              "success"      -> true.asJson,
              "auditCleared" -> clearAudit.asJson
            ))
          }
        }
      }
    },

    // ── Sources ─────────────────────────────────────────────────────────────
    path("api" / "sources") {
      concat(
        // reportedSources, not getSources: `active` is derived at every read as
        // `stored AND validated`, so an expired sensor stops advertising itself
        // as live the moment its TTL lapses rather than at the next reset
        // (RealityEngine_CI#175). The stored flag is untouched by the read.
        get { complete(Json.obj("sources" -> engine.reportedSources.asJson)) },
        post { entity(as[SourceConfig]) { config =>
          // Idempotent for sensor sources: if a sensor with the same sensorId already
          // exists (e.g. from the persisted volume after a non-fresh restart), return it
          // rather than creating a duplicate with a new UUID.
          val existing: Option[SourceConfig] = config match {
            case s: SensorSourceConfig => engine.findSensorBySensorId(s.sensorId)
            case _                     => None
          }
          existing match {
            case Some(src) =>
              complete(StatusCodes.OK -> Json.obj("source" -> engine.reported(src).asJson))
            case None =>
              // A caller may not assert a sensor into activity it has not
              // earned. Registration declares a source completely and inactive
              // (RealityEngine_CI#163 point 2a); activity is earned by the
              // first value (point 2b). The integration paths already honour
              // this — they go through declareSource — but POST /api/sources
              // reaches addSource directly, which is a constructor and takes
              // the flag it is given. So an external caller could do what no
              // integration could (RealityEngine_CI#199).
              //
              // Derived, not forced to false: a create that carries a live
              // lastValue/lastUpdated still comes out active, which is the
              // MQTT auto-provision and signal-ingest shape and is what C++
              // does in add_source.
              val src = engine.addSource(engine.deriveSensorActivity(config, System.currentTimeMillis()))
              onComplete(saveAndBroadcast()) { _ =>
                complete(StatusCodes.OK -> Json.obj("source" -> engine.reported(src).asJson))
              }
          }
        }}
      )
    },

    // STT contention (ARBITER_CONTRACT.md §4.4b): contended cells of the last
    // push assembly and cumulative per-source counters.
    path("api" / "sources" / "contention") {
      get {
        complete(engine.contentionJson)
      }
    },

    path("api" / "sources" / Segment) { id =>
      concat(
        patch { entity(as[Json]) { body =>
          if (body.hcursor.downField("reconcileExpired").succeeded) {
            if (engine.getSource(id).isEmpty) complete(StatusCodes.NotFound -> Json.obj("error" -> "Source not found".asJson))
            else {
              val retired = if (body.asObject.exists(_.size == 1))
                engine.reconcileExpiredSource(id, body.hcursor.downField("reconcileExpired").focus.get) else None
              retired match {
                case None => complete(StatusCodes.Conflict -> Json.obj("error" -> "Source reconciliation precondition failed".asJson))
                case Some(source) => onComplete(saveAndBroadcast()) { _ =>
                  complete(Json.obj("source" -> engine.reported(source).asJson, "reconciliation" -> Json.obj(
                    "version" -> 1.asJson, "scope" -> "SOURCE_REGION".asJson, "cacheFence" -> true.asJson, "sensorWritesReplayed" -> 0.asJson)))
                }
              }
            }
          } else {
          engine.getSource(id) match {
            case None =>
              complete(StatusCodes.NotFound -> Json.obj("error" -> "Source not found".asJson))
            case Some(existing) =>
              // Merge patch fields onto existing. A PATCH is a registration path
              // like POST and gets the same rule: activation is earned, so
              // `{"active": true}` on a sensor that has never reported stores
              // false. Without it "All On" stored unfed sensors active; the read
              // still reported them inactive (it validates), but assembly uses
              // the stored flag, so each wrote zeros over its lane's seed — a
              // 2-1 split against cpp and lsp on every localAI lane
              // (RealityEngine_CI tree-to-pe-manager-equivalence).
              val merged = engine.deriveSensorActivity(mergeSourcePatch(existing, body), System.currentTimeMillis())
              // The patch merges onto the *stored* source (engine.getSource) and
              // the response reports the *validated* one — a PATCH must be able
              // to set a flag the read then declines to report, not have a stale
              // reported value fed back into storage.
              engine.updateSource(id, merged) match {
                case None =>
                  complete(StatusCodes.NotFound -> Json.obj("error" -> "Source not found".asJson))
                case Some(updated0) =>
                  // Activation is earned; deactivation is not. updateSource
                  // derives a sensor's flag from value liveness and ignores what
                  // the caller asked for, which is right for activation — no
                  // caller may assert a sensor into activity it has not earned
                  // (RealityEngine_CI#199). Applied to deactivation too it would
                  // silently drop an explicit `"active": false` and leave a live
                  // sensor with no way to be paused (RealityEngine_CPP#43).
                  //
                  // Honour the clear, and only the clear. Telling "asked for
                  // false" from "field absent" needs the request body, not the
                  // merged SourceConfig, which is why this reads the JSON.
                  val asksForDeactivation =
                    body.hcursor.get[Boolean]("active").toOption.contains(false)
                  val updated =
                    if (asksForDeactivation && engine.deactivateSource(id))
                      engine.getSource(id).getOrElse(updated0)
                    else updated0
                  onComplete(saveAndBroadcast()) { _ =>
                    complete(Json.obj("source" -> engine.reported(updated).asJson))
                  }
              }
          }
          }
        }},
        delete {
          if (engine.removeSource(id)) {
            onComplete(saveAndBroadcast()) { _ =>
              complete(Json.obj("success" -> true.asJson))
            }
          } else {
            complete(StatusCodes.NotFound -> Json.obj("error" -> "Source not found".asJson))
          }
        },
      )
    },

    // ── Sensor push ──────────────────────────────────────────────────────────
    path("api" / "sensors" / Segment) { sensorId =>
      post { presentedClock { causedBy => entity(as[Json]) { body =>
        body.hcursor.get[Vector[Double]]("values") match {
          case Left(_) =>
            complete(StatusCodes.BadRequest -> Json.obj("error" -> "values must be an array".asJson))
          case Right(values) =>
            if (engine.updateSensorValue(sensorId, values, causedBy)) {
              broadcastState()
              complete(Json.obj("success" -> true.asJson,
                "sensorId"  -> sensorId.asJson,
                "timestamp" -> System.currentTimeMillis().asJson))
            } else {
              complete(StatusCodes.NotFound ->
                Json.obj("error" -> s"""No sensor source with sensorId "$sensorId"""".asJson))
            }
        }
      }}}
    },

    // ── Machine proxy ────────────────────────────────────────────────────────
    path("api" / "machines" / Segment / "mutation") { key => post { entity(as[Json]) { body =>
      val (status, answer) = acceptMutation(key, body)
      complete(StatusCodes.getForKey(status).getOrElse(StatusCodes.custom(status, "")) -> answer)
    } } },
    path("api" / "machines") {
      get {
        val req = basicRequest.get(uri"$realityEngineUrl/api/machines").response(asString)
        req.send(sttpBackend) match {
          case resp if resp.isSuccess =>
            val json = resp.body.toOption
              .flatMap(b => io.circe.parser.parse(b).toOption)
              .getOrElse(Json.Null)
            complete(json)
          case resp =>
            complete(StatusCodes.BadGateway ->
              Json.obj("error" -> resp.body.fold(identity, identity).asJson))
        }
      }
    },

    // ── SSE events endpoint — parity with /api/events on LSP/CPP ────────────
    path("api" / "events") {
      get {
        complete(ssePEBroadcast
          .watchTermination() { (mat, done) =>
            sseSubscribers.incrementAndGet()
            done.onComplete(_ => sseSubscribers.decrementAndGet())(system.dispatcher)
            mat
          }
          .map(json => ServerSentEvent(json.noSpaces))
          .keepAlive(15.seconds, () => ServerSentEvent.heartbeat))
      }
    },

    // ── Dispatch ledger ───────────────────────────────────────────────────────
    // Shapes settled 3-of-3 in RealityEngine_CI SURFACE_SPEC.md, "Dispatch
    // surface shapes". The record contents still differ until this runtime has
    // a dispatcher (#149); the wrappers and PATCH semantics agree now.
    path("api" / "dispatch" / "ledger") {
      get { complete(Json.obj(
        "enabled" -> triggersEnabled.asJson,
        "mode"    -> triggerDispatchMode.asJson,
        "records" -> Json.arr(dispatchLedger.get(): _*)
      )) }
    },
    path("api" / "dispatch" / "records" / Segment / "replay") { id =>
      post {
        entity(as[Option[Json]]) { bodyOpt =>
          val freshIds = bodyOpt.flatMap(_.hcursor.get[Boolean]("freshIds").toOption).getOrElse(false)
          dispatchLedger.get().find(_.hcursor.get[String]("id").toOption.contains(id)) match {
            case None => complete(StatusCodes.NotFound -> Json.obj("error" -> "Dispatch record not found".asJson))
            case Some(original) =>
              val replay = TriggerDispatcher.replayRecord(original, freshIds, System.currentTimeMillis(), TriggerDispatcher.defaultId)
              dispatchLedger.updateAndGet(l => (l :+ replay).takeRight(dispatchLedgerLimit))
              triggerDispatcher.noteReplay()
              val r = replay.hcursor
              broadcast(Json.obj(
                "type"          -> "trigger.envelope.created".asJson,
                "envelopeId"    -> r.downField("envelopeId").focus.getOrElse(Json.Null),
                "correlationId" -> r.downField("correlationId").focus.getOrElse(Json.Null),
                "dispatchId"    -> r.downField("id").focus.getOrElse(Json.Null),
                "target"        -> r.downField("target").focus.getOrElse(Json.Null),
                "mode"          -> "replay".asJson,
                "replayOf"      -> id.asJson
              ))
              complete(Json.obj("success" -> true.asJson, "record" -> replay,
                                "replayOf" -> id.asJson, "freshIds" -> freshIds.asJson))
          }
        }
      }
    },
    path("api" / "dispatch" / "records" / Segment) { id =>
      concat(
        get {
          dispatchLedger.get().find(_.hcursor.get[String]("id").toOption.contains(id)) match {
            case Some(r) => complete(Json.obj("record" -> r))
            case None    => complete(StatusCodes.NotFound -> Json.obj("error" -> "Dispatch record not found".asJson))
          }
        },
        patch { entity(as[Json]) { body =>
          if (!body.isObject) complete(StatusCodes.BadRequest -> Json.obj("error" -> "dispatch update body must be a JSON object".asJson))
          else {
            val now = System.currentTimeMillis()
            val updated = dispatchLedger.updateAndGet(_.map { r =>
              if (r.hcursor.get[String]("id").toOption.contains(id)) PerceptionRoutes.patchDispatchRecord(r, body, now) else r
            })
            updated.find(_.hcursor.get[String]("id").toOption.contains(id)) match {
              case Some(r) =>
                broadcast(Json.obj(
                  "type"       -> "dispatch.record.updated".asJson,
                  "dispatchId" -> id.asJson,
                  "status"     -> r.hcursor.downField("status").focus.getOrElse(Json.Null),
                  "target"     -> r.hcursor.downField("target").focus.getOrElse(Json.Null),
                  "attempts"   -> r.hcursor.downField("attempts").focus.getOrElse(Json.fromInt(0)),
                  "timestamp"  -> now.asJson
                ))
                complete(Json.obj("success" -> true.asJson, "record" -> r))
              case None => complete(StatusCodes.NotFound -> Json.obj("error" -> "Dispatch record not found".asJson))
            }
          }
        } }
      )
    },

    // ── Integrations ─────────────────────────────────────────────────────────
    path("api" / "integrations" / "status") {
      get { complete(integrationsStatusJson) }
    },
    path(".well-known" / "agent-card.json") {
      get {
        optionalHeaderValueByName("Host") { hostOpt =>
          val baseUrl = hostOpt.filter(_.nonEmpty).map(h => s"https://$h")
          complete(a2aService.agentCard(baseUrl))
        }
      }
    },
    path("a2a") {
      post {
        extractRequest { req =>
          entity(as[Json]) { body =>
            val hdrs = req.headers.map(h => h.lowercaseName -> h.value).toMap
            val (st, resBody) = a2aService.handleRpc(
              hdrs,
              body,
              updateDispatchStatus,
              (_, _) => (),
              (vals, ext, origin) => {
                engine.registerA2AIngressSource(vals, ext, origin.originInstance, origin.foreignOrigin)
              },
            )
            completeA2a(st, resBody)
          }
        }
      }
    },
    path("api" / "integrations" / "a2a" / "status") {
      get { complete(a2aService.statusJson()) }
    },
    path("api" / "integrations" / "a2a" / "asks") {
      get {
        parameter("status".optional) { stFilter =>
          complete(a2aService.listAsks(stFilter))
        }
      }
    },
    path("api" / "integrations" / "a2a" / "asks" / Segment) { askId =>
      post {
        entity(as[Json]) { body =>
          val (st, resBody) = a2aService.resolveAsk(askId, body, updateDispatchStatus)
          completeA2a(st, resBody)
        }
      }
    },
    path("api" / "integrations" / "completions") {
      post { entity(as[Json]) { body =>
        cloneResolved(body) match {
          case Left((status,err)) =>
            complete(status -> Json.obj("error" -> err.asJson))
          case Right((body,target)) =>
            // The record ingestResolved returns is what the Ollama and OpenAI
            // dispatch routes embed; this route answers with the completion
            // envelope C++ and LSP return (RealityEngine_Scala#162).
            // The completion's clock and causedBy (RealityEngine_CI#600).
            val (_, reply) = commitWithClock(body, target, PerceptionRoutes.dispatchClockFor(body, dispatchLedger.get()))
            onComplete(saveAndBroadcast()) { _ =>
              complete(reply)
            }
        }
      } }
    },

    // ── Ollama ───────────────────────────────────────────────────────────────
    path("api" / "integrations" / "ollama" / "status") {
      get {
        val (reachable, respBody) = probeHttp(s"$ollamaBaseUrl/api/tags")
        val models = if (reachable)
          io.circe.parser.parse(respBody).toOption
            .flatMap(_.hcursor.downField("models").as[Vector[Json]].toOption)
            .getOrElse(Vector.empty)
        else Vector.empty
        complete(Json.obj(
          "enabled"    -> true.asJson,
          "configured" -> true.asJson,
          "baseUrl"    -> ollamaBaseUrl.asJson,
          "model"      -> ollamaModel.asJson,
          "completionSourceMappingId" -> ollamaCompletionSourceMappingId.asJson,
          "reachable"  -> reachable.asJson,
          "models"     -> Json.arr(models: _*)
        ))
      }
    },
    path("api" / "integrations" / "ollama" / "dispatch") {
      post { entity(as[Json]) { body =>
        // The record the request names (dispatchId, or its id alias), taken before
        // the provider is asked, as C++ snapshots it: a slow model must not let the
        // ledger ring evict it and commit without its clock (RealityEngine_CI#916).
        val requestedId = body.hcursor.get[String]("dispatchId").toOption
          .orElse(body.hcursor.get[String]("id").toOption).map(_.trim).filter(_.nonEmpty)
        val dispatchRecord = PerceptionRoutes.dispatchRecordFor(body, dispatchLedger.get())
        if (requestedId.isDefined && dispatchRecord.isEmpty)
          complete(StatusCodes.NotFound -> Json.obj("error" -> "Dispatch record not found".asJson))
        else {
        val model           = body.hcursor.get[String]("model").getOrElse(ollamaModel)
        val sourceMappingId = body.hcursor.get[String]("sourceMappingId").getOrElse(ollamaCompletionSourceMappingId)
        val mapping         = sourceMappings.get(sourceMappingId)
        val agentId         = PerceptionRoutes.completionAgent(dispatchRecord, body, "ollama")
        if (sourceMappingId.nonEmpty && mapping.isEmpty)
          complete(StatusCodes.NotFound -> Json.obj("error" -> s"""Unknown sourceMappingId "$sourceMappingId"""".asJson))
        else {
        val supportsStructured = ollamaSupportsStructuredOutput(model)
        val formatJson = body.hcursor.get[Boolean]("formatJson").getOrElse(supportsStructured)
        // No `format` to constrain the reply: say what it must contain, in the prompt.
        val systemPrompt = "Return one JSON object matching the configured RealityEngine source mapping." +
          (if (formatJson) "" else completionContractPrompt(mapping))
        val messages = body.hcursor.downField("messages").as[Json].getOrElse(Json.arr(
          Json.obj("role" -> "system".asJson, "content" -> systemPrompt.asJson),
          Json.obj("role" -> "user".asJson, "content" -> body.hcursor.get[String]("prompt").getOrElse("Produce a provider completion.").asJson),
        ))
        // Reasoning adds nothing to filling in named fields and made replies slower and
        // less reliable on the models that cannot take `format` (nemotron-3-nano: 8/8
        // valid at 0.4 s with thinking off, 6/8 at 2-8 s on).
        val reqFields  = List("model" -> model.asJson, "messages" -> messages) ++
          (if (formatJson) List("format" -> "json".asJson) else Nil) ++
          (if (supportsStructured) Nil else List("think" -> false.asJson)) ++
          List("stream" -> false.asJson)
        val reqBody  = Json.obj(reqFields: _*).noSpaces
        try {
          val resp = basicRequest
            .post(uri"$ollamaBaseUrl/api/chat")
            .contentType("application/json")
            .body(reqBody)
            .response(asString)
            .send(sttpBackend)
          if (resp.isSuccess) {
            val parsed  = resp.body.toOption.flatMap(b => io.circe.parser.parse(b).toOption).getOrElse(Json.Null)
            val content = parsed.hcursor.downField("message").get[String]("content").getOrElse("")
            val cJson   = io.circe.parser.parse(content).toOption.getOrElse(Json.Null)
            commitDispatchCompletion("ollama", agentId, sourceMappingId, body, cJson, mapping,
                Json.obj("model" -> model.asJson, "content" -> content.asJson),
                dispatchRecord) match {
              case Right((committed, record, completion)) =>
                complete(Json.obj(
                  "success" -> true.asJson,
                  "provider" -> "ollama".asJson,
                  "content" -> content.asJson,
                  "completionCommitted" -> committed.asJson,
                  "record" -> record,
                  "completion" -> completion,
                  "receipt" -> receipt("ollama", "sent", model, parsed.hcursor.get[String]("created_at").toOption),
                ))
              case Left(error) =>
                complete(StatusCodes.BadGateway -> Json.obj(
                  "success" -> false.asJson,
                  "provider" -> "ollama".asJson,
                  "error" -> error.asJson,
                  "receipt" -> receipt("ollama", "failed", model, error = Some(error)),
                ))
            }
          } else {
            complete(StatusCodes.BadGateway -> Json.obj("error" -> resp.body.fold(identity, identity).asJson))
          }
        } catch { case e: Exception =>
          complete(StatusCodes.ServiceUnavailable -> Json.obj("error" -> e.getMessage.asJson))
        }
        }
        }
      } }
    },

    // ── OpenAI ───────────────────────────────────────────────────────────────
    path("api" / "integrations" / "openai" / "status") {
      // Asks {baseUrl}/models with or without a key (RealityEngine_CI#692).
      // `enabled` and `configured` meant "a key is set"; the route no longer
      // needs one, so they are true, and the key is reported as hasApiKey and
      // keyConfigured.
      get {
        val (reachable, models, error) =
          try {
            val req = basicRequest.get(uri"$openAiBaseUrl/models").response(asString)
            val resp = openAiApiKey.fold(req)(k => req.header("Authorization", s"Bearer $k")).send(sttpBackend)
            val parsed = resp.body.toOption.flatMap(b => io.circe.parser.parse(b).toOption).getOrElse(Json.Null)
            val err = parsed.hcursor.downField("error").focus.filter(_.isObject)
            if (resp.isSuccess && err.isEmpty) (true, parsed, Json.Null)
            else (false, parsed, err.getOrElse(resp.body.fold(identity, identity).asJson))
          } catch { case e: Exception => (false, Json.Null, String.valueOf(e.getMessage).asJson) }
        complete(Json.obj(
          "enabled"       -> true.asJson,
          "configured"    -> true.asJson,
          "baseUrl"       -> openAiBaseUrl.asJson,
          "model"         -> openAiModel.asJson,
          "hasApiKey"     -> openAiApiKey.isDefined.asJson,
          "keyConfigured" -> openAiApiKey.isDefined.asJson,
          "completionSourceMappingId" -> openAiCompletionSourceMappingId.asJson,
          "reachable"     -> reachable.asJson,
          "models"        -> models,
          "error"         -> error,
          "dispatchEndpoint" -> "/api/integrations/openai/dispatch".asJson
        ))
      }
    },
    path("api" / "integrations" / "openai" / "dispatch") {
      post { entity(as[Json]) { body =>
        PerceptionRoutes.validateOpenAiDispatch(body) match {
          case Left(err) =>
            complete(StatusCodes.BadRequest -> Json.obj("error" -> err.asJson))
          case Right((maybeDispatchId, maybeInput)) =>
            // The record the request names (dispatchId, or its `id` alias, trimmed),
            // which the in-PE commit names in turn (RealityEngine_CI#916).
            // One snapshot, taken before the provider is asked, serves both the input
            // and the commit; a named record the ledger does not hold is refused
            // even when the body brings its own input, as C++ refuses it.
            val dispatchRecord = maybeDispatchId.flatMap(id =>
              dispatchLedger.get().find(_.hcursor.get[String]("id").toOption.contains(id)))
            val resolvedInput: Either[String, String] =
              if (maybeDispatchId.isDefined && dispatchRecord.isEmpty) Left("Dispatch record not found")
              else Right(maybeInput.getOrElse(dispatchRecord.get.noSpaces))
            resolvedInput match {
              case Left(notFound) =>
                complete(StatusCodes.NotFound -> Json.obj("error" -> notFound.asJson))
              case Right(input) =>
                val model           = body.hcursor.get[String]("model").getOrElse(openAiModel)
                val sourceMappingId = body.hcursor.get[String]("sourceMappingId").getOrElse(openAiCompletionSourceMappingId)
                val mapping         = sourceMappings.get(sourceMappingId)
                val agentId         = PerceptionRoutes.completionAgent(dispatchRecord, body, "openai")
                if (sourceMappingId.nonEmpty && mapping.isEmpty)
                  complete(StatusCodes.NotFound -> Json.obj("error" -> s"""Unknown sourceMappingId "$sourceMappingId"""".asJson))
                else {
                val reqBody = PerceptionRoutes.openAiPayload(
                  body, model, input, sourceMappingId, agentId,
                  textFormat = openAiTextFormat(mapping),
                  contract = completionContractPrompt(mapping),
                ).noSpaces
                try {
                  val req = basicRequest.post(uri"$openAiBaseUrl/responses")
                  val resp = openAiApiKey.fold(req)(k => req.header("Authorization", s"Bearer $k"))
                    .contentType("application/json")
                    .body(reqBody)
                    .response(asString)
                    .send(sttpBackend)
                  if (resp.isSuccess) {
                    val parsed = resp.body.toOption.flatMap(b => io.circe.parser.parse(b).toOption).getOrElse(Json.Null)
                    assertOpenAiReady(parsed) match {
                      case Left(error) =>
                        complete(StatusCodes.BadGateway -> Json.obj(
                          "success" -> false.asJson,
                          "provider" -> "openai".asJson,
                          "error" -> error.asJson,
                          "receipt" -> receipt("openai", "failed", model, parsed.hcursor.get[String]("id").toOption, Some(error)),
                        ))
                      case Right(_) =>
                        val outputText = openAiOutputText(parsed)
                        val cJson = io.circe.parser.parse(outputText).toOption.getOrElse(Json.Null)
                        commitDispatchCompletion("openai", agentId, sourceMappingId, body, cJson, mapping,
                            Json.obj("model" -> model.asJson, "responseId" -> parsed.hcursor.get[String]("id").toOption.asJson),
                            dispatchRecord) match {
                          case Right((committed, record, completion)) =>
                            complete(Json.obj(
                              "success" -> true.asJson,
                              "provider" -> "openai".asJson,
                              "outputText" -> outputText.asJson,
                              "completionCommitted" -> committed.asJson,
                              "record" -> record,
                              "completion" -> completion,
                              "receipt" -> receipt("openai", "sent", model, parsed.hcursor.get[String]("id").toOption),
                            ))
                          case Left(error) =>
                            complete(StatusCodes.BadGateway -> Json.obj(
                              "success" -> false.asJson,
                              "provider" -> "openai".asJson,
                              "error" -> error.asJson,
                              "receipt" -> receipt("openai", "failed", model, parsed.hcursor.get[String]("id").toOption, Some(error)),
                            ))
                        }
                    }
                  } else {
                    complete(StatusCodes.BadGateway -> Json.obj("error" -> resp.body.fold(identity, identity).asJson))
                  }
                } catch { case e: Exception =>
                  complete(StatusCodes.ServiceUnavailable -> Json.obj("error" -> e.getMessage.asJson))
                }
                }
            }
        }
      } }
    },

    // ── ACP ──────────────────────────────────────────────────────────────────
    // ACP status and dispatch, as C++ and LSP already agree
    // (RealityEngine_CI scripts/test-openclaw-integration.sh holds both).
    path("api" / "integrations" / "acp" / "status") {
      get { complete(acpStatusJson) }
    },
    path("api" / "integrations" / "acp" / "dispatch") {
      post { entity(as[Json]) { body =>
        val c  = body.hcursor
        val id = c.get[String]("dispatchId").toOption.orElse(c.get[String]("id").toOption).filter(_.nonEmpty)
        id match {
          case None => complete(StatusCodes.BadRequest -> Json.obj("error" -> "ACP dispatch requires dispatchId".asJson))
          case Some(dispatchId) =>
            dispatchLedger.get().find(_.hcursor.get[String]("id").toOption.contains(dispatchId)) match {
              case None => complete(StatusCodes.NotFound -> Json.obj("error" -> "Dispatch record not found".asJson))
              case Some(record) =>
                val r = record.hcursor
                val targetAgent = c.get[String]("targetAgent").toOption
                  .orElse(c.get[String]("agent").toOption)
                  .getOrElse(r.get[String]("target").toOption.filter(_.nonEmpty).getOrElse(acpCfgTarget))
                val externalRunId = c.get[String]("externalRunId")
                  .getOrElse(s"acp-handoff-${System.currentTimeMillis()}-${scala.util.Random.nextInt(1000000)}")
                val handoff0 = Json.obj(
                  "protocol"                  -> "ACP".asJson,
                  "surface"                   -> acpCfgSurface.asJson,
                  "platform"                  -> acpCfgPlatform.asJson,
                  "adapter"                   -> "openclaw-xacp".asJson,
                  "command"                   -> c.get[String]("command").getOrElse(acpCfgCommand).asJson,
                  "gatewayUrl"                -> c.get[String]("gatewayUrl").getOrElse(acpCfgGateway).asJson,
                  "sessionKey"                -> c.get[String]("sessionKey").getOrElse(acpCfgSession).asJson,
                  "targetAgent"               -> targetAgent.asJson,
                  "completionEndpoint"        -> "/api/integrations/completions".asJson,
                  "completionSourceMappingId" -> c.get[String]("sourceMappingId").getOrElse(acpCfgMapping).asJson,
                  "noWaitDispatch"            -> true.asJson,
                  "prompt"                    -> c.get[String]("prompt").getOrElse(
                    "Handle this RealityEngine trigger envelope through the configured OpenClaw ACP session and return a PE completion values array.").asJson,
                  "dispatchId"                -> dispatchId.asJson,
                  "envelopeId"                -> r.downField("envelopeId").focus.getOrElse(Json.Null),
                  "correlationId"             -> r.downField("correlationId").focus.getOrElse(Json.Null)
                )
                val handoff = c.downField("metadata").focus.filter(_.isObject)
                  .fold(handoff0)(m => handoff0.mapObject(_.add("metadata", m)))
                val now = System.currentTimeMillis()
                dispatchLedger.updateAndGet(_.map { rec =>
                  if (rec.hcursor.get[String]("id").toOption.contains(dispatchId))
                    PerceptionRoutes.patchDispatchRecord(rec, Json.obj(
                      "status"            -> c.get[String]("status").getOrElse("accepted").asJson,
                      "adapter"           -> "openclaw-xacp".asJson,
                      "provider"          -> "acp".asJson,
                      "externalRunId"     -> externalRunId.asJson,
                      "incrementAttempts" -> c.get[Boolean]("incrementAttempts").getOrElse(true).asJson,
                      "clearError"        -> true.asJson,
                      "providerReceipt"   -> handoff
                    ), now)
                  else rec
                })
                complete(StatusCodes.Accepted -> Json.obj(
                  "success"        -> true.asJson,
                  "accepted"       -> true.asJson,
                  "dispatchId"     -> dispatchId.asJson,
                  "provider"       -> "acp".asJson,
                  "platform"       -> acpCfgPlatform.asJson,
                  "surface"        -> acpCfgSurface.asJson,
                  "externalRunId"  -> externalRunId.asJson,
                  "noWaitDispatch" -> true.asJson,
                  "handoff"        -> handoff
                ))
            }
        }
      } }
    },

    // ── HealthKit ─────────────────────────────────────────────────────────────
    path("api" / "integrations" / "healthkit" / "status") {
      get { parameter("bridgeId".optional) { named => deviceCertificate(named) { complete(Json.obj(
        "bridgeId"              -> hkBridgeId.asJson,
        "enabled"               -> hkEnabled.asJson,
        "defaultSourceMappingId" -> hkDefaultMappingId.asJson,
        "tokenConfigured"       -> hkBridgeToken.isDefined.asJson,
        "nativeAppRequired"     -> true.asJson,
        "nativeWorkOutsideRepo" -> true.asJson,
        "registryKey"           -> "healthkit:<typeIdentifier>".asJson,
        "statusEndpoint"        -> "/api/integrations/healthkit/status".asJson,
        "ingestEndpoint"        -> "/api/integrations/healthkit/ingest".asJson,
        "contract"              -> Json.obj(
          "transport"    -> "https".asJson,
          "singleSample" -> Json.arr("type".asJson, "value".asJson, "sourceName".asJson),
          "batchSamples" -> Json.arr("bridgeId".asJson, "samples[]".asJson),
          "auth"         -> (if (hkBridgeToken.isDefined) "bridgeToken|bearer" else "none").asJson
        ),
        "scope"                 -> hkScope.json(hkBridgeId)
      )) } } }
    },
    // Scope and resync (localHealthkitBridge INGEST_CONTRACT.md), 3-of-3.
    path("api" / "integrations" / "healthkit" / "scope") {
      post { optionalHeaderValueByName("Authorization") { authHeader => entity(as[Json]) { body =>
        deviceCertificate(body.hcursor.get[String]("source").toOption.filter(_.nonEmpty)
          .orElse(body.hcursor.get[String]("bridgeId").toOption)) {
        if (!hkTokenOk(body, authHeader))
          complete(StatusCodes.Unauthorized -> Json.obj("success" -> false.asJson, "error" -> "invalid HealthKit bridge token".asJson))
        else {
          val c        = body.hcursor
          val bridgeId = c.get[String]("bridgeId").getOrElse(hkBridgeId)
          val types    = c.get[Vector[String]]("types").getOrElse(Vector.empty)
          hkScope.change(bridgeId, c.get[String]("action").getOrElse(""), types,
                         c.get[String]("source").toOption, System.currentTimeMillis()) match {
            case Left(err) => complete(StatusCodes.BadRequest -> Json.obj("error" -> err.asJson))
            case Right((resp, removedSensors)) =>
              // Removed means absent, not zero: the type's sources leave the PE.
              removedSensors.foreach(sid => engine.findSensorBySensorId(sid).foreach(src => engine.removeSource(src.id)))
              broadcast(Json.obj("type" -> "healthkit.scope.changed".asJson, "bridgeId" -> bridgeId.asJson,
                "action" -> resp.hcursor.downField("action").focus.getOrElse(Json.Null), "types" -> types.asJson,
                "generation" -> resp.hcursor.downField("generation").focus.getOrElse(Json.Null)))
              broadcastState()
              complete(resp)
          }
        }
        }
      } } }
    },
    path("api" / "integrations" / "healthkit" / "resync") {
      post { optionalHeaderValueByName("Authorization") { authHeader => entity(as[Json]) { body =>
        if (!hkTokenOk(body, authHeader))
          complete(StatusCodes.Unauthorized -> Json.obj("success" -> false.asJson, "error" -> "invalid HealthKit bridge token".asJson))
        else {
          val c = body.hcursor
          val (code, resp) = hkScope.resync(c.get[String]("bridgeId").getOrElse(hkBridgeId),
            c.get[Vector[String]]("types").getOrElse(Vector.empty), c.get[String]("requestedBy").toOption,
            System.currentTimeMillis(), TriggerDispatcher.defaultId)
          complete(StatusCode.int2StatusCode(code) -> resp)
        }
      } } }
    },
    path("api" / "integrations" / "healthkit" / "ingest") { presentedClock { causedBy =>
      post {
        optionalHeaderValueByName("Authorization") { authHeader =>
        entity(as[Json]) { body => deviceCertificate(body.hcursor.get[String]("bridgeId").toOption) {
          // No-token mode: allowed when HEALTHKIT_BRIDGE_TOKEN is unset.
          // If token is configured, require bridgeToken/token in body or
          // an equivalent Authorization: Bearer header.
          val bearerToken = authHeader.collect {
            case h if h.regionMatches(true, 0, "Bearer ", 0, 7) => h.drop(7).trim
          }
          val tokenOk = hkBridgeToken.forall { expected =>
            val bodyToken = body.hcursor.get[String]("bridgeToken").toOption
              .orElse(body.hcursor.get[String]("token").toOption)
            bodyToken.contains(expected) || bearerToken.contains(expected)
          }
          if (!tokenOk) {
            complete(StatusCodes.Unauthorized ->
              Json.obj("error" -> "invalid HealthKit bridge token".asJson))
          } else {
            // Batch (samples[]) or single flat body
            val rawSamples = body.hcursor.downField("samples").as[Vector[Json]].toOption
            val samples    = rawSamples.getOrElse(Vector(body))

            val (resolved, unmapped) = samples.foldLeft(
              (Vector.empty[Json], Vector.empty[Json])
            ) { case ((res, unm), sample) =>
              val tpe        = sample.hcursor.get[String]("type").toOption
                                 .orElse(sample.hcursor.get[String]("sampleType").toOption)
                                 .getOrElse("")
              val sourceName = sample.hcursor.get[String]("sourceName").toOption.getOrElse("")
              val valuesOpt  = sample.hcursor.downField("values").as[Vector[Double]].toOption
              val valueOpt   = sample.hcursor.get[Double]("value").toOption
              val values     = valuesOpt.getOrElse(valueOpt.map(Vector(_)).getOrElse(Vector.empty))

              val hkRefusal = hkScope.refusal(hkIngestBridge(body), tpe)
              if (hkRefusal.isDefined) {
                val u = Json.obj("unmapped" -> true.asJson, "type" -> tpe.asJson,
                  "sourceName" -> sourceName.asJson, "reason" -> hkRefusal.get.asJson)
                (res, unm :+ u)
              } else if (tpe.isEmpty) {
                val u = Json.obj("unmapped" -> true.asJson, "type" -> tpe.asJson,
                  "sourceName" -> sourceName.asJson, "reason" -> "sample.type is required".asJson)
                (res, unm :+ u)
              } else if (values.isEmpty) {
                val u = Json.obj("unmapped" -> true.asJson, "type" -> tpe.asJson,
                  "sourceName" -> sourceName.asJson, "reason" -> "sample.value must be a finite number".asJson)
                (res, unm :+ u)
              } else {
                // Two-level registry lookup: healthkit:<type>:<sourceName> wins over healthkit:<type>
                val explicitId = sample.hcursor.get[String]("sourceMappingId").toOption
                                   .orElse(sample.hcursor.get[String]("mappingId").toOption)
                val mapping = explicitId.flatMap(sourceMappings.get)
                  .orElse(if (sourceName.nonEmpty) sourceMappings.get(s"healthkit:$tpe:$sourceName") else None)
                  .orElse(sourceMappings.get(s"healthkit:$tpe"))

                mapping match {
                  case None =>
                    val u = Json.obj("unmapped" -> true.asJson, "type" -> tpe.asJson,
                      "sourceName" -> sourceName.asJson,
                      "reason" -> s"no registry mapping (declare healthkit:$tpe[:<sourceName>])".asJson)
                    (res, unm :+ u)
                  case Some(m) if m.hcursor.get[Region]("region").isLeft =>
                    val u = Json.obj("unmapped" -> true.asJson, "type" -> tpe.asJson,
                      "reason" -> "mapping is missing region.offset/region.length".asJson)
                    (res, unm :+ u)
                  case Some(m) =>
                    val region = m.hcursor.get[Region]("region").toOption.get
                    val sensorId = m.hcursor.get[String]("sensorId").toOption.filter(_.nonEmpty)
                      .orElse(m.hcursor.get[String]("sensorIdTemplate").toOption.filter(_.nonEmpty).map { tpl =>
                        resolveTemplate(tpl, Map("type" -> tpe, "sampleType" -> tpe,
                          "source" -> sourceName, "provider" -> "healthkit", "agent" -> sourceName))
                      })
                      .getOrElse(s"hk.${tpe.replaceAll("[^a-zA-Z0-9]", "").toLowerCase}")
                    val ttlMs = m.hcursor.get[Long]("ttlMs").getOrElse(3600000L)
                    val name  = m.hcursor.get[String]("name").getOrElse(s"healthkit:$tpe")
                    val mapId = m.hcursor.get[String]("id").getOrElse(explicitId.getOrElse(""))
                    // Declare, then feed. The bridge handshake declares what the
                    // registry can name up front; a sample whose mapping
                    // interpolates its type or source name declares here, still
                    // inactive, and the value below is what activates it.
                    //
                    // The declared sensorId is the source's id, as on C++ and
                    // LSP (RealityEngine_CI#518): `healthkit.sleep` from
                    // integrations.json survives registration on every runtime,
                    // so a later K-line can re-attach to it. Only undeclared
                    // identity is minted.
                    engine.declareSource(SensorSourceConfig(
                      id          = sensorId,
                      name        = name,
                      region      = region,
                      active      = false,
                      sensorId    = sensorId,
                      lastValue   = Vector.empty,
                      lastUpdated = None,
                      ttlMs       = ttlMs,
                      origin      = Some("healthkit"),
                    ))
                    engine.updateSensorValue(sensorId, values, causedBy)
                    hkScope.noteSensor(hkIngestBridge(body), tpe, sensorId)
                    val source = engine.findSensorBySensorId(sensorId)
                    val r = Json.obj(
                      "resolved"        -> true.asJson,
                      "sensorId"        -> sensorId.asJson,
                      "name"            -> name.asJson,
                      "type"            -> tpe.asJson,
                      "sourceName"      -> sourceName.asJson,
                      "sourceMappingId" -> mapId.asJson,
                      "region"          -> region.asJson,
                      "values"          -> values.asJson,
                      "source"          -> source.map(engine.reported(_).asJson).getOrElse(Json.obj("lastValue" -> values.asJson)),
                      "ttlMs"           -> ttlMs.asJson)
                    (res :+ r, unm)
                }
              }
            }

            val resyncId = body.hcursor.get[String]("resyncId").toOption.filter(_.nonEmpty)
            resyncId.foreach(id => hkScope.fulfil(hkIngestBridge(body), id, System.currentTimeMillis()))
            val allResolved = unmapped.isEmpty
            val status = if (allResolved) StatusCodes.OK
                         else if (resolved.isEmpty) StatusCodes.BadRequest
                         else StatusCodes.MultiStatus
            broadcastState()
            val out = Json.obj(
              "success"  -> allResolved.asJson,
              "bridgeId" -> hkBridgeId.asJson,
              "resolved" -> Json.arr(resolved: _*),
              "unmapped" -> Json.arr(unmapped: _*)
            )
            complete(status -> resyncId.fold(out)(id => out.mapObject(_.add("resyncId", id.asJson))))
          }
        }
        }
        }
      }
    }},

    // ── CareKit ──────────────────────────────────────────────────────────────
    path("api" / "integrations" / "carekit" / "status") {
      get { complete(Json.obj(
        "bridgeId"              -> ckBridgeId.asJson,
        "enabled"               -> ckEnabled.asJson,
        "defaultSourceMappingId" -> ckDefaultMappingId.asJson,
        "tokenConfigured"       -> ckBridgeToken.isDefined.asJson,
        "nativeAppRequired"     -> true.asJson,
        "nativeWorkOutsideRepo" -> true.asJson,
        "registryKey"           -> "carekit:<sampleType>".asJson,
        "statusEndpoint"        -> "/api/integrations/carekit/status".asJson,
        "ingestEndpoint"        -> "/api/integrations/carekit/ingest".asJson,
        "contract"              -> Json.obj(
          "transport"    -> "https".asJson,
          "singleSample" -> Json.arr("bridgeId".asJson, "sampleType".asJson, "sourceMappingId".asJson, "values".asJson),
          "batchSamples" -> Json.arr("bridgeId".asJson, "samples[]".asJson),
          "auth"         -> (if (ckBridgeToken.isDefined) "bridgeToken" else "external-transport").asJson
        )
      )) }
    },
    path("api" / "integrations" / "carekit" / "ingest") { presentedClock { causedBy =>
      post {
        entity(as[Json]) { body =>
          val tokenOk = ckBridgeToken.forall { expected =>
            body.hcursor.get[String]("bridgeToken").toOption
              .orElse(body.hcursor.get[String]("token").toOption)
              .contains(expected)
          }
          if (!tokenOk) {
            complete(StatusCodes.Unauthorized ->
              Json.obj("error" -> "invalid CareKit bridge token".asJson))
          } else {
            val bridgeIdFromBody = body.hcursor.get[String]("bridgeId").getOrElse(ckBridgeId)
            val reserved         = Set("samples", "bridgeToken", "token")
            val topLevel         = body.asObject.map(_.toMap.filterKeys(!reserved(_))).getOrElse(Map.empty)

            // Batch (samples[]) or single flat body; top-level fields merged into each sample
            val rawSamples  = body.hcursor.downField("samples").as[Vector[Json]].toOption
            val ingestItems = rawSamples match {
              case Some(ss) => ss.map { s =>
                val sMap = s.asObject.map(_.toMap).getOrElse(Map.empty)
                Json.fromFields(topLevel ++ sMap)
              }
              case None => Vector(body)
            }

            val results = ingestItems.map { sample =>
              val sampleType = sample.hcursor.get[String]("sampleType").toOption
                                 .orElse(sample.hcursor.get[String]("type").toOption)
                                 .getOrElse("task-event")
              val mappingId  = sample.hcursor.get[String]("sourceMappingId").toOption
                                 .filter(_.nonEmpty).getOrElse(ckDefaultMappingId)
              val mapping    = sourceMappings.get(mappingId)
              val valuesOpt  = sample.hcursor.downField("values").as[Vector[Double]].toOption
              val valueOpt   = sample.hcursor.get[Double]("value").toOption
              val values     = valuesOpt.getOrElse(valueOpt.map(Vector(_)).getOrElse(Vector.empty))
              val tpl        = mapping.flatMap(_.hcursor.get[String]("sensorIdTemplate").toOption)
                                 .getOrElse("carekit.{sampleType}")
              val sensorId   = sample.hcursor.get[String]("sensorId").toOption.filter(_.nonEmpty)
                                 .getOrElse(resolveTemplate(tpl, Map(
                                   "bridgeId"   -> bridgeIdFromBody,
                                   "sampleType" -> sampleType,
                                   "type"       -> sampleType,
                                   "taskId"     -> sample.hcursor.get[String]("taskId").getOrElse(sampleType),
                                   "carePlanId" -> sample.hcursor.get[String]("carePlanId").getOrElse("care-plan"))))
              engine.updateSensorValue(sensorId, values, causedBy)
              Json.obj(
                "success"         -> true.asJson,
                "sampleType"      -> sampleType.asJson,
                "taskId"          -> sample.hcursor.get[String]("taskId").toOption.asJson,
                "carePlanId"      -> sample.hcursor.get[String]("carePlanId").toOption.asJson,
                "sourceMappingId" -> mappingId.asJson,
                "sensorId"        -> sensorId.asJson)
            }

            val allOk = true
            broadcastState()
            complete((if (allOk) StatusCodes.OK else StatusCodes.MultiStatus) -> Json.obj(
              "success"  -> allOk.asJson,
              "bridgeId" -> bridgeIdFromBody.asJson,
              "results"  -> Json.arr(results: _*)
            ))
          }
        }
      }
    }},

    // ── LocalAI ──────────────────────────────────────────────────────────────
    path("api" / "integrations" / "localai" / "status") {
      get {
        val (reachable, _) = probeHttp(localAiApiUrl)
        complete(Json.obj(
          "enabled"     -> true.asJson,
          "configured"  -> true.asJson,
          "baseUrl"     -> localAiApiUrl.asJson,
          "reachable"   -> reachable.asJson,
          "machinesDir" -> localAiMachinesDir.map(_.asJson).getOrElse(Json.Null)
        ))
      }
    },
    // Shape settled 3-of-3 (SURFACE_SPEC.md, localAI invoke contract). It was
    // {schema, events}, so no operationId could be resolved for the ledger.
    path("api" / "integrations" / "localai" / "catalog") {
      get {
        def fetch(p: String): Json = try {
          val resp = basicRequest.get(PerceptionRoutes.localAiInvokeUri(localAiApiUrl, p)).response(asString).send(sttpBackend)
          if (resp.isSuccess) io.circe.parser.parse(resp.body.fold(identity, identity)).toOption.getOrElse(Json.Null)
          else Json.Null
        } catch { case _: Exception => Json.Null }
        val (reachable, _) = probeHttp(localAiApiUrl)
        complete(Json.obj(
          "success" -> true.asJson,
          "status"  -> Json.obj(
            "enabled"     -> true.asJson,
            "configured"  -> true.asJson,
            "baseUrl"     -> localAiApiUrl.asJson,
            "reachable"   -> reachable.asJson,
            "machinesDir" -> localAiMachinesDir.map(_.asJson).getOrElse(Json.Null)
          ),
          "graphSchema"            -> fetch("/graph/schema"),
          "recentGraphQLEvents"    -> fetch("/graphql/events"),
          "invokeEndpoint"         -> "/api/integrations/localai/invoke".asJson,
          "allowedEndpoints"       -> Json.arr(localAiAllowedOps: _*),
          "allowedEndpointsSource" -> localAiAllowedSource.map(_.asJson).getOrElse(Json.Null),
          "realityBridge"          -> Json.obj(
            "sensors"           -> Json.arr("localai_rag_retrieval".asJson, "localai_rag_grading".asJson, "localai_agent_activity".asJson),
            "bootstrapEndpoint" -> "/api/integrations/localai/bootstrap".asJson,
            "signalEndpoint"    -> "/api/signals".asJson
          )
        ))
      }
    },
    path("api" / "integrations" / "localai" / "bootstrap") {
      post {
        val defaultSensors = List(
          ("localai_rag_retrieval",  "LocalAI RAG Retrieval",  0),
          ("localai_rag_grading",    "LocalAI RAG Grading",    4),
          ("localai_agent_activity", "LocalAI Agent Activity", 8)
        )
        // This route *is* the localAI integration registering, so it declares
        // its source set — inactive. Declaring these active was the sharpest
        // form of the 2a violation: a `localai` window can only ever hold the
        // answer to a dispatch this process made, so a source claiming to be
        // live there before one has gone out is claiming something impossible
        // (#54).
        val created = defaultSensors.flatMap { case (sid, name, offset) =>
          engine.findSensorBySensorId(sid) match {
            case Some(_) => None
            case None =>
              val src = engine.declareSource(SensorSourceConfig(
                id          = sid,
                name        = name,
                region      = com.realityengine.perception.models.Region(offset, 4),
                active      = false,
                sensorId    = sid,
                lastValue   = Vector.empty,
                lastUpdated = None,
                ttlMs       = 60000L,
                origin      = Some("localai"),
              ))
              Some(engine.reported(src).asJson)
          }
        }
        val machineResults = localAiMachinesDir.map { dir =>
          val d = new java.io.File(dir)
          if (d.isDirectory)
            Option(d.listFiles()).getOrElse(Array.empty).filter(_.getName.endsWith(".json")).map { f =>
              try {
                val src  = scala.io.Source.fromFile(f)
                val text = try src.mkString finally src.close()
                val resp = basicRequest
                  .post(uri"$realityEngineUrl/api/machines/import")
                  .contentType("application/json")
                  .body(text)
                  .response(asString)
                  .send(sttpBackend)
                Json.obj("file" -> f.getName.asJson, "success" -> resp.isSuccess.asJson)
              } catch { case e: Exception =>
                Json.obj("file" -> f.getName.asJson, "success" -> false.asJson, "error" -> e.getMessage.asJson)
              }
            }.toVector
          else Vector.empty
        }.getOrElse(Vector.empty)
        onComplete(saveAndBroadcast()) { _ =>
          complete(Json.obj(
            "success"  -> true.asJson,
            "sources"  -> Json.arr(created: _*),
            "machines" -> Json.arr(machineResults: _*)
          ))
        }
      }
    },
    // Contract settled 3-of-3 (SURFACE_SPEC.md, localAI invoke contract).
    path("api" / "integrations" / "localai" / "invoke") {
      post { entity(as[Json]) { body =>
        val c = body.hcursor
        // The correlation id is what lets a completion write-back be joined to
        // the invocation that justified it. Taken from the caller when given,
        // minted otherwise so no record is left unjoinable.
        val correlationId = c.get[String]("correlationId")
          .getOrElse(s"localai-invocation-${System.currentTimeMillis()}-${scala.util.Random.nextInt(1000000)}")
        val invocationId  = s"localai-inv-${System.currentTimeMillis()}-${scala.util.Random.nextInt(1000000)}"
        val startedAt     = System.currentTimeMillis()

        // Target is `endpoint`, falling back to `path` -- this read only `path`,
        // so one request body reached different endpoints on different runtimes.
        c.get[String]("endpoint").toOption.orElse(c.get[String]("path").toOption).filter(_.nonEmpty) match {
          case None =>
            complete(StatusCodes.BadRequest -> Json.obj(
              "success" -> false.asJson, "error" -> "localAI invocation requires endpoint or path".asJson))
          case Some(raw) =>
            val endpoint  = if (raw.startsWith("/")) raw else "/" + raw
            val routePath = endpoint.takeWhile(_ != '?')
            val method = c.get[String]("method").toOption.filter(_.nonEmpty)
              .orElse(localAiAllowedOps.find(_.hcursor.get[String]("path").toOption.contains(routePath))
                        .flatMap(_.hcursor.get[String]("method").toOption))
              .getOrElse("POST").toUpperCase
            val operationId = PerceptionRoutes.localAiOperationId(localAiAllowedOps, method, routePath)
              .filter(_ => !endpoint.contains("..") && !endpoint.contains("//"))

            def carry(key: String): Option[(String, Json)] =
              c.get[String](key).toOption.filter(_.nonEmpty).map(v => key -> v.asJson)

            def record(success: Boolean, response: Option[Json], error: Option[String]): Unit = {
              val base = List(
                "id"            -> invocationId.asJson,
                "correlationId" -> correlationId.asJson,
                "provider"      -> "localai".asJson,
                "endpoint"      -> endpoint.asJson,
                "method"        -> method.asJson,
                "startedAt"     -> startedAt.asJson,
                "completedAt"   -> System.currentTimeMillis().asJson,
                "success"       -> success.asJson
              )
              val op      = operationId.map(id => "operationId" -> id.asJson).toList
              val carried = List("machineName", "sequenceId", "requestClass", "resultClass").flatMap(carry)
              val err     = error.map(e => "error" -> e.asJson).toList
              // The response is summarised, never stored whole: a ledger holding
              // every RAG passage becomes the largest object in the process and is
              // read by nobody. What a trace needs is that evidence existed and
              // where it came from.
              val evidence = response.map { r =>
                "evidence" -> Json.obj(
                  "uri"   -> PerceptionRoutes.localAiInvokeUri(localAiApiUrl, endpoint).toString.asJson,
                  "shape" -> (if (r.isObject) "object" else if (r.isArray) "array" else "scalar").asJson
                )
              }.toList
              recordLocalAiInvocation(Json.obj((base ++ op ++ carried ++ err ++ evidence): _*))
            }
            def reply(status: StatusCode, success: Boolean, extra: (String, Json)*) =
              complete(status -> Json.obj((List(
                "success" -> success.asJson, "endpoint" -> endpoint.asJson, "method" -> method.asJson,
                "correlationId" -> correlationId.asJson, "invocationId" -> invocationId.asJson) ++ extra): _*))

            if (operationId.isEmpty) {
              // Recorded before the refusal is returned. An attempt on a forbidden
              // endpoint is exactly the event a runtime trace must carry, and an
              // unrecorded path loses it entirely.
              record(success = false, response = None, error = Some("endpoint is not allowed"))
              reply(StatusCodes.Forbidden, success = false, "error" -> "localAI endpoint is not allowed".asJson)
            } else {
              val payload = c.downField("payload").focus.orElse(c.downField("body").focus).getOrElse(Json.obj())
              val uri     = PerceptionRoutes.localAiInvokeUri(localAiApiUrl, endpoint)
              try {
                val req  = if (method == "GET") basicRequest.get(uri)
                           else basicRequest.post(uri).contentType("application/json").body(payload.noSpaces)
                val resp = req.response(asString).send(sttpBackend)
                val parsed = resp.body.toOption.flatMap(b => io.circe.parser.parse(b).toOption).getOrElse(Json.Null)
                if (resp.isSuccess) {
                  record(success = true, response = Some(parsed), error = None)
                  reply(StatusCodes.OK, success = true, "response" -> parsed)
                } else {
                  val e = s"provider returned ${resp.code}"
                  record(success = false, response = None, error = Some(e))
                  reply(StatusCodes.BadGateway, success = false, "error" -> e.asJson)
                }
              } catch { case e: Exception =>
                // A call that failed is still a call that was made. A ledger of
                // successes cannot answer "was this attempted".
                record(success = false, response = None, error = Some(e.getMessage))
                reply(StatusCodes.BadGateway, success = false, "error" -> Option(e.getMessage).getOrElse("request failed").asJson)
              }
            }
        }
      } }
    },

    // GET /api/integrations/localai/ledger — wire-compatible with the C++ PE.
    path("api" / "integrations" / "localai" / "ledger") {
      get {
        complete(Json.obj(
          "provider" -> "localai".asJson,
          "endpoint" -> localAiApiUrl.asJson,
          "records"  -> Json.arr(localAiLedger.get(): _*)
        ))
      }
    },

    // ── Signals ───────────────────────────────────────────────────────────────
    path("api" / "signals") { presentedClock { causedBy =>
      post { entity(as[Json]) { body =>
        val sensorId = body.hcursor.get[String]("sensorId").getOrElse("localai_agent_activity")
        val values   = body.hcursor.downField("values").as[Vector[Double]].getOrElse(Vector.empty)
        val ttlMs    = body.hcursor.get[Long]("ttlMs").getOrElse(30000L)
        val updated  = engine.updateSensorValue(sensorId, values, causedBy)
        val ts       = System.currentTimeMillis()
        broadcastState()
        complete(Json.obj(
          "success"   -> updated.asJson,
          "sensorId"  -> sensorId.asJson,
          "timestamp" -> ts.asJson,
          "ttlMs"     -> ttlMs.asJson
        ))
      } }
    }},

    // ── Triggers status ───────────────────────────────────────────────────────
    // Shape settled 3-of-3 (SURFACE_SPEC.md, Dispatch surface shapes).
    path("api" / "triggers" / "status") {
      get {
        val refreshedAt = bindingCacheFilledAt.get()
        complete(Json.obj(
          "participation"             -> (if (triggersEnabled) "active" else "not-active").asJson,
          "enabled"                   -> triggersEnabled.asJson,
          "mode"                      -> triggerDispatchMode.asJson,
          "graphqlEndpoint"           -> triggerGraphqlEndpoint.asJson,
          "records"                   -> dispatchLedger.get().length.asJson,
          "envelopesCreated"          -> triggerDispatcher.envelopesCreated.asJson,
          "droppedNoGovernance"       -> triggerDispatcher.droppedNoGovernance.asJson,
          "droppedNoDispatch"         -> triggerDispatcher.droppedNoDispatch.asJson,
          "droppedCatalogCold"        -> triggerDispatcher.droppedCatalogCold.asJson,
          "replaysCreated"            -> triggerDispatcher.replaysCreated.asJson,
          "dispatchErrors"            -> triggerDispatcher.dispatchErrors.asJson,
          "machineCatalogCold"        -> (refreshedAt == 0L).asJson,
          "machineCatalogRefreshedAt" -> refreshedAt.asJson,
          "machineCatalogSize"        -> bindingCache.size.asJson
        ))
      }
    },

    // ── MQTT bridge ───────────────────────────────────────────────────────────
    path("api" / "mqtt" / "status") {
      get {
        val bridge = mqttBridgeRef.get()
        complete(bridge match {
          case None => Json.obj("enabled" -> false.asJson)
          case Some(b) =>
            val s = b.stats
            Json.obj(
              "enabled"   -> true.asJson,
              "connected" -> b.isConnected.asJson,
              "brokerUrl" -> mqttBrokerUrlRef.get().map(_.asJson).getOrElse(Json.Null),
              "clientId"  -> b.clientId.asJson,
              "mappings"  -> b.rules.length.asJson,
              "bridge"    -> Json.obj(
                "messagesReceived"        -> s.messagesReceived.get().asJson,
                "messagesMapped"          -> s.messagesMapped.get().asJson,
                "messagesRejected"        -> s.messagesRejected.get().asJson,
                "messagesUnmatched"       -> s.messagesUnmatched.get().asJson,
                "messagesRetainedDropped" -> s.messagesRetainedDropped.get().asJson,
                "pushesTriggered"         -> s.pushesTriggered.get().asJson,
              )
            )
        })
      }
    },
    path("api" / "mqtt" / "mappings") {
      concat(
        get {
          val bridge = mqttBridgeRef.get()
          complete(bridge match {
            case None    => Json.obj("enabled" -> false.asJson, "mappings" -> Json.arr())
            case Some(b) =>
              val body = b.toJson.asObject.map(_.toMap).getOrElse(Map.empty)
              Json.obj(
                "enabled"  -> true.asJson,
                "mappings" -> body.getOrElse("mappings", Json.arr()),
              )
          })
        },
        put { entity(as[Json]) { body =>
          mqttBridgeRef.get() match {
            case None =>
              complete(StatusCodes.Conflict ->
                Json.obj("error" -> "MQTT bridge not enabled — call POST /api/mqtt/enable first".asJson))
            case Some(current) =>
              MqttBridge.parseRegistry(body) match {
                case Left(err) =>
                  complete(StatusCodes.BadRequest -> Json.obj("error" -> err.asJson))
                case Right(rules) =>
                  current.stop()
                  val bridge = new MqttBridge(current.brokerUrl, current.clientId, rules, mqttIngest, () => doPush())
                  Try(bridge.start()) match {
                    case scala.util.Failure(e) =>
                      mqttBridgeRef.set(None)
                      complete(StatusCodes.InternalServerError ->
                        Json.obj("error" -> s"MQTT bridge failed to restart: ${e.getMessage}".asJson))
                    case scala.util.Success(_) =>
                      mqttBridgeRef.set(Some(bridge))
                      declareMqttSources(rules)
                      broadcast(Json.obj("type" -> "mqtt-mappings-reloaded".asJson, "mappings" -> rules.length.asJson))
                      complete(Json.obj(
                        "success"  -> true.asJson,
                        "enabled"  -> true.asJson,
                        "mappings" -> rules.length.asJson,
                        "warnings" -> Json.arr()
                      ))
                  }
              }
          }
        } }
      )
    },
    path("api" / "mqtt" / "enable") {
      post { entity(as[Json]) { body =>
        val brokerUrl = body.hcursor.downField("brokerUrl").as[String].getOrElse("")
        if (brokerUrl.isEmpty)
          complete(StatusCodes.BadRequest -> Json.obj("error" -> "brokerUrl is required".asJson))
        else {
          val registryBody = body.hcursor.downField("mappings").as[Json].getOrElse(Json.obj())
          MqttBridge.parseRegistry(registryBody) match {
            case Left(err) =>
              complete(StatusCodes.BadRequest -> Json.obj("error" -> err.asJson))
            case Right(rules) =>
              val current = mqttBridgeRef.get()
              current.foreach(_.stop())
              val clientId = MqttBridge.enableClientId(current)
              val username = body.hcursor.downField("username").as[String].toOption.filter(_.nonEmpty)
              val password = body.hcursor.downField("password").as[String].toOption.filter(_.nonEmpty)
              val bridge = new MqttBridge(brokerUrl, clientId, rules, mqttIngest, () => doPush(), username, password)
              Try(bridge.start()) match {
                case scala.util.Failure(e) =>
                  mqttBridgeRef.set(None)
                  mqttBrokerUrlRef.set(None)
                  complete(StatusCodes.InternalServerError ->
                    Json.obj("error" -> s"MQTT bridge failed to start: ${e.getMessage}".asJson))
                case scala.util.Success(_) =>
                  mqttBridgeRef.set(Some(bridge))
                  mqttBrokerUrlRef.set(Some(brokerUrl))
                  declareMqttSources(rules)
                  broadcast(Json.obj("type" -> "mqtt-enabled".asJson, "brokerUrl" -> brokerUrl.asJson))
                  complete(Json.obj(
                    "success"  -> true.asJson,
                    "enabled"  -> true.asJson,
                    "mappings" -> rules.length.asJson,
                    "warnings" -> Json.arr()
                  ))
              }
          }
        }
      } }
    },
    path("api" / "mqtt" / "disable") {
      post {
        mqttBridgeRef.getAndSet(None).foreach(_.stop())
        mqttBrokerUrlRef.set(None)
        broadcast(Json.obj("type" -> "mqtt-disabled".asJson))
        complete(Json.obj("success" -> true.asJson, "enabled" -> false.asJson))
      }
    },
    // GET /api/mqtt/example — bundled yuma-agriculture demo mapping registry.
    // Served inline so the PE visualizer's MqttConfigModal can offer a
    // "Load example" button without requiring the host filesystem to have
    // the CPP config files present.  Mirrors mqtt-mappings.yuma-agriculture.json.
    path("api" / "mqtt" / "example") {
      get {
        complete(mqttExampleMappings)
      }
    },

    // ── Bootstrap sources from Reality Engine machines ────────────────────────
    path("api" / "sources" / "bootstrap-from-machines") {
      post {
        val req = basicRequest.get(uri"$realityEngineUrl/api/machines").response(asString)
        req.send(sttpBackend) match {
          case resp if resp.isSuccess =>
            val machines = resp.body.toOption
              .flatMap(b => io.circe.parser.parse(b).toOption)
              .flatMap(_.hcursor.downField("machines").as[Vector[Json]].toOption)
              .getOrElse(Vector.empty)
            setMachineCorpus(MachineCorpus.build(machines))
            val (created, skipped) = bootstrapSourcesFromMachines(machines)
            onComplete(saveAndBroadcast()) { _ =>
              val body = bootstrapSummaryJson(created, Vector.empty, machines.length, skipped)
              complete(HttpEntity(ContentTypes.`application/json`, body))
            }
          case resp =>
            complete(StatusCodes.BadGateway ->
              Json.obj("error" -> resp.body.fold(identity, identity).asJson))
        }
      }
    },

    // ── WebSocket ─────────────────────────────────────────────────────────────
    path("ws") {
      get {
        handleWebSocketMessages {
          // Send current state immediately after subscription is registered
          val flow = WsBroadcastActor.buildWsFlow(broadcastActor)
          val state = engine.getState(lastPush.get(), AutoConfig(isAutoRunning, autoIntervalMs))
          val initMsg = Json.obj("type" -> "state-update".asJson, "state" -> state.asJson).noSpaces
          broadcastActor ! WsBroadcastActor.BroadcastMsg(initMsg)
          flow
        }
      }
    },

    // ── Root info ─────────────────────────────────────────────────────────────
    pathEndOrSingleSlash {
      get { complete(Json.obj(
        "service" -> "Perception Engine (Scala/Akka)".asJson,
        "status"  -> "running".asJson,
      ))}
    },
  ) }

  // ── Merge JSON patch onto SourceConfig ────────────────────────────────────

  private def mergeSourcePatch(existing: SourceConfig, patch: Json): SourceConfig = {
    val c = patch.hcursor
    existing match {
      case s: SimulatedSourceConfig =>
        s.copy(
          name      = c.get[String]("name").getOrElse(s.name),
          active    = c.get[Boolean]("active").getOrElse(s.active),
          pattern   = c.get[SimPattern]("pattern").getOrElse(s.pattern),
          frequency = c.get[Double]("frequency").getOrElse(s.frequency),
          amplitude = c.get[Double]("amplitude").getOrElse(s.amplitude),
          dcOffset  = c.get[Double]("dcOffset").getOrElse(s.dcOffset),
          region    = c.get[Region]("region").getOrElse(s.region),
        )
      case s: TestSourceConfig =>
        s.copy(
          name   = c.get[String]("name").getOrElse(s.name),
          active = c.get[Boolean]("active").getOrElse(s.active),
          loop   = c.get[Boolean]("loop").getOrElse(s.loop),
          region = c.get[Region]("region").getOrElse(s.region),
        )
      case s: SensorSourceConfig =>
        s.copy(
          name     = c.get[String]("name").getOrElse(s.name),
          active   = c.get[Boolean]("active").getOrElse(s.active),
          sensorId = c.get[String]("sensorId").getOrElse(s.sensorId),
          ttlMs    = c.get[Long]("ttlMs").getOrElse(s.ttlMs),
          region   = c.get[Region]("region").getOrElse(s.region),
        )
    }
  }
}

object PerceptionRoutes {

  // Model families Ollama refuses `format` for ("structured output is
  // unavailable"); the same list as the C++, LSP and TypeScript PEs.
  val NoStructuredOutputModels: Set[String] = Set("nemotron-3-nano")
  def supportsStructuredOutput(model: String): Boolean =
    !NoStructuredOutputModels.contains(model.takeWhile(_ != ':'))

  /** The C++ PE's default OpenAI-route instructions (the reference for this
    * route's payload), used when the request names none. */
  val OpenAiInstructions: String =
    "You are a PE-controlled OpenAI adapter. Analyze the trigger envelope and respond as JSON. " +
    "When committing a PE completion, include a numeric values array matching the configured source mapping."

  /** Validate POST /api/integrations/openai/dispatch body before calling upstream
    * (RealityEngine_Scala#262). Rejects non-objects and bodies missing both a
    * dispatchId/id and a non-empty input/prompt with 400 Bad Request rather than
    * forwarding an empty request to the provider and answering 502. */
  def validateOpenAiDispatch(body: Json): Either[String, (Option[String], Option[String])] = {
    if (!body.isObject) {
      Left("OpenAI dispatch body must be a JSON object")
    } else {
      val c = body.hcursor
      val dispatchId = c.get[String]("dispatchId").toOption
        .orElse(c.get[String]("id").toOption)
        .map(_.trim).filter(_.nonEmpty)
      val input = c.get[String]("input").toOption
        .orElse(c.get[String]("prompt").toOption)
        .map(_.trim).filter(_.nonEmpty)
      if (dispatchId.isEmpty && input.isEmpty)
        Left("OpenAI dispatch requires dispatchId or non-empty input")
      else
        Right((dispatchId, input))
    }
  }

  /** The Responses API body for POST /api/integrations/openai/dispatch. A
    * request's own `text`, or an explicit `responseFormatMode`, wins. A model
    * that cannot take a schema gets no `text` and the completion contract
    * appended to its instructions, the text the Ollama route appends (owner
    * ruling 2026-11-01, SURFACE_SPEC.md § Integrations; RealityEngine_CI#693).
    * Every other model keeps the strict json_schema. */
  def openAiPayload(body: Json, model: String, input: String, sourceMappingId: String, agentId: String,
                    textFormat: => Json, contract: => String): Json = {
    val c = body.hcursor
    val instructions = c.get[String]("instructions").getOrElse(OpenAiInstructions)
    val ownText = c.downField("text").focus.filter(_.isObject)
    val mode = c.get[String]("responseFormatMode").toOption
    val (text, finalInstructions) =
      if (ownText.isDefined) (ownText, instructions)
      else mode match {
        case Some("json-object") => (Some(Json.obj("format" -> Json.obj("type" -> "json_object".asJson))), instructions)
        case Some(_)             => (Some(textFormat), instructions)
        case None if supportsStructuredOutput(model) => (Some(textFormat), instructions)
        case None                => (None, instructions + contract)
      }
    Json.obj(
      List(
        "model" -> model.asJson,
        "instructions" -> finalInstructions.asJson,
        "input" -> input.asJson,
        "metadata" -> Json.obj("sourceMappingId" -> sourceMappingId.asJson, "agent" -> agentId.asJson),
        "stream" -> false.asJson,
      ) ++ text.map("text" -> _): _*)
  }

  /** The PE's device routes under lane TLS (RealityEngine_CI
    * docs/TRANSPORT_SECURITY.md): the HealthKit bridge on a phone reaches them
    * with server TLS and its bearer token, not a client certificate
    * (localHealthkitBridge docs/INGEST_CONTRACT.md). resync is called by a
    * service and is not one of them. C++ and LSP open the same three. */
  val DeviceRoutes: Set[String] = Set(
    "/api/integrations/healthkit/ingest",
    "/api/integrations/healthkit/status",
    "/api/integrations/healthkit/scope")

  /** On the lane's TLS port: any route but a device route needs a verified
    * client certificate, else 403 {"error":"client certificate required"},
    * the body C++ and LSP answer. */
  /** HEALTHKIT_CLIENT_CERTIFICATE_REQUIRED: the sources that must present a
    * client certificate on the device routes (comma-separated). */
  def certificateSources(raw: Option[String]): Set[String] =
    raw.toSeq.flatMap(_.split(",")).map(_.trim).filter(_.nonEmpty).toSet

  /** On a TLS port, a 403 {"error":"client certificate required"} when `source`
    * must present a client certificate and the connection carries no verified
    * one; plaintext has no certificates to ask for. */
  def deviceCertificate(source: String, required: Set[String]): Directive0 = extractRequest.flatMap { req =>
    val session = req.attribute(akka.http.scaladsl.model.AttributeKeys.sslSession)
    val refused = session.isDefined && required.contains(source) &&
      !session.exists(info => com.realityengine.tls.LaneTls.peerVerified(info.session))
    if (refused) complete(HttpResponse(StatusCodes.Forbidden,
      entity = HttpEntity(ContentTypes.`application/json`, """{"error":"client certificate required"}""")))
    else pass
  }

  def laneGuard(inner: Route): Route = extractRequest { req =>
    val verified = req.attribute(akka.http.scaladsl.model.AttributeKeys.sslSession)
      .exists(info => com.realityengine.tls.LaneTls.peerVerified(info.session))
    if (verified || DeviceRoutes.contains(req.uri.path.toString())) inner
    else complete(HttpResponse(StatusCodes.Forbidden,
      entity = HttpEntity(ContentTypes.`application/json`, """{"error":"client certificate required"}""")))
  }

  /** Whether the integration owning a source mapping is enabled here.
    *
    * Pure so it can be tested without an ActorSystem: the decision is the part
    * worth pinning, and constructing routes to reach it would test Akka
    * instead.
    *
    * Unknown origins return true. This gates the integrations that have an
    * enable flag; anything else keeps its existing behaviour rather than being
    * silently suppressed by a default chosen here.
    */
  def integrationEnabled(origin: Option[String],
                         healthkit: Boolean,
                         carekit: Boolean,
                         acp: Boolean): Boolean =
    origin.map(_.toLowerCase) match {
      case Some("healthkit") => healthkit
      case Some("carekit")   => carekit
      case Some("acp")       => acp
      case _                 => true
    }

  /** The URI a localAI invocation is sent to: the configured base URL with the
    * allow-listed path appended.
    *
    * Built by parsing the joined string, never by `uri"$base$path"`. Two
    * adjacent interpolations in sttp's `uri` interpolator do not concatenate:
    * with a full base URL followed by a path, the result kept only the scheme
    * and host, so every invocation went to `POST http://localhost` and failed
    * for every endpoint in the allow-list (#126). Pure so the constructed URI
    * can be asserted directly rather than inferred from a provider's response.
    */
  def localAiInvokeUri(base: String, path: String): sttp.model.Uri =
    sttp.model.Uri.unsafeParse(base.stripSuffix("/") + path)

  /** The configured operation's id for exactly (method, path): no prefixes and
    * no "/" wildcard (SURFACE_SPEC.md, localAI invoke contract). None when the
    * route is not allowed -- including when nothing is configured.
    */
  def localAiOperationId(ops: Vector[Json], method: String, path: String): Option[String] =
    ops.find { op =>
      op.hcursor.get[String]("method").toOption.exists(_.equalsIgnoreCase(method)) &&
      op.hcursor.get[String]("path").toOption.contains(path)
    }.flatMap(_.hcursor.get[String]("id").toOption)

  /** The ledger record a dispatch request names: `dispatchId`, else its `id`
    * alias, trimmed, as C++ and the OpenAI route's validation read it.
    */
  def dispatchRecordFor(body: Json, ledger: Vector[Json]): Option[Json] = {
    val c = body.hcursor
    c.get[String]("dispatchId").toOption.orElse(c.get[String]("id").toOption)
      .map(_.trim).filter(_.nonEmpty)
      .flatMap(id => ledger.find(_.hcursor.get[String]("id").toOption.contains(id)))
  }

  /** The clock of the dispatch a completion completes (RealityEngine_CI#600): the
    * record its top-level `dispatchId` names, while the ledger still holds it.
    * Not the `id` alias: on a completion, `id` is the completion's own.
    */
  def dispatchClockFor(body: Json, ledger: Vector[Json]): Option[Json] =
    body.hcursor.get[String]("dispatchId").toOption.filter(_.nonEmpty)
      .flatMap(id => ledger.find(_.hcursor.get[String]("id").toOption.contains(id)))
      .flatMap(_.hcursor.downField("clock").focus)

  /** The agent a dispatch's completion is committed for: the dispatch record's
    * `target` when the request names a record, else the provider, as C++ reads
    * it; the mapping's `sensorIdTemplate` puts the agent in the sensor id, so a
    * record for `nurse` writes `agent.nurse.completion`, never the provider's.
    * A request with no record keeps this route's own agent/agentId fields.
    */
  def completionAgent(record: Option[Json], body: Json, provider: String): String =
    record match {
      case Some(r) => r.hcursor.get[String]("target").toOption.filter(_.nonEmpty).getOrElse(provider)
      case None    => body.hcursor.get[String]("agentId").orElse(body.hcursor.get[String]("agent")).getOrElse(provider)
    }

  /** A caller's completion values, read as C++ `validate_completion_values_array`
    * reads them: an array of finite numbers, booleans (1, 0) or numeric strings.
    */
  def validateCompletionValues(values: Json): Either[String, Vector[Double]] =
    values.asArray.toRight("provider completion values must be an array").flatMap { items =>
      items.foldLeft[Either[String, Vector[Double]]](Right(Vector.empty)) { (acc, item) =>
        acc.flatMap { out =>
          val n = item.asNumber.map(_.toDouble)
            .orElse(item.asBoolean.map(b => if (b) 1.0 else 0.0))
            .orElse(item.asString.map(_.dropWhile(_.isWhitespace)).filter(_.matches("[+-]?(\\d+(\\.\\d*)?|\\.\\d+)([eE][+-]?\\d+)?")).flatMap(_.toDoubleOption))
          n.filter(d => !d.isNaN && !d.isInfinite).map(out :+ _)
            .toRight("provider completion value is not a finite number")
        }
      }
    }

  /** The body an Ollama or OpenAI dispatch commits through the completions path.
    *
    * With a ledger record, the commit names it by a top-level `dispatchId`, so
    * the completion's causedBy is the dispatch's clock, and carries the record's
    * own `correlationId` and `envelopeId`, as C++ does (RealityEngine_CI#916,
    * RealityEngine_Scala#233 item 3). Without one, nothing names a dispatch.
    */
  def inPeCommitBody(provider: String, agent: String, sourceMappingId: String, values: Json,
                     metadata: Json, record: Option[Json]): Json = {
    val linked = record.toList.flatMap { r =>
      val c = r.hcursor
      List(
        "dispatchId"    -> c.get[String]("id").toOption.asJson,
        "correlationId" -> c.get[String]("correlationId").toOption.getOrElse("").asJson,
        "envelopeId"    -> c.get[String]("envelopeId").toOption.getOrElse("").asJson,
      )
    }
    Json.obj((List(
      "provider" -> provider.asJson,
      "agent" -> agent.asJson,
      "sourceMappingId" -> sourceMappingId.asJson,
    ) ++ linked ++ List(
      "values" -> values,
      "metadata" -> metadata,
    )): _*)
  }

  /** PATCH /api/dispatch/records/:id, as settled 3-of-3 (SURFACE_SPEC.md,
    * "Dispatch surface shapes"): status, error, clearError, attempts or
    * incrementAttempts, providerReceipt (merged), and provider / adapter /
    * externalRunId folded into providerReceipt. Every other field is ignored,
    * so the envelope cannot be rewritten -- this used to deepMerge the whole
    * body onto the record.
    */
  def patchDispatchRecord(record: Json, body: Json, now: Long): Json = {
    val c = body.hcursor
    var r = record
    def set(k: String, v: Json): Unit = r = r.mapObject(_.add(k, v))
    c.get[String]("status").toOption.foreach(v => set("status", v.asJson))
    c.get[String]("error").toOption.foreach(v => set("error", v.asJson))
    if (c.get[Boolean]("clearError").getOrElse(false)) set("error", Json.Null)
    c.get[Int]("attempts").toOption match {
      case Some(n) => set("attempts", n.asJson)
      case None =>
        if (c.get[Boolean]("incrementAttempts").getOrElse(false))
          set("attempts", (r.hcursor.get[Int]("attempts").getOrElse(0) + 1).asJson)
    }
    val existing = r.hcursor.downField("providerReceipt").focus.filter(_.isObject).getOrElse(Json.obj())
    val merged0  = c.downField("providerReceipt").focus.filter(_.isObject).fold(existing)(existing.deepMerge)
    val folded   = List("provider", "adapter", "externalRunId").foldLeft(merged0) { (acc, k) =>
      c.get[String](k).toOption.fold(acc)(v => acc.mapObject(_.add(k, v.asJson)))
    }
    if (folded.asObject.exists(_.nonEmpty)) set("providerReceipt", folded)
    set("updatedAt", now.asJson)
    r
  }
}
