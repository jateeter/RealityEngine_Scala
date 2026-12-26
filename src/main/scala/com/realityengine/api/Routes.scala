package com.realityengine.api

import akka.actor.ActorSystem
import akka.http.scaladsl.model._
import akka.http.scaladsl.server.Directives._
import akka.http.scaladsl.server.{ExceptionHandler, MalformedRequestContentRejection, RejectionHandler, Route}
import com.realityengine.engine._
import com.realityengine.models._
import com.realityengine.services.MachineLoader
import de.heikoseeberger.akkahttpcirce.FailFastCirceSupport._
import akka.http.scaladsl.marshalling.{Marshaller, ToEntityMarshaller}
import io.circe.Encoder
import io.circe.Json
import io.circe.Printer
import io.circe.syntax._
import JsonProtocol._

import akka.actor.Cancellable
import akka.stream.scaladsl.{BroadcastHub, Keep, Source}
import akka.stream.{Materializer, OverflowStrategy}
import akka.http.scaladsl.model.sse.ServerSentEvent
import akka.http.scaladsl.marshalling.sse.EventStreamMarshalling._
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration._
import scala.util.{Failure, Success, Try}
import java.io.File
import java.nio.file.Files
import java.util.concurrent.atomic.AtomicReference
import scala.collection.concurrent.TrieMap
import akka.http.scaladsl.model.headers.RawHeader
import com.realityengine.logging.{AuditConfig, AuditLogger}

// Routes — Akka HTTP route definitions mirroring all TypeScript /api/... endpoints.
import EngineConfig._

class Routes(
  engine:      RealityEngine,
  spaceRuntime:   PerceptualSpaceRuntime,
  auditCfg:    AuditConfig,
  machinesDir: String = com.realityengine.MachineCorpus.dir
)(implicit system: ActorSystem, ec: ExecutionContext) {

  // GET /api/engine/steps/:n/pair window (RealityEngine_CI#375): the default and
  // the largest a caller may ask for. SURFACE_SPEC.md states both.
  private val StepPairDefaultTimeoutMs = 5000L
  private val StepPairMaxTimeoutMs     = 60000L
  // Waiters block on the runtime's step monitor, so they get their own threads
  // rather than Akka's dispatcher (daemon: never holds the JVM open).
  private lazy val stepWaitEc: ExecutionContext = ExecutionContext.fromExecutorService(
    java.util.concurrent.Executors.newCachedThreadPool { (r: Runnable) =>
      val t = new Thread(r, "re-step-wait")
      t.setDaemon(true)
      t
    })

  // /api/metrics renders on its own thread, one render at a time, and every
  // request that arrives while a render is running shares its result.
  //
  // It rendered on Akka's dispatcher, once per request. On 2026-10-08 scala-1
  // went from <1 s per scrape to 110 s within three minutes of perceive pushes
  // and Manager's /api/machines polling overlapping: Prometheus gave up on each
  // scrape after 5 s and sent the next, every abandoned render still ran to
  // completion, and the renders stacked until /api/health stopped answering
  // (RealityEngine_Scala#184). With one render in flight there is nothing to
  // stack, however many scrapers there are or however long they wait.
  private lazy val metricsRenderEc: ExecutionContext = ExecutionContext.fromExecutorService(
    java.util.concurrent.Executors.newSingleThreadExecutor { (r: Runnable) =>
      val t = new Thread(r, "re-metrics-render")
      t.setDaemon(true)
      t
    })
  private val metricsRenderLock = new Object
  private var metricsRenderInFlight: Future[String] = Future.successful("")

  private def sharedMetricsRender(): Future[String] = metricsRenderLock.synchronized {
    if (metricsRenderInFlight.isCompleted)
      metricsRenderInFlight = Future(renderPrometheusMetrics())(metricsRenderEc)
    metricsRenderInFlight
  }

  // Canonical JSON key order: sorted.  C++ emits every object key-sorted
  // (its Json::Object is a std::map); Scala and LSP preserved insertion order,
  // and their orders differed from each other.  Sorting is the rule all
  // runtimes can honour without declaring a field order per object type
  // (RealityEngine_CI#91).  FailFastCirceSupport takes the Printer
  // implicitly, so this covers every `complete(json)` response — including
  // /api/machines and /api/machine-graph, which are under byte comparison.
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
  // `complete(Json.obj(...))` response.
  implicit def jsonMarshaller(implicit printer: Printer): ToEntityMarshaller[Json] =
    Marshaller.StringMarshaller.wrap(MediaTypes.`application/json`)(json =>
      printer.print(CanonicalJson.canonicalizeNumbers(json)))

  private val perception = new PerceptionOfReality(
    sys.env.getOrElse("VECTOR_DIMENSION", "7680").toIntOption.getOrElse(7680))
  private val sampler = new AtomicReference[Option[RealitySampler]](None)

  private def stableNumber(value: Double): Json =
    if (value.isWhole && value >= Int.MinValue && value <= Int.MaxValue) Json.fromInt(value.toInt)
    else Json.fromDoubleOrNull(value)

  private def stableNumberArray(value: Json): Json =
    Json.arr(value.asArray.getOrElse(Vector.empty).map { item =>
      item.asNumber.map(n => stableNumber(n.toDouble)).getOrElse(item)
    }: _*)

  private def activeVectorJson(vector: RealityEvent): Json = {
    val src = vector.toJson.hcursor
    val elements = src.downField("elements").as[Vector[Json]].getOrElse(Vector.empty).map { element =>
      val c = element.hcursor
      // Absent optional fields must be omitted, not emitted as null: C++ is the
      // canonical shape and writes `if (e.threshold) o["threshold"] = ...`.
      //
      // `.as[Double].toOption` is not a sufficient guard.  circe's
      // Decoder[Double] *succeeds* on JSON null and yields NaN, so a missing
      // threshold decoded to Some(NaN), the pair was kept, and stableNumber
      // rendered NaN back through Json.fromDoubleOrNull as null — putting
      // `"threshold":null` on all 268 elements where C++ emitted the key on
      // only 68 (RealityEngine_CI#91).  Decoder[String] does reject null, which
      // is why comparatorType was already correct; both are guarded explicitly
      // now rather than relying on that asymmetry.
      def optNumber(field: String): Option[Json] =
        c.downField(field).focus.filterNot(_.isNull).flatMap(_.as[Double].toOption).map(stableNumber)

      val fields = Vector(
        c.downField("comparatorType").focus.filterNot(_.isNull)
          .flatMap(_.as[String].toOption).map(v => "comparatorType" -> Json.fromString(v)),
        optNumber("threshold").map("threshold" -> _),
        optNumber("value").map("value" -> _)
      ).flatten
      Json.obj(fields: _*)
    }
    val outputs = src.downField("outputEvents").as[Vector[Json]].getOrElse(Vector.empty).map { output =>
      val c = output.hcursor
      Json.obj(
        "id"       -> c.downField("id").focus.getOrElse(Json.fromString("")),
        "metadata" -> c.downField("metadata").focus.getOrElse(Json.obj()),
        "vector"   -> stableNumberArray(c.downField("vector").focus.getOrElse(Json.arr()))
      )
    }
    Json.obj(
      "elements"        -> Json.arr(elements: _*),
      "id"              -> src.downField("id").focus.getOrElse(Json.fromString("")),
      "isActive"        -> src.downField("isActive").focus.getOrElse(Json.fromBoolean(false)),
      "isInitial"       -> src.downField("isInitial").focus.getOrElse(Json.fromBoolean(false)),
      "matchAlgorithm"  -> src.downField("matchAlgorithm").focus.getOrElse(Json.fromString("gte")),
      "metadata"        -> src.downField("metadata").focus.getOrElse(Json.obj()),
      "nextEventIds"    -> src.downField("nextEventIds").focus.getOrElse(Json.arr()),
      "outputEvents"    -> Json.arr(outputs: _*),
      "state"           -> src.downField("state").focus.getOrElse(Json.fromString("inactive")),
      "wasJustMatched"  -> src.downField("wasJustMatched").focus.getOrElse(Json.fromBoolean(false))
    )
  }

  // JSON file cache: path -> (lastModified, rawJson).
  // Invalidated automatically when the file's mtime changes.
  private val jsonFileCache = TrieMap.empty[String, (Long, String)]

  // Runtime options — mutable defaults exposed via /api/runtime/options
  // 250, declared in SURFACE_SPEC.md ("Phase 2 — the observational filters")
  // rather than chosen here. It was 256 on C++, 250 on LSP and 1000 on this
  // runtime: three reasonable values for one control, which is what happens
  // when each runtime picks its own.
  // Live clones and block generations (SURFACE_SPEC.md, "Cloneable machines"),
  // changed only under cloneLock, with the machine registration they go with.
  private val cloneSpace = new CloneSpace()
  private val cloneLock  = new Object
  private case class CloneSnapshotFault(status: StatusCode, message: String) extends RuntimeException(message)
  // The id this engine instance was launched as (INSTANCE_ID, e.g. scala-1): the
  // middle segment of every clone id. Without it nothing can be cloned.
  private val engineInstance = sys.env.getOrElse("INSTANCE_ID", "")
  // PUT /api/config/threshold writes it and GET /api/config reports it
  // (SURFACE_SPEC.md; RealityEngine_CI#674, RealityEngine_Scala#199). No engine
  // matches with it (§ Comparators); it is held for RealityEngine_CI#675.
  private val matchThresholdRef         = new AtomicReference[Double](0.5)
  private val historyLimitRef           = new AtomicReference[Int](250)
  // Runtime snapshots (RealityEngine_CI#287): the store, RE_SNAPSHOT_STORE.
  private val snapshotStore = com.realityengine.engine.Snapshot.Store.fromEnvironment()
  snapshotStore.offReason.foreach(r => System.err.println(r))
  if (snapshotStore.mode == "qdrant") System.err.println("Snapshot store: Qdrant (RE_SNAPSHOT_STORE)")

  /** A store that cannot answer (Qdrant down or refusing, #900) is 503 on that request alone. */
  private def storeGuard(f: => (StatusCode, Json)): (StatusCode, Json) =
    try f catch {
      case e: com.realityengine.engine.Snapshot.StoreUnavailable =>
        StatusCodes.ServiceUnavailable -> err(s"snapshot store unavailable: ${e.getMessage}")
    }

  private def snapshotNearest(body: Json): (StatusCode, Json) = {
    if (!snapshotStore.enabled) return snapshotsOff
    val c = body.hcursor
    val query = c.downField("isre").focus.flatMap(com.realityengine.engine.Snapshot.parseState)
      .getOrElse(return StatusCodes.UnprocessableEntity -> err("isre is {length, nonZero: [{index, value}]}"))
    val limit = c.downField("limit").focus match {
      case None => 5
      case Some(j) if j.isNull => 5
      case Some(j) => j.asNumber.map(_.toDouble).filter(d => d == math.floor(d) && d >= 1 && d <= 100).map(_.toInt)
        .getOrElse(return StatusCodes.UnprocessableEntity -> err("limit is a whole number from 1 to 100"))
    }
    StatusCodes.OK -> snapshotStore.nearest(query, limit)
  }
  private val includeMachineResultsRef  = new AtomicReference[Boolean](true)
  private val includePerceptualSpaceRef = new AtomicReference[Boolean](true)
  // Defaults stay full so no existing caller changes shape and the parity gates
  // keep comparing identical key sets until a caller opts out (SURFACE_SPEC.md,
  // "Requesting less than the full step").
  private val includeActiveRegionsRef   = new AtomicReference[Boolean](true)
  // GET /api/machines/json/:name in the list form (RealityEngine_CI#886).
  private val machineJsonSummaryRef     = new AtomicReference[Boolean](false)

  // Drop the observation surfaces the caller did not ask for.
  //
  // Omitted, not emptied: an empty array is the claim that nothing was active,
  // which is a different statement from "not requested", and the parity stage
  // compares key sets — an emptied field reads as agreement between a runtime
  // with nothing to report and one that was never asked.
  //
  // This route previously ignored the flags entirely and always emitted both
  // fields, which SURFACE_SPEC calls out directly: "A runtime that ignores
  // `compact` does not satisfy the contract."
  /** Restrict a step to the subset the caller asked for, before it is encoded.
    *
    * RealityEngine_CI#367. `POST /api/perceive` answered with the whole universe
    * on every call: measured at full corpus a single response was 1.6 MB, and a
    * contract sweep issuing thousands of them exhausted this runtime's heap
    * (`java.lang.OutOfMemoryError: Java heap space`, after which
    * `akka.jvm-exit-on-fatal-error` killed the JVM outright).
    *
    * Applied to the case class rather than to the encoded Json, unlike the
    * include/exclude trimming below: removing fields after `asJson` still pays
    * to build them, and the allocation is the defect. Selection is by sequence
    * id because a region can have more than one writer and a sequence id cannot;
    * machines are named rather than identified because ids are minted per
    * runtime and are not comparable across the quorum.
    *
    * No selector => the step is returned untouched, so the default wire is
    * unchanged byte-for-byte.
    *
    * A selector that names nothing is still a selector, and selects nothing.
    * `only: {}` used to fall through to the unfiltered step here, which made
    * the filter unfalsifiable in exactly the way the unknown-sequence-id rule
    * forbids: a caller building `sequenceIds` from a list that happened to be
    * empty was handed the whole universe and had no way to tell. Presence
    * activates the selector; content decides what it keeps (SURFACE_SPEC.md,
    * RealityEngine_CI#367).
    */
  private def selectStepSubset(step: SimulationStep, body: Json): SimulationStep = {
    val only = body.hcursor.downField("only")
    if (only.failed || !only.focus.exists(_.isObject)) step
    else {
      val seqIds   = only.get[List[String]]("sequenceIds").getOrElse(Nil).toSet
      val machines = only.get[List[String]]("machineNames").getOrElse(Nil).toSet
      // Which of this runtime's ids the requested names resolve to. The
      // caller cannot supply these: they are minted here.
      val selectedIds =
        step.machineResults.collect { case (id, mr) if machines.contains(mr.machineName) => id }.toSet
      step.copy(
        mergeBatch     = step.mergeBatch.filter(op =>
                           op.sequenceIds.exists(seqIds.contains) || selectedIds.contains(op.machineId)),
        eventBus       = step.eventBus.filter(w =>
                           seqIds.contains(w.producerSequenceId) ||
                           selectedIds.contains(w.producerMachineId) ||
                           selectedIds.contains(w.subscriberMachineId)),
        activeRegions  = step.activeRegions.filter(r => selectedIds.contains(r.machineId)),
        machineResults = step.machineResults.filter { case (id, mr) =>
                           machines.contains(mr.machineName) || selectedIds.contains(id) ||
                           step.mergeBatch.exists(op => op.machineId == id &&
                                                        op.sequenceIds.exists(seqIds.contains))
                         }
      )
    }
  }

  private def trimStepJson(step: Json, body: Json): Json = {
    val c = body.hcursor
    val compact = c.get[Boolean]("compact").getOrElse(false)
    val includeMachineResults =
      c.get[Boolean]("includeMachineResults").toOption
        .getOrElse(if (compact) false else includeMachineResultsRef.get())
    // Deliberately not implied by `compact`, which omits exactly machineResults
    // and nothing else.
    val includeActiveRegions =
      c.get[Boolean]("includeActiveRegions").toOption.getOrElse(includeActiveRegionsRef.get())
    var out = step
    if (!includeMachineResults) out = out.mapObject(_.remove("machineResults"))
    if (!includeActiveRegions)  out = out.mapObject(_.remove("activeRegions"))
    out
  }

  // Audit trail for POST /api/engine/process — what GET /api/engine/history
  // serves, on every runtime.
  //
  // This served the CES transition history instead: three runtimes, three
  // different answers from one path. C++ returned the engine-process audit
  // trail, LSP returned one list holding both audit envelopes and step records,
  // and this returned transitions. An observer reading "engine history" got a
  // different kind of thing depending on which engine answered, which is the
  // observability contract broken on a public surface (RealityEngine_CI#148).
  // The step history has its own surface at /api/perceptual-simulation/history
  // and is unaffected; the CES transition history remains available in-process
  // via engine.getHistory and is still counted by ces_history_size in
  // /api/metrics.
  private val engineHistory      = new java.util.concurrent.ConcurrentLinkedDeque[Json]()

  // The ACS vote's policy and key (SURFACE_SPEC 1.7.0, RealityEngine_CI#1175),
  // read once; the instance UUID is the instance clock's. An instance without
  // them answers a vote 503 with why.
  private lazy val acsVoter = com.realityengine.acs.AcsVote.voterFromEnv(spaceRuntime.instanceUuid)

  /** POST /api/engine/process with acsVote: a signed verdict that commits
    * nothing — no step, no clock tick, no history, no machine touched. */
  private def acsVoteRoute(body: Json): Route = {
    val refuse = (status: StatusCode, message: String) => complete(status -> Json.obj("error" -> Json.fromString(message)))
    Seq("vector", "sparseVector", "domainVectors").find(k => body.hcursor.downField(k).succeeded) match {
      case Some(k) => refuse(StatusCodes.BadRequest, s"a vote (acsVote) carries no $k")
      case None =>
        acsVoter match {
          case Left(why) => refuse(StatusCodes.ServiceUnavailable, s"this instance cannot vote: $why")
          case Right(voter) =>
            voter.vote(body.hcursor.downField("acsVote").focus.getOrElse(Json.Null)) match {
              case Left(e)        => refuse(StatusCodes.getForKey(e.status).getOrElse(StatusCodes.BadRequest), e.message)
              case Right(verdict) => complete(Json.obj("result" -> Json.obj("acsVerdict" -> verdict)))
            }
        }
    }
  }
  private val EngineHistoryLimit = 256

  /** One `outputs` element of `POST /api/engine/process`.
    *
    * Field-for-field with C++ `to_json(const OutputVector&)`
    * (`reality.cpp`) and LSP `output-vector-json` (`model.lisp`), so the three
    * runtimes emit the same element shape.
    *
    * `provenance` is emitted empty. C++ and LSP both carry a provenance chain on
    * `OutputVector`; Scala's `OutputVector` (`models/Types.scala:62`) has no such
    * field, so there is nothing to populate it from. Emitting the key keeps the
    * shape uniform — a consumer reading `provenance` gets an array on all three
    * rather than `undefined` on one. The field was empty here because this
    * runtime's `OutputVector` carried no chain; it carries one now, so the key
    * reports the evidence rather than its own absence.
    */
  private def engineOutputJson(entry: (OutputVector, Option[Vector[Double]])): Json = {
    val (ov, merged) = entry
    val base = List(
      "id"         -> Json.fromString(ov.id),
      "vector"     -> Json.arr(ov.vector.map(Json.fromDoubleOrNull): _*),
      "metadata"   -> Json.fromFields(ov.metadata.toSeq),
      "timestamp"  -> Json.fromLong(ov.timestamp),
      // The evidence chain, no longer a hardcoded empty array. The model gap the
      // comment above called "tracked separately" is filled: `OutputVector` now
      // carries `provenance`, stamped at `transition` from the same
      // `provenanceChain` C++ uses (RealityEngine_CI#410).
      "provenance" -> Json.arr(ov.provenance.map(Json.fromString): _*)
    )
    val withAsserted =
      if (ov.assertedOutputs.nonEmpty)
        base :+ ("assertedOutputs" -> Json.arr(ov.assertedOutputs.map { m =>
          Json.obj(
            "outputVectorId" -> Json.fromString(m.outputVectorId),
            "vector"         -> Json.arr(m.vector.map(Json.fromDoubleOrNull): _*),
            "provenance"     -> Json.arr(m.provenance.map(Json.fromString): _*)
          )
        }: _*))
      else base
    val mergedJson = merged match {
      case Some(v) => Json.arr(v.map(Json.fromDoubleOrNull): _*)
      case None    => Json.Null
    }
    Json.fromFields(withAsserted :+ ("mergedOutput" -> mergedJson))
  }

  private def recordEngineHistory(item: Json): Unit = {
    engineHistory.addFirst(item)
    while (engineHistory.size() > EngineHistoryLimit) engineHistory.pollLast()
  }

  private def readJsonFile(file: File): String = {
    val mtime = file.lastModified()
    val key   = file.getAbsolutePath
    jsonFileCache.get(key) match {
      case Some((cachedMtime, json)) if cachedMtime == mtime => json
      case _ =>
        val json = new String(Files.readAllBytes(file.toPath))
        jsonFileCache.update(key, (mtime, json))
        json
    }
  }

  private def collectJsonFiles(dir: File): List[File] = {
    import java.nio.file.{Files => NioFiles}
    import scala.jdk.CollectionConverters._
    NioFiles.walk(dir.toPath)
      .iterator().asScala
      .filter(p => p.toFile.isFile && p.toString.toLowerCase.endsWith(".json"))
      .map(_.toFile)
      .toList
      .sortBy(_.getAbsolutePath)
  }

  private def semanticBusRegistryFile: File = {
    sys.env.get("SEMANTIC_BUS_REGISTRY").filter(_.nonEmpty).map(new File(_)).getOrElse {
      val start = new File(machinesDir).getAbsoluteFile
      val candidates = Iterator.iterate(start)(_.getParentFile).takeWhile(_ != null).take(6).map { dir =>
        new File(new File(dir, "domains"), "semantic-bus-registry.json")
      }
      candidates.find(_.exists()).getOrElse(new File(new File(start.getParentFile, "domains"), "semantic-bus-registry.json"))
    }
  }

  private def semanticBusRegistryJson: Try[Json] = Try {
    val file = semanticBusRegistryFile
    val parsed = io.circe.parser.parse(readJsonFile(file)).fold(throw _, identity)
    if (parsed.hcursor.downField("semanticBuses").focus.exists(_.isArray)) parsed
    else throw new RuntimeException(s"invalid registry shape at ${file.getAbsolutePath}")
  }

  // OWL semantics manifest (RealityEngine_Machines semantics/abox-manifest.json):
  // per-machine semantic identity — ABox IRI + content hash — used for
  // cross-engine semantic-equivalence checks (roadmap milestone M4).
  private def semanticsManifestFile: File = {
    sys.env.get("SEMANTICS_MANIFEST").filter(_.nonEmpty).map(new File(_)).getOrElse {
      val start = new File(machinesDir).getAbsoluteFile
      val candidates = Iterator.iterate(start)(_.getParentFile).takeWhile(_ != null).take(6).map { dir =>
        new File(new File(dir, "semantics"), "abox-manifest.json")
      }
      candidates.find(_.exists()).getOrElse(new File(new File(start.getParentFile, "semantics"), "abox-manifest.json"))
    }
  }

  private def semanticsManifestJson: Try[Json] = Try {
    io.circe.parser.parse(readJsonFile(semanticsManifestFile)).fold(throw _, identity)
  }

  // machine name -> (manifest key, manifest entry); sorted for determinism.
  /** The manifest's machines by its own key, `<domain>/<stem>` (`core/<stem>`
    * outside `domains/`): the catalog's lookup, which never opens a file
    * (SURFACE_SPEC "The corpus file catalog", RealityEngine_CI#677). */
  private def semanticsByKey: Map[String, Json] =
    semanticsManifestJson.toOption
      .flatMap(_.hcursor.downField("machines").as[Map[String, Json]].toOption)
      .getOrElse(Map.empty)

  /** `relFile` → manifest key: without `.json`, `domains/` removed, else
    * prefixed `core/`, as C++ and LSP derive it. */
  private[api] def semanticsKeyForRel(relFile: String): String = {
    val noExt = if (relFile.endsWith(".json")) relFile.dropRight(5) else relFile
    if (noExt.startsWith("domains/")) noExt.drop("domains/".length) else s"core/$noExt"
  }

  private def semanticsByName: Map[String, (String, Json)] =
    semanticsManifestJson.toOption
      .flatMap(_.hcursor.downField("machines").as[Map[String, Json]].toOption)
      .map(_.toSeq.sortBy(_._1).flatMap { case (key, entry) =>
        entry.hcursor.get[String]("name").toOption.map(name => name -> (key, entry))
      }.toMap)
      .getOrElse(Map.empty)

  // Staging buffer for chunk-based simulation configure protocol
  private val sequenceBuffer = new AtomicReference[Vector[Vector[Double]]](Vector.empty)
  private val sequenceBufferConfig = new AtomicReference[Option[(RegionMapping, Long, Option[Int])]](None)

  // Auto-play scheduler
  private val autoPlayTask = new AtomicReference[Option[Cancellable]](None)

  // SSE broadcast hub — dropHead means slow subscribers always see the latest step,
  // never accumulate a backlog that would stall the PE.x.RE.x.PE cycle.
  private val (sseQueue, sseBroadcast) = {
    implicit val m: Materializer = Materializer(system)
    Source.queue[SimulationStep](1, OverflowStrategy.dropHead)
      .toMat(BroadcastHub.sink[SimulationStep](bufferSize = 1))(Keep.both)
      .run()
  }

  // Serialises the auto-play tick with every call that resets, configures or
  // steps the simulation. Without it a tick could check isRunning, a reset
  // could land, and the tick's step() then ran on the reset state: a reset
  // during auto-play left currentStep at 1 here and 0 on C++ and LSP, whose
  // steps and resets already exclude each other (RealityEngine_CI#489).
  private val simLock = new Object

  private def cancelAutoPlay(): Unit = {
    autoPlayTask.getAndSet(None).foreach(_.cancel())
  }

  private def startAutoPlay(delayMs: Long): Unit = {
    cancelAutoPlay()
    val task = system.scheduler.scheduleWithFixedDelay(0.milliseconds, delayMs.milliseconds) { () =>
      // Step only while the run is live. A reset or a recommit stops the run
      // without cancelling this task, and step() does not check isRunning, so
      // the task used to keep walking the sequence after a reset
      // (RealityEngine_CI#489).
      simLock.synchronized {
        if (!spaceRuntime.getIsRunning) cancelAutoPlay()
        else spaceRuntime.step() match {
          case None       => cancelAutoPlay()
          case Some(step) => sseQueue.offer(step); ()
        }
      }
    }
    autoPlayTask.set(Some(task))
  }

  implicit val exceptionHandler: ExceptionHandler = ExceptionHandler {
    case e: NoSuchElementException => complete(StatusCodes.NotFound      -> Json.obj("error" -> Json.fromString(e.getMessage)))
    case e: IllegalArgumentException => complete(StatusCodes.BadRequest   -> Json.obj("error" -> Json.fromString(e.getMessage)))
    case e: Exception              => complete(StatusCodes.InternalServerError -> Json.obj("error" -> Json.fromString(e.getMessage)))
  }

  // ── Startup: load machine JSON files ─────────────────────────────────────

  def loadDefaultMachines(): Unit = {
    val dir = new File(machinesDir)
    if (!dir.exists()) { println(s"Machines directory not found: $machinesDir"); return }

    // Auto-discover every .json file in the machines directory so newly-added
    // example machines (DC*, AIWellnessCoach, future additions) get loaded
    // without having to edit this list. Sorted for stable, reproducible
    // startup logs.
    val jsonFiles = collectJsonFiles(dir)

    if (jsonFiles.isEmpty) {
      println(s"No machine JSON files found in $machinesDir")
      return
    }

    var loaded = 0; var failed = 0
    println(s"Loading ${jsonFiles.length} example machines from $machinesDir...")

    jsonFiles.foreach { file =>
      val filename = file.getName
      Try {
        val json     = readJsonFile(file)
        val baseName = filename.replaceAll("\\.json$", "").toLowerCase.replaceAll("[^a-z0-9]+", "-")
        val machine  = MachineLoader.loadFromJson(json, Some(s"machine-$baseName"))
        machine.sourceFile = Some(filename)
        addMachineToSystem(machine)
        println(s"  ✓ ${machine.name} loaded from $filename")
        loaded += 1
      }.failed.foreach { e =>
        e match {
          case nd: com.realityengine.services.NotDisjoint =>
            println(s"  ✗ Refused $filename (${nd.machine}): ${nd.error}: ${nd.events.mkString(", ")}")
          case _ => println(s"  ✗ Failed to load $filename: ${e.getMessage}")
        }
        failed += 1
      }
    }
    println(s"\nMachine loading complete: $loaded loaded, $failed failed")
  }

  /** Resolve a name conflict by versioning the REQUESTED machine and
    * reallocating its regions. Returns true when it versioned.
    *
    * SURFACE_SPEC, "POST /api/machines always ingests". The route must never
    * reject a resident name and never replace the machine holding it — it used
    * to mint a fresh id and keep the requested name, so two resident machines
    * answered to one name and a caller's bad retry became corrupted engine state
    * (RealityEngine_CI#357).
    *
    * "Resident" is runtime state: a machine previously ingested and still held in
    * THIS engine's machine corpus. DELETE frees the name, and the next POST of it
    * is not a conflict — no suffix, declared mapping honoured.
    *
    * The allocation is fixed rather than free because regions are NOT
    * engine-scoped the way ids are: mergeBatch carries region.offset,
    * activeRegions is ordered on it, and the merge batch is ordered by
    * (machineName, region.offset). An allocator choosing differently per runtime
    * would place every conflicted machine's output somewhere different on each
    * engine, and every comparison over those fields would report an allocation
    * difference as an engine divergence.
    */
  private def versionOnConflict(machine: Machine): Boolean = {
    val resident = engine.getAllMachines.map(_.name).toSet
    if (!resident.contains(machine.name)) return false

    // The requested name's BASE — its trailing " v<n>" removed, if it has one.
    // Appending to the requested name verbatim would give "Foo v2 v2" and then
    // "Foo v2 v2 v2", so a caller re-posting what it received would drift
    // further from the base on every attempt. Recovering the base keeps one
    // version sequence per machine name however the caller addresses it.
    val base = machine.name.replaceFirst(" v\\d+$", "")
    machine.name = Iterator.from(2).map(n => s"$base v$n").find(!resident.contains(_)).get

    // The declared mapping is DISCARDED. A machine with no mapping cannot be
    // given one — it never enters the perceptual space — so it is ingested under
    // the versioned name with nothing allocated.
    machine.perceptualMapping.foreach { pm =>
      val base = spaceRuntime.getPerceptualSpace.getPerceptualVector.length
      machine.perceptualMapping = Some(pm.copy(
        input  = RegionMapping(base, pm.input.length),
        output = RegionMapping(base + pm.input.length, pm.output.length)))
    }
    true
  }

  /** A clone changes only through recycle: PUT, PATCH or DELETE on one would
    * leave its block held by a machine that no longer exists. */
  // SURFACE_SPEC "CESs are disjoint": nothing is interned.
  private def notDisjointJson(e: com.realityengine.services.NotDisjoint): Json = Json.obj(
    "error" -> Json.fromString(e.error), "machine" -> Json.fromString(e.machine),
    "events" -> Json.arr(e.events.map(Json.fromString): _*))

  private def cloneRefused: Route =
    complete(StatusCodes.Conflict -> Json.obj("error" -> Json.fromString(
      "a clone changes only through POST /api/engine/recycle/machine/:cloneId")))

  /** The replica clone (SURFACE_SPEC "Replica clone: no asset, no envelope";
    * RealityEngine_CI#935): the machine cloned for another instance, a sandbox
    * replica. Nothing is registered, allocated or counted, and no cloneable
    * gate applies. The answer is the declared form exactly as the corpus
    * fingerprint hashes it (PerceptualSpaceRuntime.refreshCorpusFacts), with
    * its line hash. */
  private def replicaClone(machineId: String): Route =
    engine.getMachine(machineId) match {
      case None => complete(StatusCodes.NotFound -> Json.obj("error" -> Json.fromString("Machine not found")))
      case Some(m) =>
        val declared = if (m.declared.isObject) m.declared else Json.obj("name" -> Json.fromString(m.name))
        val asset = m.cloneOf.map { template =>
          Json.obj(
            "assetId"    -> Json.fromString(m.assetId.getOrElse("")),
            "envelopeId" -> Json.fromString(m.envelopeId.getOrElse("")),
            "cloneOf"    -> Json.fromString(template),
            "cloneId"    -> Json.fromString(machineId)
          ).deepMerge(cloneSpace.byId(machineId).fold(Json.obj())(c => Json.obj("generation" -> Json.fromLong(c.generation))))
        }
        complete(Json.obj(
          "replica"        -> Json.True,
          "machineId"      -> Json.fromString(machineId),
          "engineInstance" -> (if (engineInstance.isEmpty) Json.Null else Json.fromString(engineInstance)),
          "name"           -> Json.fromString(m.name),
          "sha256"         -> Json.fromString(Kline.sha256Hex(Kline.jcs(declared))),
          "declared"       -> declared
        ).deepMerge(asset.fold(Json.obj())(a => Json.obj("asset" -> a))))
    }

  private def cloneMachine(machineId: String, asset: String, envelope: String): Route = {
    def refuse(status: StatusCode, message: String, extra: (String, Json)*): Route =
      complete(status -> Json.obj(("error" -> Json.fromString(message)) +: extra: _*))
    engine.getMachine(machineId) match {
      case None => refuse(StatusCodes.NotFound, "Machine not found")
      case Some(template) if template.cloneOf.isDefined =>
        refuse(StatusCodes.BadRequest, "a clone is not cloneable", "reason" -> Json.fromString("clone"))
      case Some(template) =>
        val verdict = CloneSpace.assess(template, CloneSpace.busTargetFiles(engine.getAllMachines))
        val held    = cloneSpace.byEnvelope(envelope)
        if (!verdict.cloneable)
          refuse(StatusCodes.BadRequest, "machine is not cloneable", "reason" -> Json.fromString(verdict.reason.getOrElse("")))
        else if (engineInstance.isEmpty) refuse(StatusCodes.Conflict, "engine launched without an INSTANCE_ID")
        else if (held.exists(_.machineId == machineId)) complete(held.get.toJson) // a retried dispatch
        else if (held.isDefined) refuse(StatusCodes.Conflict, s"envelope $envelope holds a clone of another machine")
        else if (cloneSpace.liveOf(machineId) >= cloneSpace.maxActive) refuse(StatusCodes.Conflict, "template is at clone.maxActive")
        else cloneSpace.lowestFreeBlock match {
          case None => refuse(StatusCodes.Conflict, "the clone band has no free block")
          case Some(block) =>
            val pm = template.perceptualMapping.get
            val c = CloneSpace.Clone(s"$machineId.$engineInstance.$envelope", machineId, engineInstance, envelope, asset,
                                     block, cloneSpace.generation(block), pm.input.length, pm.output.length, verdict.folded)
            addMachineToSystem(CloneSpace.cloneMachine(template, c))
            cloneSpace.add(c)
            complete(StatusCodes.Created -> c.toJson)
        }
    }
  }

  private def recycleClone(cloneId: String, generation: Long): Route =
    cloneSpace.byId(cloneId) match {
      case None => complete(StatusCodes.NotFound -> Json.obj("error" -> Json.fromString(s"No live clone $cloneId")))
      case Some(c) if c.generation != generation =>
        complete(StatusCodes.Conflict -> Json.obj("error" -> Json.fromString("generation is not the clone's"),
                                                  "generation" -> Json.fromLong(c.generation)))
      case Some(c) =>
        engine.removeMachine(cloneId); spaceRuntime.removeMachine(cloneId)
        val next = cloneSpace.recycle(cloneId)
        complete(Json.obj("cloneId" -> Json.fromString(cloneId), "block" -> c.blockJson, "generation" -> Json.fromLong(next)))
    }

  /** A route's :id is a machine id or its corpus name (SURFACE_SPEC "Re-deployment"). */
  private def resolveMachineId(key: String): Option[String] =
    engine.getMachine(key).map(_.id).orElse(engine.getAllMachines.find(_.name == key).map(_.id))

  /** The machine's line hash in sha256/resident-declared-v1. */
  private def declaredDigest(m: Machine): String =
    Kline.sha256Hex(Kline.jcs(if (m.declared.isObject) m.declared else Json.obj("name" -> Json.fromString(m.name))))

  // ── Each machine's notification edge and clearer, added at load (SURFACE_SPEC
  // "Re-deployment"; owner, 2026-12-04; RealityEngine_CI#972) ─────────────
  // The cell is the machine's in <machinesDir>/../domains/mutation-bus-
  // allocation.json; one it does not name takes the band's lowest free cell.
  private lazy val notificationAllocation: Option[(Int, Int, scala.collection.mutable.Map[String, Int])] = {
    val file = new File(new File(machinesDir).getAbsoluteFile.getParentFile, "domains/mutation-bus-allocation.json")
    if (!file.exists()) None
    else Try {
      val j = io.circe.parser.parse(new String(java.nio.file.Files.readAllBytes(file.toPath), "UTF-8")).toOption.get
      val c = j.hcursor
      val cells = scala.collection.mutable.Map.empty[String, Int]
      c.downField("cells").as[Map[String, Int]].getOrElse(Map.empty).foreach { case (n, cell) => cells(n) = cell }
      println(s"Reality Engine notification cells — ${cells.size} allocated")
      (c.downField("band").get[Int]("offset").getOrElse(-1), c.downField("band").get[Int]("length").getOrElse(0), cells)
    }.toOption.filter(_._1 >= 0)
  }

  private def addNotification(m: Machine): Unit = notificationAllocation.foreach { case (offset, length, cells) =>
    if (m.cloneOf.isEmpty && m.notificationBus.isEmpty) cells.synchronized {
      val cell = cells.get(m.name).orElse {
        val used = cells.values.toSet
        (offset until offset + length).find(c => !used.contains(c)).map { c => cells(m.name) = c; c }
      }
      cell.foreach { a =>
        val bus = s"mutation/${m.name}"
        val region = Json.obj("offset" -> Json.fromInt(a), "length" -> Json.fromInt(1))
        val edge = Json.obj("id" -> Json.fromString(bus), "type" -> Json.fromString("mutation-bus"),
          "role" -> Json.fromString("notification"), "busInputRegion" -> region, "busOutputRegion" -> region,
          "synthesized" -> Json.True)
        val ics = m.metadata.get("interconnections").flatMap(_.asArray).getOrElse(Vector.empty)
        m.metadata = m.metadata + ("interconnections" -> Json.fromValues(ics :+ edge))
        m.buses = m.buses + (bus -> (RegionMapping(a, 1), RegionMapping(a, 1)))
        m.notificationBus = Some(bus)
        m.addSequence(MachineLoader.loadSequenceFromJson(io.circe.parser.parse(
          s"""{"id":"mutation-notify-clear","name":"R = a -> !a","bus":${Json.fromString(bus).noSpaces},
             |"metadata":{"synthesized":true},"events":[{"id":"mutation-notify-a","isInitial":true,
             |"elements":[{"value":1,"threshold":0.5}],"outputEvents":[{"id":"mutation-notify-not-a","vector":[0]}]}]}""".stripMargin).toOption.get,
          m.matchAlgorithm))
      }
    }
  }

  private def addMachineToSystem(machine: Machine): Unit = {
    addNotification(machine)
    engine.addMachine(machine)
    if (machine.perceptualMapping.isDefined) {
      spaceRuntime.addMachine(machine)
      println(s"""  ✓ Machine "${machine.name}" registered with the perceptual space runtime""")
    }
  }

  // ── Helpers ───────────────────────────────────────────────────────────────

  /** The transitionsInhibited control, in the shape SURFACE_SPEC declares.
    *
    * `default` is the specification's value, restated in the reply so a reader
    * sees what the runtime is supposed to hold as well as what it does.
    */
  /** A control in the five-field shape SURFACE_SPEC declares.
    *
    * `default` is the specification's value, restated in the response so a
    * reader can see what this runtime is supposed to hold as well as what it
    * does hold. Those are different questions, and `/api/runtime/options`
    * answers only the second — which is how a runtime someone had written to
    * became indistinguishable from one shipped that way.
    */
  private def controlJson(name: String, scope: String, value: Json, declaredDefault: Json): Json =
    Json.obj(
      "name"    -> Json.fromString(name),
      "scope"   -> Json.fromString(scope),
      "value"   -> value,
      "default" -> declaredDefault,
      "mutable" -> Json.True
    )

  private def transitionsInhibitedControl(): Json =
    controlJson("transitionsInhibited", "machine",
      Json.fromFields(engine.getAllMachines.map(m => m.id -> Json.fromBoolean(m.transitionsInhibited))),
      Json.False)


  /** The clock as every surface reports it: {instance, lamport, commit, step} (#600). */
  private def clockJson(instance: String, lamport: Long, commit: Long, step: Long): Json =
    Json.obj("instance" -> Json.fromString(instance),
             "lamport"  -> Json.fromLong(lamport),
             "commit"   -> Json.fromLong(commit),
             "step"     -> Json.fromLong(step))

  /** A committed step's reply with its clock, so a PE can key what it records
    * by the RE's (instance, commit) (SURFACE_SPEC "Identity, clock and parity"). */
  private def withStepClock(stepJson: Json, stepNumber: Long): Json =
    withStepFacts(spaceRuntime.clockForStep(stepNumber) match {
      case Some((lamport, commit)) =>
        stepJson.mapObject(_.add("clock", clockJson(spaceRuntime.instanceUuid, lamport, commit, stepNumber)))
      case None => stepJson
    }, stepNumber)

  /** What the step reports beside its clock (SURFACE_SPEC 1.3.0, #972): the
    * corpus it ran under, its K-line delta, what was re-deployed before it, and
    * on each merge entry the K-lines that asserted it. */
  private def withStepFacts(stepJson: Json, stepNumber: Long): Json = {
    val (fingerprint, capture, delta) = spaceRuntime.stepFacts(stepNumber)
    val asserted = delta.map(_.asserted).getOrElse(Map.empty[(String, String), String])
    val klinesJson =
      if (!capture) Json.Null
      else Json.obj(
        "opened"       -> Json.arr(delta.map(_.opened).getOrElse(Vector.empty): _*),
        "closed"       -> Json.arr(delta.map(_.closed).getOrElse(Vector.empty): _*),
        "sustainEnded" -> Json.arr(delta.map(_.sustainEnded).getOrElse(Vector.empty).map(Json.fromString): _*))
    stepJson.mapObject { o =>
      val batch = o("mergeBatch").flatMap(_.asArray).map { ops =>
        Json.fromValues(ops.map { op =>
          val c = op.hcursor
          val machine = c.get[String]("machineName").getOrElse("")
          val ids = c.get[List[String]]("sequenceIds").getOrElse(Nil).flatMap(s => asserted.get((machine, s)))
            .distinct.sortWith(Kline.bytesLess)
          op.mapObject(_.add("klines", Json.arr(ids.map(Json.fromString): _*)))
        })
      }
      val withBatch = batch.fold(o)(b => o.add("mergeBatch", b))
      withBatch
        .add("corpus", Json.obj("algorithm" -> Json.fromString("sha256/resident-declared-v1"),
                                "fingerprint" -> Json.fromString(fingerprint)))
        .add("klines", klinesJson)
        .add("redeployed", Json.arr(spaceRuntime.redeployedFor(stepNumber): _*))
    }
  }

  /** Records as GET /api/arbitration lists them. `canonical` is the retention
    * mode (RealityEngine_CI#296): records by cell, contributions by
    * (provider, originId, cesId, outputVectorId), and a machine contribution's
    * outputVectorId as the contract's "0" -- the other runtimes pin it there
    * since outputIndex went, and this one emitted null (baseline finding E).
    * Without it the legacy order and fields are kept exactly.
    *
    * `cesId` is an opaque key, not a sequence identifier (FOLD_PLACEMENT.md
    * A3): a machine contribution carries the comma-joined, sorted,
    * deduplicated set of the sequences that folded into it, so a reader must
    * not split it and look a sequence up. A one-element set renders as the
    * bare id. */
  private def arbitrationRecordsJson(records: List[Arbiter.ArbitrationRecord], canonical: Boolean): Json = {
    def normalised(c: Arbiter.Contribution) =
      if (canonical && c.provider == "machine" && c.outputVectorId.isEmpty) c.copy(outputVectorId = Some("0"))
      else c
    def ordered(cs: List[Arbiter.Contribution]) = {
      val ns = cs.map(normalised)
      if (canonical) ns.sortBy(c => (c.provider, c.originId, c.cesId.getOrElse(""), c.outputVectorId.getOrElse("")))
      else ns
    }
    def contrib(c: Arbiter.Contribution) = Json.obj(
      "provider"       -> Json.fromString(c.provider),
      "determinism"    -> Json.fromString(c.determinism),
      "originId"       -> Json.fromString(c.originId),
      "cesId"          -> c.cesId.map(Json.fromString).getOrElse(Json.Null),
      "outputVectorId" -> c.outputVectorId.map(Json.fromString).getOrElse(Json.Null),
      "ragStatusCode"  -> c.ragStatusCode.map(Json.fromString).getOrElse(Json.Null),
      "value"          -> Json.fromDoubleOrNull(c.value))
    Json.arr((if (canonical) records.sortBy(_.cell) else records).map { r =>
      Json.obj(
        "instant"      -> Json.fromInt(r.instant),
        "cell"         -> Json.fromInt(r.cell),
        "rule"         -> Json.fromString(r.rule),
        "resolved"     -> Json.fromDoubleOrNull(r.resolved),
        "contributors" -> Json.arr(ordered(r.contributors).map(contrib): _*),
        "suppressed"   -> Json.arr(ordered(r.suppressed).map(contrib): _*))
    }: _*)
  }

  /** One retained step: its records, canonically ordered, under its clock. */
  private def err(message: String): Json = Json.obj("error" -> Json.fromString(message))
  private def snapshotsOff: (StatusCode, Json) = StatusCodes.ServiceUnavailable -> err("snapshots are disabled")

  /** A snapshot's controls, machine controls, overrides and arbitration, by corpus
    * machine name (SURFACE_SPEC "The snapshot body"). */
  private def snapshotParts(from: Long, to: Long): (Json, Json, Json, Json) = {
    val machines = engine.getAllMachines
    val nameOf = machines.map(m => m.id -> m.name).toMap
    val controls = engineControls.filter(_.scope == "engine").map(c =>
      c.name -> c.read().hcursor.downField("value").focus.getOrElse(Json.Null))
    val machineControls = engineControls.filter(_.scope == "machine").flatMap { c =>
      c.read().hcursor.downField("value").focus.flatMap(_.asObject).toList.flatMap(_.toList.flatMap {
        case (id, v) => nameOf.get(id).map(n => (n, c.name, v))
      })
    }.groupBy(_._1).map { case (n, xs) => n -> Json.fromFields(xs.map(x => x._2 -> x._3)) }
    val overrides = machines.map { m =>
      val j = m.toJson.hcursor
      m.name -> Json.obj(
        "arbiterRule" -> j.downField("arbiterRule").focus.getOrElse(Json.Null),
        "outputMergeTransformation" -> j.downField("outputMergeTransformation").focus.getOrElse(Json.Null),
        "outputMergeLocked" -> Json.fromBoolean(m.outputMergeLocked))
    }
    val arbitration =
      if (!spaceRuntime.getArbitrationRetention) Json.Null
      else Json.arr(spaceRuntime.retainedArbitration.collect {
        case (step, clockAt, records) if step >= from && step <= to => arbitrationStepJson(step, clockAt, records)
      }: _*)
    (Json.fromFields(controls), Json.fromFields(machineControls), Json.fromFields(overrides), arbitration)
  }

  private def snapshotCapture(body: Json): (StatusCode, Json) = {
    if (!snapshotStore.enabled) return snapshotsOff
    val c = body.hcursor
    val names = engine.getAllMachines.map(_.name).toSet
    val scope: Option[Set[String]] = c.downField("scope").focus match {
      case None => None
      case Some(j) if j.isNull || j.asString.contains("corpus") => None
      case Some(j) if j.isArray => Some(j.asArray.get.flatMap(_.asString).toSet)
      case _ => return StatusCodes.UnprocessableEntity -> err("scope is \"corpus\" or a list of machine names")
    }
    scope.getOrElse(Set.empty).find(n => !names.contains(n)).foreach(n =>
      return StatusCodes.UnprocessableEntity -> err(s"no machine $n"))
    val scopeGiven = c.downField("scope").focus.exists(j => j.isArray || j.asString.contains("corpus"))
    def step(k: String): Either[Unit, Option[Long]] = c.downField(k).focus match {
      case None => Right(None)
      case Some(j) if j.isNull => Right(None)
      case Some(j) => j.asNumber.flatMap(_.toLong).filter(_ >= 0).map(v => Right(Some(v))).getOrElse(Left(()))
    }
    val (from, to) = (step("from"), step("to")) match {
      case (Right(f), Right(t)) => (f, t)
      case _ => return StatusCodes.UnprocessableEntity -> err("from and to are step numbers")
    }
    val to_ = to.orElse(from).getOrElse(spaceRuntime.snapshotNewestStep)
    val (controls, machineControls, overrides, arbitration) = snapshotParts(from.getOrElse(to_), to_)
    spaceRuntime.captureSnapshot(scope, scopeGiven, from, to, controls, machineControls, overrides, arbitration) match {
      case Left((status, e)) => StatusCode.int2StatusCode(status) -> e
      case Right(snap) =>
        val id = com.realityengine.engine.Snapshot.idOf(snap)
        snapshotStore.put(id, snap)
        StatusCodes.OK -> Json.obj("id" -> Json.fromString(id), "digest" -> snap.hcursor.downField("digest").focus.get,
          "span" -> snap.hcursor.downField("kline").downField("span").focus.get)
    }
  }

  private def snapshotRestore(body: Json): (StatusCode, Json) = {
    if (!snapshotStore.enabled) return snapshotsOff
    val c = body.hcursor
    val snap = c.downField("snapshot").focus.filter(_.isObject).orElse(
      c.get[String]("id").toOption.map(id => snapshotStore.get(id).getOrElse(return StatusCodes.NotFound -> err(s"no snapshot $id"))))
      .getOrElse(return StatusCodes.UnprocessableEntity -> err("body is {id} or {snapshot}"))
    val s = snap.hcursor
    if (!s.get[String]("format").toOption.contains("re-snapshot/1")) return StatusCodes.UnprocessableEntity -> err("unknown format")
    if (!s.get[String]("digest").toOption.contains(com.realityengine.engine.Snapshot.digest(snap)))
      return StatusCodes.UnprocessableEntity -> err("the digest does not match the body")
    val expected = s.downField("corpus").get[String]("fingerprint").getOrElse("")
    val actual = spaceRuntime.currentCorpusFingerprint
    if (expected != actual) return StatusCodes.Conflict -> Json.obj("error" -> Json.fromString("corpus mismatch"),
      "expected" -> Json.fromString(expected), "actual" -> Json.fromString(actual))
    // Controls first: historyLimit bounds what follows.
    s.downField("controls").focus.flatMap(_.asObject).foreach(_.toList.foreach { case (name, v) =>
      engineControls.find(ec => ec.name == name && ec.scope == "engine").foreach(ec =>
        ec.write(Json.obj("value" -> v)).left.foreach(r => return StatusCodes.UnprocessableEntity -> err(r.message)))
    })
    val byName = engine.getAllMachines.map(m => m.name -> m).toMap
    s.downField("machineControls").focus.flatMap(_.asObject).foreach(_.toList.foreach { case (name, per) =>
      for (m <- byName.get(name); v <- per.hcursor.get[Boolean]("transitionsInhibited").toOption) m.transitionsInhibited = v
    })
    s.downField("machineOverrides").focus.flatMap(_.asObject).foreach(_.toList.foreach { case (name, o) =>
      byName.get(name).foreach { m =>
        o.hcursor.get[String]("outputMergeTransformation").toOption.foreach(t =>
          m.outputMergeTransformation = OutputMergeTransformation.normalise(Some(t)))
        o.hcursor.get[Boolean]("outputMergeLocked").toOption.foreach(m.outputMergeLocked = _)
      }
    })
    val step = spaceRuntime.restoreSnapshot(snap)
    StatusCodes.OK -> Json.obj("digest" -> s.downField("digest").focus.get, "step" -> Json.fromLong(step))
  }

  private def arbitrationStepJson(step: Long, clockAt: (Long, Long), records: List[Arbiter.ArbitrationRecord]): Json =
    Json.obj(
      "clock"           -> clockJson(spaceRuntime.instanceUuid, clockAt._1, clockAt._2, step),
      "registryEntries" -> Json.fromInt(com.realityengine.engine.ArbitrationRegistry.size),
      "registrySource"  -> com.realityengine.engine.ArbitrationRegistry.source
                             .map(Json.fromString).getOrElse(Json.Null),
      "shards"          -> Json.fromInt(com.realityengine.engine.ArbiterParallelism.shards),
      "count"           -> Json.fromInt(records.length),
      "records"         -> arbitrationRecordsJson(records, canonical = true))

  private def engineControls: List[EngineControl] = {
    // An engine-scoped boolean, written once rather than four times so the four
    // cannot drift apart the way the runtimes they mirror did.
    def booleanControl(name: String, ref: AtomicReference[Boolean], declaredDefault: Boolean): EngineControl = {
      def current(): Json = controlJson(name, "engine", Json.fromBoolean(ref.get()), Json.fromBoolean(declaredDefault))
      EngineControl(name, "engine", () => current(),
        body => body.hcursor.get[Boolean]("value").toOption match {
          case None        => Left(ControlRefusal(s"$name requires a boolean `value`", StatusCodes.BadRequest))
          case Some(value) => ref.set(value); Right(current())
        },
        () => { ref.set(declaredDefault); current() })
    }

    def cloneMaxActiveJson(): Json =
      controlJson("clone.maxActive", "engine", Json.fromInt(cloneSpace.maxActive), Json.fromInt(CloneSpace.MaxActiveDefault))

    def phaseDetailJson(): Json =
      controlJson("phaseDetail", "engine", Json.fromBoolean(spaceRuntime.getPhaseDetail), Json.False)

    def historyLimitJson(): Json =
      controlJson("historyLimit", "engine", Json.fromInt(historyLimitRef.get()), Json.fromInt(250))

    // Retention off is the legacy escape (RealityEngine_CI#296): the legacy
    // response, and nothing kept per step.
    def arbitrationRetentionJson(): Json =
      controlJson("arbitrationRetention", "engine",
                  Json.fromBoolean(spaceRuntime.getArbitrationRetention), Json.False)
    def arbitrationWindowJson(): Json =
      controlJson("arbitrationWindow", "engine", Json.fromInt(spaceRuntime.getArbitrationWindow),
                  Json.fromInt(PerceptualSpaceRuntime.ArbitrationWindowDefault))

    List(
      EngineControl("arbitrationRetention", "engine", () => arbitrationRetentionJson(),
        body => body.hcursor.get[Boolean]("value").toOption match {
          case None     => Left(ControlRefusal("arbitrationRetention requires a boolean `value`",
                                               StatusCodes.BadRequest))
          case Some(on) => spaceRuntime.setArbitrationRetention(on); Right(arbitrationRetentionJson())
        },
        () => { spaceRuntime.setArbitrationRetention(false); arbitrationRetentionJson() }),
      EngineControl("arbitrationWindow", "engine", () => arbitrationWindowJson(),
        body => body.hcursor.get[Int]("value").toOption match {
          case Some(v) if v >= 0 && v <= PerceptualSpaceRuntime.ArbitrationWindowMax =>
            spaceRuntime.setArbitrationWindow(v); Right(arbitrationWindowJson())
          case _ => Left(ControlRefusal(
            s"arbitrationWindow requires a whole-number `value` in [0, ${PerceptualSpaceRuntime.ArbitrationWindowMax}]",
            StatusCodes.BadRequest))
        },
        () => {
          spaceRuntime.setArbitrationWindow(PerceptualSpaceRuntime.ArbitrationWindowDefault)
          arbitrationWindowJson()
        }),
      // The bound on live clones of one template on this engine instance
      // (SURFACE_SPEC.md, "The clone space"). Lowering it below the live count
      // refuses new clones of that template until the count falls; it never
      // recycles one.
      EngineControl("clone.maxActive", "engine", () => cloneMaxActiveJson(),
        body => body.hcursor.get[Int]("value").toOption match {
          case Some(v) if v >= 0 && v <= CloneSpace.Blocks => cloneSpace.maxActive = v; Right(cloneMaxActiveJson())
          case _ => Left(ControlRefusal(
            s"clone.maxActive requires a whole-number `value` in [0, ${CloneSpace.Blocks}]", StatusCodes.BadRequest))
        },
        () => { cloneSpace.maxActive = CloneSpace.MaxActiveDefault; cloneMaxActiveJson() }),
      EngineControl("historyLimit", "engine", () => historyLimitJson(),
        body => {
          // A negative limit is refused rather than stored, where it would make
          // the bound stop bounding anything. `get[Int]` already refuses a
          // fractional value.
          body.hcursor.get[Int]("value").toOption match {
            case Some(v) if v >= 0 => historyLimitRef.set(v); spaceRuntime.snapshotLimit = v; Right(historyLimitJson())
            case _ => Left(ControlRefusal("historyLimit requires a non-negative whole-number `value`",
                                          StatusCodes.BadRequest))
          }
        },
        () => { historyLimitRef.set(250); spaceRuntime.snapshotLimit = 250; historyLimitJson() }),
      // Step phase timing on every runtime (SURFACE_SPEC.md, "phaseDetail").
      EngineControl("phaseDetail", "engine", () => phaseDetailJson(),
        body => body.hcursor.get[Boolean]("value").toOption match {
          case None     => Left(ControlRefusal("phaseDetail requires a boolean `value`", StatusCodes.BadRequest))
          case Some(on) => spaceRuntime.setPhaseDetail(on); Right(phaseDetailJson())
        },
        () => { spaceRuntime.setPhaseDetail(false); phaseDetailJson() }),
      booleanControl("includeActiveRegions", includeActiveRegionsRef, true),
      booleanControl("includeMachineResults", includeMachineResultsRef, true),
      booleanControl("includePerceptualSpace", includePerceptualSpaceRef, true),
      // K-lines (RealityEngine_CI#603; SURFACE_SPEC "Controls").
      EngineControl("klineCapture", "engine",
        () => controlJson("klineCapture", "engine", Json.fromBoolean(spaceRuntime.klineCapture), Json.False),
        body => body.hcursor.get[Boolean]("value").toOption match {
          case None => Left(ControlRefusal("klineCapture requires a boolean `value`", StatusCodes.BadRequest))
          case Some(on) =>
            spaceRuntime.setKlineCapture(on)
            Right(controlJson("klineCapture", "engine", Json.fromBoolean(spaceRuntime.klineCapture), Json.False))
        },
        () => {
          spaceRuntime.setKlineCapture(false)
          controlJson("klineCapture", "engine", Json.fromBoolean(spaceRuntime.klineCapture), Json.False)
        }),
      EngineControl("klineFeedbackHops", "engine",
        () => controlJson("klineFeedbackHops", "engine", Json.fromInt(spaceRuntime.klineFeedbackHops), Json.fromInt(3)),
        body => body.hcursor.get[Int]("value").toOption match {
          case Some(v) if v >= 0 && v <= 16 =>
            spaceRuntime.setKlineFeedbackHops(v)
            Right(controlJson("klineFeedbackHops", "engine", Json.fromInt(v), Json.fromInt(3)))
          case _ => Left(ControlRefusal("klineFeedbackHops requires a whole-number `value` in [0, 16]", StatusCodes.BadRequest))
        },
        () => {
          spaceRuntime.setKlineFeedbackHops(3)
          controlJson("klineFeedbackHops", "engine", Json.fromInt(3), Json.fromInt(3))
        }),
      // klineMaxSpan, applied to K-lines that open after it changes (SURFACE_SPEC "Windows").
      EngineControl("klineMaxSpan", "engine",
        () => controlJson("klineMaxSpan", "engine", Json.fromInt(spaceRuntime.klineMaxSpan), Json.fromInt(256)),
        body => body.hcursor.get[Int]("value").toOption match {
          case Some(v) if v >= 1 && v <= 65536 =>
            spaceRuntime.setKlineMaxSpan(v)
            Right(controlJson("klineMaxSpan", "engine", Json.fromInt(v), Json.fromInt(256)))
          case _ => Left(ControlRefusal("klineMaxSpan requires a whole-number `value` in [1, 65536]", StatusCodes.BadRequest))
        },
        () => {
          spaceRuntime.setKlineMaxSpan(256)
          controlJson("klineMaxSpan", "engine", Json.fromInt(256), Json.fromInt(256))
        }),
      // Phase 2, flow windows (SURFACE_SPEC "Flow windows"): new flow K-lines,
      // and the quiet steps that close one; both apply at open.
      EngineControl("klineFlowCapture", "engine",
        () => controlJson("klineFlowCapture", "engine", Json.fromBoolean(spaceRuntime.klineFlowCapture), Json.False),
        body => body.hcursor.get[Boolean]("value").toOption match {
          case Some(v) =>
            spaceRuntime.setKlineFlowCapture(v)
            Right(controlJson("klineFlowCapture", "engine", Json.fromBoolean(v), Json.False))
          case None => Left(ControlRefusal("klineFlowCapture requires a boolean `value`", StatusCodes.BadRequest))
        },
        () => {
          spaceRuntime.setKlineFlowCapture(false)
          controlJson("klineFlowCapture", "engine", Json.False, Json.False)
        }),
      EngineControl("klineQuietSteps", "engine",
        () => controlJson("klineQuietSteps", "engine", Json.fromInt(spaceRuntime.klineQuietSteps), Json.fromInt(3)),
        body => body.hcursor.get[Int]("value").toOption match {
          case Some(v) if v >= 1 && v <= 1024 =>
            spaceRuntime.setKlineQuietSteps(v)
            Right(controlJson("klineQuietSteps", "engine", Json.fromInt(v), Json.fromInt(3)))
          case _ => Left(ControlRefusal("klineQuietSteps requires a whole-number `value` in [1, 1024]", StatusCodes.BadRequest))
        },
        () => {
          spaceRuntime.setKlineQuietSteps(3)
          controlJson("klineQuietSteps", "engine", Json.fromInt(3), Json.fromInt(3))
        }),
      EngineControl("klineStoreMaxBytes", "engine",
        () => controlJson("klineStoreMaxBytes", "engine", Json.fromLong(spaceRuntime.klineStoreMaxBytes), Json.fromLong(2147483648L)),
        body => body.hcursor.get[Long]("value").toOption match {
          case Some(v) if v >= 0 && v <= 9007199254740991L =>
            spaceRuntime.setKlineStoreMaxBytes(v)
            Right(controlJson("klineStoreMaxBytes", "engine", Json.fromLong(v), Json.fromLong(2147483648L)))
          case _ => Left(ControlRefusal("klineStoreMaxBytes requires a whole-number `value` in [0, 9007199254740991]",
                                        StatusCodes.BadRequest))
        },
        () => {
          spaceRuntime.setKlineStoreMaxBytes(2147483648L)
          controlJson("klineStoreMaxBytes", "engine", Json.fromLong(2147483648L), Json.fromLong(2147483648L))
        }),
      // GET /api/machines/json/:name in the list form (RealityEngine_CI#886).
      booleanControl("machineJsonSummary", machineJsonSummaryRef, false),
      EngineControl("transitionsInhibited", "machine", () => transitionsInhibitedControl(),
        body => {
          val c = body.hcursor
          c.get[Boolean]("value").toOption match {
            case None => Left(ControlRefusal("transitionsInhibited requires a boolean `value`",
                                             StatusCodes.BadRequest))
            case Some(value) => c.get[String]("machine").toOption match {
              // A write naming a machine that does not exist is 404, never a
              // silent no-op answering 200.
              case Some(id) => engine.getMachine(id) match {
                case None    => Left(ControlRefusal(s"Machine not found: $id", StatusCodes.NotFound))
                case Some(m) => m.transitionsInhibited = value; Right(transitionsInhibitedControl())
              }
              case None => engine.getAllMachines.foreach(_.transitionsInhibited = value)
                           Right(transitionsInhibitedControl())
            }
          }
        },
        () => { engine.getAllMachines.foreach(_.transitionsInhibited = false)
                transitionsInhibitedControl() })
    // SURFACE_SPEC "/api/engine/config": sorted by name. Declaration order
    // listed phaseDetail before the include* controls, where C++ sorts, so the
    // compared list differed by order alone.
    ).sortBy(_.name)
  }

  /** The flat view of the same state `/api/engine/config` enumerates. Two views,
    * one store — a runtime holding two copies that can disagree does not conform.
    *
    * `projectionControls` is gone. It was an object of prose describing
    * request-body fields, emitted here and by C++ with a different key set,
    * absent on LSP, and read by nothing in any repository. Documentation of a
    * request field belongs in SURFACE_SPEC, where there is one copy; carried in
    * a response it was three copies that had already drifted, and it made this
    * surface impossible to compare byte-for-byte.
    */
  private def runtimeOptionsJson(): Json =
    Json.fromFields(engineControls.filter(_.scope == "engine").map { c =>
      c.name -> c.read().hcursor.get[Json]("value").getOrElse(Json.Null)
    })

  private def storageFootprintJson(): Json = {
    val mappedMachines = engine.getAllMachines.filter(_.perceptualMapping.isDefined)
    var totalFloat64Bytes = 0L
    var totalPackedBytes  = 0L
    var hist1 = 0; var hist2 = 0; var hist4 = 0; var hist8 = 0
    val perMachine = mappedMachines.map { m =>
      val mapping   = m.perceptualMapping.get
      val bits      = m.perceptualMapping.map(_.bitsPerElement).getOrElse(8)
      val cells     = mapping.input.length + mapping.output.length
      val f64Bytes  = cells * 8L
      val packBytes = math.ceil(cells.toDouble * bits / 8).toInt
      val shrink    = if (packBytes == 0) 0.0 else f64Bytes.toDouble / packBytes
      totalFloat64Bytes += f64Bytes
      totalPackedBytes  += packBytes
      bits match { case 1 => hist1 += 1; case 2 => hist2 += 1; case 4 => hist4 += 1; case _ => hist8 += 1 }
      Json.obj(
        "machineId"      -> Json.fromString(m.id),
        "machineName"    -> Json.fromString(m.name),
        "bitsPerElement" -> Json.fromInt(bits),
        "inputCells"     -> Json.fromInt(mapping.input.length),
        "outputCells"    -> Json.fromInt(mapping.output.length),
        "totalCells"     -> Json.fromInt(cells),
        "float64Bytes"   -> Json.fromLong(f64Bytes),
        "packedBytes"    -> Json.fromInt(packBytes),
        "shrinkFactor"   -> Json.fromDoubleOrNull(shrink)
      )
    }
    val totalShrink = if (totalPackedBytes == 0) 0.0 else totalFloat64Bytes.toDouble / totalPackedBytes
    Json.obj(
      "perMachine"        -> Json.arr(perMachine: _*),
      "widthHistogram"    -> Json.obj("1" -> Json.fromInt(hist1), "2" -> Json.fromInt(hist2), "4" -> Json.fromInt(hist4), "8" -> Json.fromInt(hist8)),
      "totalCells"        -> Json.fromLong(mappedMachines.map(m => { val mp = m.perceptualMapping.get; (mp.input.length + mp.output.length).toLong }).sum),
      "totalFloat64Bytes" -> Json.fromLong(totalFloat64Bytes),
      "totalPackedBytes"  -> Json.fromLong(totalPackedBytes),
      "totalShrinkFactor" -> Json.fromDoubleOrNull(totalShrink)
    )
  }

  private def resolveGovernance(machine: Machine, sequenceId: String, values: Vector[Double]): Option[Json] = {
    val rulesOpt = for {
      tc    <- machine.metadata.get("triggerConfig")
      rules <- tc.hcursor.downField("rules").as[Vector[Json]].toOption
    } yield rules
    rulesOpt.flatMap { rules =>
      rules.find { rule =>
        val rc      = rule.hcursor
        val rSeqId  = rc.get[String]("sequenceId").getOrElse("")
        val matches = rc.downField("outputMatches").as[Vector[Double]].getOrElse(Vector.empty)
        rSeqId == sequenceId && matches.length == values.length &&
          matches.zip(values).forall { case (a, b) => math.abs(a - b) < 1e-9 }
      }.map { rule =>
        val rc         = rule.hcursor
        val machineGov = machine.metadata.get("governance")
        val ruleGov    = rc.downField("governance").as[Json].toOption
        def rgStr(f: String): Option[String] = ruleGov.flatMap(_.hcursor.get[String](f).toOption)
        def mgStr(f: String): Option[String] = machineGov.flatMap(_.hcursor.get[String](f).toOption)
        val processStatus  = rc.get[String]("processStatus").toOption
        val slaFromRule    = ruleGov.flatMap(_.hcursor.get[Int]("slaSeconds").toOption)
        val slaFromMachine = machineGov.flatMap { mg =>
          processStatus.flatMap(ps => mg.hcursor.downField("sla").get[Int](ps).toOption)
        }
        val ruleContact    = ruleGov.flatMap(_.hcursor.downField("contact").as[Json].toOption)
        val machineContact = machineGov.flatMap(_.hcursor.downField("contact").as[Json].toOption)
        def cStr(j: Option[Json], f: String): Option[String] = j.flatMap(_.hcursor.get[String](f).toOption)
        val contactFields = List(
          cStr(ruleContact, "primary").orElse(cStr(machineContact, "primary")).map("primary" -> Json.fromString(_)),
          cStr(ruleContact, "secondary").orElse(cStr(machineContact, "secondary")).map("secondary" -> Json.fromString(_))
        ).flatten
        val sourceStr = if (ruleGov.isDefined) "rule-with-override"
                        else if (machineGov.isDefined) "rule-only"
                        else "machine-fallback"
        Json.obj(
          "machineId"            -> Json.fromString(machine.id),
          "machineName"          -> Json.fromString(machine.name),
          "sequenceId"           -> Json.fromString(sequenceId),
          "ragStatusCode"        -> rc.get[String]("ragStatusCode").toOption.fold(Json.Null)(Json.fromString),
          "processStatus"        -> processStatus.fold(Json.Null)(Json.fromString),
          "ownerTeam"            -> Json.fromString(rgStr("ownerTeam").orElse(mgStr("ownerTeam")).getOrElse("unrouted")),
          "slaSeconds"           -> slaFromRule.orElse(slaFromMachine).fold(Json.Null)(Json.fromInt),
          "runbook"              -> rgStr("runbook").orElse(mgStr("runbook")).fold(Json.Null)(Json.fromString),
          "escalationPolicy"     -> rgStr("escalationPolicy").orElse(mgStr("escalationPolicy")).fold(Json.Null)(Json.fromString),
          "contact"              -> Json.fromFields(contactFields),
          "source"               -> Json.fromString(sourceStr),
          "hasMachineGovernance" -> Json.fromBoolean(machineGov.isDefined),
          "description"          -> Json.fromString(s"Governance resolved for machine ${machine.name}, sequence $sequenceId")
        )
      }
    }
  }

  // ── Demo machine response ─────────────────────────────────────────────────

  private def demoMachineResponse(machineName: String, fileName: String, displayName: String): Route =
    engine.getAllMachines.find(_.name == machineName) match {
      case None =>
        complete(StatusCodes.NotFound ->
          Json.obj("error" -> s"$displayName machine not found. Please ensure $fileName is loaded.".asJson))
      case Some(machine) =>
        val seqNames = Json.arr(machine.getAllSequences.map(s => Json.fromString(s.name)): _*)
        val inputSeqs = machine.metadata.getOrElse("inputSequences", Json.arr())
        val inputVectorCount = inputSeqs.asArray
          .flatMap(_.headOption)
          .flatMap(h => h.hcursor.downField("events").as[Vector[Json]].toOption)
          .map(_.length)
          .getOrElse(0)
        val extraMeta = Json.obj(
          "name"              -> machine.name.asJson,
          "description"       -> machine.description.asJson,
          "machineId"         -> machine.id.asJson,
          "totalSequences"    -> machine.getSequenceCount.asJson,
          "sequenceNames"     -> seqNames,
          "totalInputVectors" -> inputVectorCount.asJson
        )
        val metaJson = Json.fromFields(machine.metadata.toSeq).deepMerge(extraMeta)
        complete(Json.obj(
          "success"            -> true.asJson,
          "machine"            -> machine.toFullJson,
          "metadata"           -> metaJson,
          "sequencesLoaded"    -> machine.getSequenceCount.asJson,
          "inputVectorsLoaded" -> inputVectorCount.asJson
        ))
    }

  // ── Route tree ────────────────────────────────────────────────────────────

  // ── Prometheus metrics ───────────────────────────────────────────────────
  // Emits text/plain Prometheus exposition format on /api/metrics.  Carries
  // the runtime="scala" label so a single Grafana dashboard can pivot across
  // Scala / CPP / LSP runtimes without scrape-time relabels.
  //
  // Metric names match the corpus expected by the existing Grafana
  // dashboards in config/dashboards/ — ces_* and re_runtime_* prefixed.
  // Gauges are recomputed on every scrape (engine state is the source of
  // truth); counter metrics that require per-step instrumentation are
  // emitted as zero for now so dashboards have a series to plot rather
  // than "No Data".
  private val metricsRuntimeLabel = "scala"

  private def renderPrometheusMetrics(): String = {
    val sb = new StringBuilder
    val runtime = metricsRuntimeLabel

    def escape(s: String): String =
      s.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", " ")

    def emitMeta(name: String, help: String, kind: String): Unit = {
      sb.append(s"# HELP $name $help\n")
      sb.append(s"# TYPE $name $kind\n")
    }

    def emit(name: String, value: Double, labels: Map[String, String] = Map.empty): Unit = {
      val all = Map("runtime" -> runtime) ++ labels
      val ls  = all.toList.sortBy(_._1)
        .map { case (k, v) => s"""$k="${escape(v)}"""" }
        .mkString(",")
      sb.append(s"$name{$ls} $value\n")
    }

    val stats       = engine.getStats.hcursor
    val machines    = engine.getAllMachines
    val totalSeqs   = stats.get[Int]("totalSequences").getOrElse(0)
    val totalVecs   = stats.get[Int]("totalEvents").getOrElse(0)
    val totalActive = stats.get[Int]("totalActiveVectors").getOrElse(0)
    val historySize = engine.getHistory().size
    val simStep     = spaceRuntime.getCurrentStep

    // ── Engine totals — match dashboard queries ────────────────────────────
    emitMeta("ces_machines_total",  "Number of machines loaded into the reality engine.", "gauge")
    emit   ("ces_machines_total",   machines.size.toDouble)

    emitMeta("ces_sequences_total", "Total CES sequences across all machines.",   "gauge")
    emit   ("ces_sequences_total",  totalSeqs.toDouble)

    emitMeta("ces_vectors_total",   "Total Reality Events across all sequences.","gauge")
    emit   ("ces_vectors_total",    totalVecs.toDouble)

    emitMeta("ces_active_vectors_total", "Currently-active Reality Events.",     "gauge")
    emit   ("ces_active_vectors_total",  totalActive.toDouble)

    emitMeta("ces_history_size", "Length of the transition history.", "gauge")
    emit   ("ces_history_size",  historySize.toDouble)

    emitMeta("ces_engine_current_step", "Current step of the configured simulation.", "gauge")
    emit   ("ces_engine_current_step",  simStep.toDouble)

    // ── Per-machine gauges + counter-label baselines ──────────────────────
    // Per-machine series back the `$machine` template variable and let
    // `by (machine)` aggregations on the counter metrics resolve at zero
    // instead of "No Data".  Event-keyed counter series below carry
    // sequence / vector sub-labels — distinct Prom label sets — so they
    // coexist with these baselines without duplication.
    emitMeta("ces_machine_sequence_count", "Number of sequences belonging to a machine.",       "gauge")
    emitMeta("ces_machine_vector_count",   "Total vectors declared by this machine.",           "gauge")
    emitMeta("ces_machine_steps_total",    "process_input calls observed for this machine.",    "counter")
    emitMeta("ces_unfired_sequences",      "Sequences that have not produced an output yet.",   "gauge")
    emitMeta("ces_unfired_vectors",        "Vectors that have not been matched yet.",           "gauge")
    emitMeta("ces_vector_matched_total",   "Vector matches accumulated across all sequences.",  "counter")
    emitMeta("ces_vector_activated_total", "Vector activations as successors in transitions.",  "counter")
    emitMeta("ces_sequence_outputs_total", "Outputs produced by CES sequences.",                "counter")
    emitMeta("ces_paging_decisions_total", "CES paging decisions emitted (by RAG status).",     "counter")
    emitMeta("ces_deprecated_fires_total", "Fires from machines tagged deprecated.",            "counter")

    val stepsSnap     = engine.coverage.stepsSnap
    val matchedSnap   = engine.coverage.matchedSnap
    val activatedSnap = engine.coverage.activatedSnap
    val outputsSnap   = engine.coverage.outputsSnap
    val pagingSnap    = engine.coverage.pagingDecisionsSnap
    val deprecatedSnap = engine.coverage.deprecatedFiresSnap
    // ces_machine_steps_total shares its baseline's {machine, machine_id}
    // label set, so we suppress the baseline for machines that already
    // have a real step count to avoid duplicate-series warnings.
    val seenSteps = stepsSnap.keysIterator
      .map(k => com.realityengine.services.CesCoverageRegistry.splitKey(k))
      .collect { case Array(id, _) => id }
      .toSet

    machines.foreach { m =>
      val machineLabel = Map("machine" -> m.name, "machine_id" -> m.id)
      val seqs         = m.getAllSequences
      val allVecs      = seqs.flatMap(_.getAllVectors)
      // "Unfired" is coverage, not live state: a sequence that has never
      // produced an output, a vector that has never been matched or activated,
      // accumulated since the process started. That is what C++ and LSP report
      // under these names, and what the help text above says.
      //
      // This counted sequences with no currently-active vectors instead, which
      // CriticalEventSequence guarantees can never happen: "at least one
      // InitialRealityVector is always Active" is its stated invariant, and
      // `transition` upholds it with `if (v.isInitial) v.setActive() else
      // v.clearActive()`. So `getActiveVectors.isEmpty` was false for every
      // sequence always, and this runtime reported 0 unfired for every machine
      // permanently — a flat zero on "Unfired Critical Event Sequences by
      // runtime" that no corpus change could move (RealityEngine_CI#218).
      //
      // The counts below come from the coverage counters, which are written at
      // the transition touch point in the engine's step path, not read back off
      // any machine collection. Keys are tab-joined machineId \t machineName
      // [\t sequenceId [\t vectorId]] — the wire format C++ and LSP use, so
      // these are the same membership tests those runtimes make.
      val covBase      = m.id + "\t" + m.name
      val unfiredSeqs  = seqs.count(sq => !outputsSnap.contains(covBase + "\t" + sq.id))
      val unfiredVecs  = seqs.map { sq =>
        val seqBase = covBase + "\t" + sq.id
        sq.getAllVectors.count { v =>
          val vk = seqBase + "\t" + v.id
          !matchedSnap.contains(vk) && !activatedSnap.contains(vk)
        }
      }.sum
      emit("ces_machine_sequence_count", seqs.size.toDouble,    machineLabel)
      emit("ces_machine_vector_count",   allVecs.size.toDouble, machineLabel)
      emit("ces_unfired_sequences",      unfiredSeqs.toDouble,  machineLabel)
      emit("ces_unfired_vectors",        unfiredVecs.toDouble,  machineLabel)
      // Zero baselines, as C++ and LSP emit them: they give `$machine` and
      // `by (machine)` a series before anything fires. The counts live on the
      // event-keyed series below, which carry the same machine labels, so any
      // sum over machine already includes them.
      //
      // These baselines carried each machine's total instead, which every such
      // sum then counted a second time: over 24 h live, scala-1 reported 3,068
      // matches against 1,472 (cpp-1) and 1,467 (lsp-1) for the same traffic
      // (RealityEngine_Scala#185). Summing the total also scanned the whole
      // coverage snapshot once per machine, three times per scrape.
      emit("ces_vector_matched_total",   0.0,                   machineLabel)
      emit("ces_vector_activated_total", 0.0,                   machineLabel)
      emit("ces_sequence_outputs_total", 0.0,                   machineLabel)
      emit("ces_deprecated_fires_total", 0.0,                   machineLabel)
      if (!seenSteps.contains(m.id))
        emit("ces_machine_steps_total",  0.0,                   machineLabel)
    }

    // ── Event-keyed counter series from the live coverage registry ────────
    stepsSnap.foreach { case (k, c) =>
      val parts = com.realityengine.services.CesCoverageRegistry.splitKey(k)
      if (parts.length == 2)
        emit("ces_machine_steps_total", c.toDouble,
             Map("machine_id" -> parts(0), "machine" -> parts(1)))
    }
    matchedSnap.foreach { case (k, c) =>
      val parts = com.realityengine.services.CesCoverageRegistry.splitKey(k)
      if (parts.length == 4)
        emit("ces_vector_matched_total", c.toDouble,
             Map("machine_id" -> parts(0), "machine" -> parts(1),
                 "sequence"   -> parts(2), "vector"  -> parts(3)))
    }
    activatedSnap.foreach { case (k, c) =>
      val parts = com.realityengine.services.CesCoverageRegistry.splitKey(k)
      if (parts.length == 4)
        emit("ces_vector_activated_total", c.toDouble,
             Map("machine_id" -> parts(0), "machine" -> parts(1),
                 "sequence"   -> parts(2), "vector"  -> parts(3)))
    }
    outputsSnap.foreach { case (k, c) =>
      val parts = com.realityengine.services.CesCoverageRegistry.splitKey(k)
      if (parts.length == 3)
        emit("ces_sequence_outputs_total", c.toDouble,
             Map("machine_id" -> parts(0), "machine" -> parts(1), "sequence" -> parts(2)))
    }
    // Paging decisions and deprecated fires are recorded in the step path
    // (PerceptualSpaceRuntime) but were never rendered: this runtime emitted
    // one invented `owner_team="unknown", rag_status_code="GREEN"` zero per
    // machine instead. Same label sets as C++ and LSP; `machine` is the name
    // looked up from machine_id, as there.
    val machineNames = machines.iterator.map(m => m.id -> m.name).toMap
    pagingSnap.foreach { case (k, c) =>
      val parts = com.realityengine.services.CesCoverageRegistry.splitKey(k)
      if (parts.length == 4)
        emit("ces_paging_decisions_total", c.toDouble,
             Map("owner_team" -> parts(0), "process_status" -> parts(1),
                 "rag_status_code" -> parts(2), "machine_id" -> parts(3),
                 "machine" -> machineNames.getOrElse(parts(3), "")))
    }
    deprecatedSnap.foreach { case (k, c) =>
      val parts = com.realityengine.services.CesCoverageRegistry.splitKey(k)
      if (parts.length == 4)
        emit("ces_deprecated_fires_total", c.toDouble,
             Map("machine_id" -> parts(0), "machine" -> parts(1),
                 "sequence" -> parts(2), "replaced_by" -> parts(3)))
    }

    // ── Step phase timing (SURFACE_SPEC.md, "phaseDetail") ─────────────────
    // The five universal phases, absent while the gate is off; the gauge always.
    if (spaceRuntime.getPhaseDetail) {
      val (nanos, steps) = spaceRuntime.stepPhaseTimings
      emitMeta("re_step_phase_seconds_total", "Wall-clock seconds per step phase, summed over measured steps.", "counter")
      List("step.isre_capture", "step.compose", "step.resolve", "step.commit", "step.publish")
        .zipWithIndex.foreach { case (name, k) =>
          emit("re_step_phase_seconds_total", nanos(k) / 1e9, Map("phase" -> name))
        }
      emitMeta("re_step_phase_detail_steps_total", "Steps the universal step phases were measured over.", "counter")
      emit("re_step_phase_detail_steps_total", steps.toDouble)
    }
    emitMeta("re_step_phase_detail", "Whether step phase timing (phaseDetail) is on.", "gauge")
    emit("re_step_phase_detail", if (spaceRuntime.getPhaseDetail) 1.0 else 0.0)

    // ── Runtime parity gauges — cross-runtime-parity.json dashboard ────────
    val vectorDim = spaceRuntime.getPerceptualSpace.getPerceptualVector.length
    emitMeta("re_runtime_dimension",          "Current perceptual-space dimension.", "gauge")
    emit   ("re_runtime_dimension",           vectorDim.toDouble)
    emitMeta("re_runtime_required_dimension", "Dimension required to fit all machine mappings.", "gauge")
    emit   ("re_runtime_required_dimension",  vectorDim.toDouble)
    emitMeta("re_runtime_mapping_version",    "Mapping schema version (1.0.0 → 100).", "gauge")
    emit   ("re_runtime_mapping_version",     100.0)

    sb.toString
  }

  private val corsHeaders = List(
    RawHeader("Access-Control-Allow-Origin", "*"),
    RawHeader("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS"),
    RawHeader("Access-Control-Allow-Headers", "Content-Type, Accept, Authorization"),
  )

  private val innerRoutes: Route = AuditLogger.directive(auditCfg) { handleExceptions(exceptionHandler) {
    concat(
      pathEndOrSingleSlash { get { complete(Json.obj(
        "name"    -> Json.fromString("Reality Engine"),
        "version" -> Json.fromString("1.0.0"),
        "status"  -> Json.fromString("running")
      )) } },
      pathPrefix("api") {
        concat(
        // Health
        // The K-line store's budget warnings, when there are any (SURFACE_SPEC
        // "The K-line store"); the store still writes, so status stays.
        path("health") { get { complete {
          val w = spaceRuntime.klineHealthWarnings
          Json.fromFields(List(
            "status"    -> Json.fromString("healthy"),
            "timestamp" -> Json.fromLong(System.currentTimeMillis()),
            "version"   -> Json.fromString("1.0.0")
          ) ++ (if (w.nonEmpty) List("warnings" -> Json.arr(w.map(Json.fromString): _*)) else Nil))
        } } },

        // Prometheus metrics — text/plain exposition format on /api/metrics
        path("metrics") { get {
          onSuccess(sharedMetricsRender()) { body =>
            complete(HttpResponse(
              status = StatusCodes.OK,
              entity = HttpEntity(ContentTypes.`text/plain(UTF-8)`, body),
            ))
          }
        } },

        // Config
        pathPrefix("config") {
          concat(
            // `eventDimension` is the width of the perceptual space **as it
            // stands**, read from the space itself — the same expression
            // `/api/runtime/vector-space` publishes as `dimension` and the
            // metrics endpoint emits as `re_runtime_dimension`, so the three
            // cannot disagree about how wide this runtime is.
            //
            // It read `sys.env("VECTOR_DIMENSION")`, which is the launch SEED
            // and not a runtime fact at all: the space grows during machine
            // loading to fit every declared mapping, and this route would have
            // reported 7680 for a space of any size, including one it never
            // had. C++ had the same defect against its own seed member; LSP was
            // correct, so a default launch read cpp=7680, scala=7680,
            // lsp=16944 and that 2-1 split was investigated as an engine
            // disagreement about a machine mapped at [14364:14384] which was
            // resident and live the whole time (RealityEngine_CI#422).
            pathEnd { get { complete(Json.obj(
              "eventDimension"   -> Json.fromInt(spaceRuntime.getPerceptualSpace.getPerceptualVector.length),
              "matchThreshold"    -> Json.fromDoubleOrNull(matchThresholdRef.get),
              "qdrantUrl"         -> Json.fromString(sys.env.getOrElse("QDRANT_URL", "http://localhost:4333")),
              "collectionName"    -> Json.fromString(sys.env.getOrElse("COLLECTION_NAME", "reality-events"))
            )) } },
            // Read-only downward (SURFACE_SPEC, "PUT /api/config/dimension is
            // read-only downward"; RealityEngine_CI#425).
            //
            // This bound the parameter, echoed it back, and assigned nothing at
            // all — not to the space, not to any field. It reported
            // `success: true` for a write that did not exist, and defaulted the
            // parameter from the environment so a caller omitting it was told
            // the dimension had been set to the launch seed.
            path("dimension") { put { parameter("dimension".as[Int].?) { requested =>
              requested match {
                case None =>
                  complete(StatusCodes.BadRequest -> Json.obj(
                    "error" -> Json.fromString("dimension query parameter is required")))
                case Some(d) =>
                  val required = spaceRuntime.requiredDimension
                  val current  = spaceRuntime.getPerceptualSpace.getPerceptualVector.length
                  if (spaceRuntime.widenTo(d))
                    complete(Json.obj(
                      "success"           -> Json.fromBoolean(true),
                      // The width the engine actually has, never the value asked
                      // for — those differ whenever the space was already wider.
                      "dimension"         -> Json.fromInt(
                        spaceRuntime.getPerceptualSpace.getPerceptualVector.length),
                      "requiredDimension" -> Json.fromInt(required)))
                  else {
                    // Name the bound that was violated. "The corpus needs more
                    // than that" and "this engine already holds more than that"
                    // are different facts, and a caller can only act on the one
                    // that is true for them.
                    val why =
                      if (d < required) s"the $required the resident corpus requires"
                      else s"the $current this engine already holds"
                    complete(StatusCodes.BadRequest -> Json.obj(
                      "error" -> Json.fromString(
                        s"dimension $d is below $why; the perceptual space is read-only downward")))
                  }
              }
            } } },
            // A missing parameter changes nothing and answers the current
            // value; a value that is not wholly a finite number is a 400 and
            // changes nothing. It echoed the parameter (default 0.5) and stored
            // nothing: a write reporting success with no effect, the defect
            // #425 removed from the dimension route.
            path("threshold") { put { parameter("threshold".?) { raw =>
              raw.filter(_.nonEmpty) match {
                case None =>
                  complete(Json.obj("success" -> Json.fromBoolean(true),
                    "threshold" -> Json.fromDoubleOrNull(matchThresholdRef.get)))
                case Some(text) => Routes.parseFiniteNumber(text) match {
                  case None =>
                    complete(StatusCodes.BadRequest -> Json.obj(
                      "error" -> Json.fromString("threshold must be a number")))
                  case Some(t) =>
                    matchThresholdRef.set(t)
                    complete(Json.obj("success" -> Json.fromBoolean(true),
                      "threshold" -> Json.fromDoubleOrNull(t)))
                }
              }
            } } }
          )
        },

        // Vectors
        pathPrefix("vectors") {
          concat(
            path("search") { post { entity(as[Json]) { body =>
              val qv    = body.hcursor.downField("vector").as[Vector[Double]].getOrElse(Vector.empty)
              val limit = body.hcursor.get[Int]("limit").getOrElse(10)
              val thr   = body.hcursor.get[Double]("threshold").toOption
              onComplete(engine.searchVectors(qv, limit, thr)) {
                // `v` is the stored document, handed back unchanged — C++ and
                // LSP both return what was posted, not a re-serialised model.
                case Success(results) => complete(Json.obj("results" ->
                  Json.arr(results.map { case (v, s) => Json.obj("vector" -> v, "score" -> Json.fromDoubleOrNull(s)) }: _*)))
                case Failure(e) => complete(StatusCodes.BadRequest -> Json.obj("error" -> Json.fromString(e.getMessage)))
              }
            } } },
            // Store the posted document verbatim under an id and echo it back.
            //
            // This used to read `elements` and `isInitial`, construct a
            // RealityEvent, return RealityEvent.toJson — carrying isActive,
            // matchCount and the rest — and store nothing at all. Two things
            // followed: the response could not match C++ or LSP for identical
            // input, and a POST followed by a search found the document on those
            // two runtimes and never on this one (#288).
            //
            // SURFACE_SPEC settles the route as a JSON document store. Keeping
            // the body whole is the part that matters: a caller's field the
            // engine has never heard of survives the round trip, which is what
            // a typed model cannot do.
            pathEnd { post { entity(as[Json]) { body =>
              val id = body.hcursor.get[String]("id").toOption
                .filter(_.nonEmpty)
                .getOrElse(s"vector-${java.util.UUID.randomUUID().toString}")
              val doc = body.deepMerge(Json.obj("id" -> Json.fromString(id)))
              onComplete(engine.vectorStore.storeDocument(id, doc)) {
                case Success(_) => complete(Json.obj(
                  "success" -> Json.fromBoolean(true),
                  "vector"  -> doc
                ))
                case Failure(e) =>
                  complete(StatusCodes.InternalServerError -> Json.obj("error" -> Json.fromString(e.getMessage)))
              }
            } } },
            path(Segment) { id =>
              concat(
                // Reads this runtime's own store. Vector ids are engine-scoped — a
                // document posted here exists here and on no other engine — so 404
                // means "this engine does not hold it", the only thing this engine
                // can honestly say about an id. This used to answer 200 with a fixed
                // message for every id, including ids that existed nowhere, so a
                // caller read "not found" as "found" (RealityEngine_CI#397).
                //
                // Internal surface. External callers reach it through the Manager's
                // engine-qualified route, /api/engines/:id/vectors/:vid, so an id is
                // always used in the context of the engine that minted it.
                get { onComplete(engine.vectorStore.getDocument(id)) {
                  case Success(Some(doc)) => complete(Json.obj("vector" -> doc))
                  case Success(None)      => complete(StatusCodes.NotFound -> Json.obj("error" -> Json.fromString("Vector not found")))
                  case Failure(e)         => complete(StatusCodes.InternalServerError -> Json.obj("error" -> Json.fromString(e.getMessage)))
                } },
                delete { onComplete(engine.vectorStore.deleteVector(id)) {
                  case Success(_) => complete(Json.obj("success" -> Json.fromBoolean(true), "id" -> Json.fromString(id)))
                  case Failure(e) => complete(StatusCodes.InternalServerError -> Json.obj("error" -> Json.fromString(e.getMessage)))
                } }
              )
            }
          )
        },

        // Sequences
        pathPrefix("sequences") {
          concat(
            // Declared in SURFACE_SPEC and implemented by all three runtimes, so
            // the route stays. C++ (`reality_engine_server.cpp:101`) and LSP
            // (`reality-service.lisp:1776`) both answer `{"success": true}`
            // without writing anything; Scala was the only one doing real work
            // here, and it did it from the engine-level sequence mirror — which
            // held a deduplicated copy of machine state and so persisted 5108 of
            // 5128 sequences while reporting success (#92).
            //
            // Now a no-op, matching the other two. The follow-up this comment
            // used to name — repopulating Qdrant from a writer that reads
            // `machines` directly — no longer applies: the engine has been
            // decoupled from Qdrant entirely, and `VectorStore` is in-memory.
            // Durable state is being taken up as engine snapshotting instead.
            path("persist") { post { complete(Json.obj("success" -> Json.fromBoolean(true))) } },
            pathEnd {
              concat(
                get  { complete(Json.obj("sequences" -> Json.arr(engine.getAllSequences.map(_.toJson): _*))) },
                post { entity(as[Json]) { body =>
                  val name  = body.hcursor.get[String]("name").getOrElse("unnamed")
                  val seq   = new CriticalEventSequence(name)
                  body.hcursor.downField("events").as[Vector[Json]]
                    .getOrElse(Vector.empty).foreach { vj =>
                    val vc = vj.hcursor
                    val elems = vc.downField("elements").as[Vector[Json]].getOrElse(Vector.empty).map { ej =>
                      VectorElement(
                        value          = ej.hcursor.get[Double]("value").getOrElse(0.0),
                        comparatorType = ej.hcursor.get[String]("comparatorType").toOption.map(ComparatorType.fromString),
                        threshold      = ej.hcursor.get[Double]("threshold").toOption
                      )
                    }
                    val vec = new RealityEvent(elems, vc.get[Boolean]("isInitial").getOrElse(false),
                      vc.get[String]("id").getOrElse(java.util.UUID.randomUUID().toString))
                    vc.downField("nextEventIds").as[Vector[String]]
                      .getOrElse(Vector.empty).foreach(vec.addNextVector)
                    vc.downField("outputEvents").as[Vector[Json]]
                      .getOrElse(Vector.empty).foreach { oj =>
                      vec.addOutputVector(OutputVector(
                        id        = oj.hcursor.get[String]("id").getOrElse(java.util.UUID.randomUUID().toString),
                        vector    = oj.hcursor.downField("vector").as[Vector[Double]].getOrElse(Vector.empty),
                        metadata  = oj.hcursor.downField("metadata").as[Map[String, Json]].getOrElse(Map.empty),
                        timestamp = System.currentTimeMillis()
                      ))
                    }
                    seq.addVector(vec)
                  }
                  val (valid, errors) = seq.validate()
                  if (!valid) complete(StatusCodes.BadRequest -> Json.obj("error" -> errors.asJson))
                  else { engine.addSequence(seq); complete(Json.obj("success" -> Json.fromBoolean(true), "sequence" -> seq.toJson)) }
                } }
              )
            },
            path(Segment) { id =>
              concat(
                get    { engine.getSequence(id).fold(complete(StatusCodes.NotFound -> Json.obj("error" -> Json.fromString("Sequence not found"))))(s => complete(Json.obj("sequence" -> s.toJson))) },
                delete { if (engine.getSequence(id).isDefined) { engine.removeSequence(id); complete(Json.obj("success" -> Json.fromBoolean(true))) }
                         else complete(StatusCodes.NotFound -> Json.obj("error" -> Json.fromString("Sequence not found"))) }
              )
            },
            path(Segment / "reset") { id =>
              post { if (engine.resetSequence(id)) complete(Json.obj("success" -> Json.fromBoolean(true)))
                     else complete(StatusCodes.NotFound -> Json.obj("error" -> Json.fromString("Sequence not found"))) }
            },
            path(Segment / "vectors") { id =>
              post { entity(as[Json]) { body =>
                engine.getSequence(id) match {
                  case None => complete(StatusCodes.NotFound -> Json.obj("error" -> Json.fromString("Sequence not found")))
                  case Some(seq) =>
                    val elems = body.hcursor.downField("elements").as[Vector[Json]].getOrElse(Vector.empty).map { ej =>
                      VectorElement(
                        value          = ej.hcursor.get[Double]("value").getOrElse(0.0),
                        comparatorType = ej.hcursor.get[String]("comparatorType").toOption.map(ComparatorType.fromString),
                        threshold      = ej.hcursor.get[Double]("threshold").toOption
                      )
                    }
                    val vec = new RealityEvent(elems, body.hcursor.get[Boolean]("isInitial").getOrElse(false))
                    seq.addVector(vec)
                    complete(Json.obj("success" -> Json.fromBoolean(true), "vector" -> vec.toJson))
                }
              } }
            }
          )
        },

        // Engine
        pathPrefix("engine") {
          concat(
            // ── Clone and recycle (SURFACE_SPEC.md, "Cloneable machines") ──
            //
            // One clone per dispatch envelope, at the template's initial state,
            // in the lowest free 64-cell block of the clone band. The checks
            // run in the specification's order, so the voting engines refuse a
            // request alike.
            path("clone" / "machine" / Segment) { machineId => post {
              parameters("asset".?, "envelope".?) { (asset, envelope) =>
                (asset.filter(_.nonEmpty), envelope.filter(_.nonEmpty)) match {
                  case (Some(a), Some(e)) => cloneLock.synchronized { cloneMachine(machineId, a, e) }
                  // Neither driver: a replica clone (CI#935).
                  case (None, None) => cloneLock.synchronized { replicaClone(machineId) }
                  case _ => complete(StatusCodes.BadRequest -> Json.obj("error" -> Json.fromString(
                    "asset and envelope go together: give both, or neither for a replica clone")))
                }
              }
            } },
            path("recycle" / "machine" / Segment) { cloneId => post {
              parameter("generation".?) { raw =>
                raw.filter(_.matches("-?\\d{1,18}")).flatMap(r => Try(r.toLong).toOption) match {
                  case None => complete(StatusCodes.BadRequest -> Json.obj("error" -> Json.fromString("generation is required, as an integer")))
                  case Some(g) => cloneLock.synchronized { recycleClone(cloneId, g) }
                }
              }
            } },
            path("clones") { get {
              complete(Json.obj("clones" -> Json.arr(cloneLock.synchronized(cloneSpace.live).map(_.toJson): _*)))
            } },
            // Maps across machines, in parallel — SURFACE_SPEC, "POST
            // /api/engine/process". `outputs` is one arbitrated output per
            // machine that fired, matching C++ (`reality_engine_server.cpp:279`)
            // and LSP (`reality-service.lisp:2270`). It used to walk sequences
            // and emit raw per-sequence assertions, so the arbiters never ran
            // and the response shape differed from the other two (#254).
            path("process") { post { entity(as[Json]) { body =>
              if (body.hcursor.downField("acsVote").succeeded) acsVoteRoute(body) else {
              val vec = body.hcursor.downField("vector").as[Vector[Double]].getOrElse(Vector.empty)
              // The live space length, which is exactly what
              // `/api/runtime/vector-space` reports as `dimension`. Read here
              // rather than inside the engine so the route decides against the
              // same number it publishes.
              val spaceDim = spaceRuntime.getPerceptualSpace.getPerceptualVector.length
              onComplete(engine.processAcrossMachines(vec, spaceDim)) {
                case Success(outputs) =>
                  val result = Json.obj(
                    "inputEvent" -> Json.arr(vec.map(Json.fromDoubleOrNull): _*),
                    "timestamp"  -> Json.fromLong(System.currentTimeMillis()),
                    "outputs"    -> Json.arr(outputs.map(engineOutputJson): _*)
                  )
                  recordEngineHistory(Json.obj(
                    "type"   -> Json.fromString("engine-process"),
                    "result" -> result
                  ))
                  complete(Json.obj("result" -> result))
                case Failure(e) =>
                  complete(StatusCodes.InternalServerError ->
                    Json.obj("error" -> Json.fromString(e.getMessage)))
              }
              }
            } } },
            // Full reset, matching C++ and LSP. This called resetAllSequences()
            // alone, so the endpoint meant "reset sequences" here and "reset
            // everything" on the other two runtimes: the perceptual space and
            // history survived it, verified live — 17 non-zero cells and 6
            // history entries before and after, where C++ and LSP both went to
            // zero (RealityEngine_Scala#43).
            //
            // The cost of that asymmetry is not confined to this endpoint. Any
            // cross-runtime comparison that resets through it was measuring a
            // cleared C++ and LSP against an uncleared Scala, which is how two
            // engine "defects" came to be filed against the wrong runtimes
            // (RealityEngine_CPP#32, RealityEngine_LSP#38).
            //
            // The three calls mirror C++'s handler one for one:
            //   for (auto& m : machines) m.reset();  -> engine.resetAllSequences()
            //   spaceRuntime.reset();                   -> spaceRuntime.reset()
            //   perception.reset();                  -> perceptionEngine space
            // spaceRuntime.reset() also resets its own machines, history, step
            // counter and latched event bits; the perception engine keeps a
            // separate perceptual space, which is the one C++'s PerceptionMapper
            // ::reset() clears and which nothing here was clearing.
            // clearAudit — opt-in, default false (SURFACE_SPEC.md "Already-settled
            // instances", 2026-09-12). Absent or false, the
            // re:SequenceObservation ring buffer SURVIVES the reset, which is
            // what every runtime already did, so the default changes nothing:
            // the audit trail is evidence, and a rewind of run state is not a
            // reason to discard it.
            //
            // Read from the query string or the JSON body, because the resets
            // are called both ways across the harness and a caller should not
            // have to know which. A malformed or absent body leaves the flag at
            // its default rather than refusing the reset.
            path("reset") { post {
              parameter("clearAudit".as[Boolean].?) { clearQuery =>
                // extractStrictEntity, not entity(as[String]): the latter REQUIRES
                // an entity and rejects a bodyless POST with
                // RequestEntityExpectedRejection. Every existing caller of this
                // route posts without a body, so requiring one would turn an
                // optional flag into a breaking change — which is exactly what
                // it did before this was corrected.
                extractStrictEntity(3.seconds) { strict =>
                  val raw = strict.data.utf8String
                  val clearBody = io.circe.parser.parse(raw).toOption
                    .flatMap(_.hcursor.get[Boolean]("clearAudit").toOption)
                  val clearAudit = clearQuery.orElse(clearBody).getOrElse(false)
                  engine.resetAllSequences()
                  simLock.synchronized { cancelAutoPlay(); spaceRuntime.reset() }
                  engine.perceptionEngine.getPerceptualSpace.reset()
                  if (clearAudit) com.realityengine.services.SemanticAuditLog.clear()
                  complete(Json.obj(
                    "success"      -> Json.fromBoolean(true),
                    "auditCleared" -> Json.fromBoolean(clearAudit)))
                }
              }
            } },
            // Domain fail-safe vector (s_safe, GOV-R25; SURFACE_SPEC.md).
            pathPrefix("failsafe") {
              concat(
                pathEndOrSingleSlash {
                  concat(
                    get {
                      complete(spaceRuntime.getFailSafeJson())
                    },
                    put {
                      extractStrictEntity(3.seconds) { strict =>
                        val raw = strict.data.utf8String
                        io.circe.parser.parse(raw) match {
                          case Left(_) =>
                            complete(StatusCodes.BadRequest -> Json.obj("error" -> Json.fromString("Invalid JSON body")))
                          case Right(body) =>
                            spaceRuntime.setFailSafe(body) match {
                              case Right(out)         => complete(out)
                              case Left((409, msg))   => complete(StatusCodes.Conflict -> Json.obj("error" -> Json.fromString(msg)))
                              case Left((_, msg))     => complete(StatusCodes.BadRequest -> Json.obj("error" -> Json.fromString(msg)))
                            }
                        }
                      }
                    }
                  )
                },
                path("activate") {
                  post {
                    extractStrictEntity(3.seconds) { strict =>
                      val raw = strict.data.utf8String.trim
                      if (raw.isEmpty) {
                        spaceRuntime.activateFailSafe(None) match {
                          case Right(out)       => complete(out)
                          case Left((409, msg)) => complete(StatusCodes.Conflict -> Json.obj("error" -> Json.fromString(msg)))
                          case Left((_, msg))   => complete(StatusCodes.BadRequest -> Json.obj("error" -> Json.fromString(msg)))
                        }
                      } else {
                        io.circe.parser.parse(raw) match {
                          case Left(_) =>
                            complete(StatusCodes.BadRequest -> Json.obj("error" -> Json.fromString("Invalid JSON body")))
                          case Right(body) =>
                            val reason = body.hcursor.get[String]("reason").toOption
                            spaceRuntime.activateFailSafe(reason) match {
                              case Right(out)       => complete(out)
                              case Left((409, msg)) => complete(StatusCodes.Conflict -> Json.obj("error" -> Json.fromString(msg)))
                              case Left((_, msg))   => complete(StatusCodes.BadRequest -> Json.obj("error" -> Json.fromString(msg)))
                            }
                        }
                      }
                    }
                  }
                },
                path("release") {
                  post {
                    complete(spaceRuntime.releaseFailSafe())
                  }
                }
              )
            },
            path("stats") { get { complete(Json.obj("stats" -> engine.getStats)) } },
            path("active") { get {
              // Sequences order by (name, id), matching C++'s all_sequences().
              // Sorting by id alone put "Signing Failure" before "Partial
              // Signing" because their generated ids happen to sort the other
              // way, which was the last content difference on this endpoint.
              val rows = engine.getAllMachines.sortBy(_.id).flatMap { machine =>
                machine.getAllSequences.sortBy(s => (s.name, s.id)).flatMap { sequence =>
                  sequence.getActiveVectors.sortBy(_.id).map { vector =>
                    Json.obj(
                      "machineId"  -> Json.fromString(machine.id),
                      "sequenceId" -> Json.fromString(sequence.id),
                      "vector"     -> activeVectorJson(vector)
                    )
                  }
                }
              }
              complete(Json.obj("activeEvents" -> Json.arr(rows: _*)))
            } },
            path("history") { get { parameter("limit".as[Int].?) { limit =>
              import scala.jdk.CollectionConverters._
              val all     = engineHistory.iterator.asScala.toList
              val entries = limit.filter(_ > 0).fold(all)(all.take)
              complete(Json.obj("history" -> Json.arr(entries: _*)))
            } } },
            // Trajectory histories — SURFACE_SPEC.md, "Trajectory histories".
            path("osre-history") { get { parameters("from".as[Int].?, "limit".as[Int].?) { (from, limit) =>
              complete(Json.obj("history" -> spaceRuntime.getOsreHistory(from.getOrElse(0), limit.getOrElse(0)).asJson))
            } } },
            path("isre-history") { get { parameters("from".as[Int].?, "limit".as[Int].?) { (from, limit) =>
              complete(Json.obj("history" -> spaceRuntime.getIsreHistory(from.getOrElse(0), limit.getOrElse(0)).asJson))
            } } },
            // The instance's clock (RealityEngine_CI#296): its UUID, the Lamport
            // value of the newest committed step (never reset), and that step's
            // number (-1 before the first since boot or reset).
            path("clock") { get {
              val (instance, lamport, commit, step) = spaceRuntime.clockNow
              val (received, missing, rejected)     = spaceRuntime.participantClock.headerCounts
              complete(clockJson(instance, lamport, commit, step).mapObject(_.add("headers", Json.obj(
                "received" -> Json.fromLong(received),
                "missing"  -> Json.fromLong(missing),
                "rejected" -> Json.fromLong(rejected)))))
            } },
            // The step completion point (RealityEngine_CI#375, SURFACE_SPEC.md
            // "Step completion"): the (ISRE, OSRE) pair for step n, waiting up to
            // timeoutMs on the runtime's step monitor. The wait blocks, so it runs
            // on stepWaitEc, never Akka's dispatcher.
            path("steps" / Segment / "pair") { raw => get { parameters("timeoutMs".?) { rawTimeout =>
              def error(status: StatusCode, message: String) =
                complete(status -> Json.obj("error" -> Json.fromString(message)))
              val step    = raw.toLongOption.filter(_ >= 0)
              val timeout = rawTimeout.fold(Option(StepPairDefaultTimeoutMs))(_.toLongOption).filter(t => t >= 0 && t <= StepPairMaxTimeoutMs)
              (step, timeout) match {
                case (None, _) => error(StatusCodes.BadRequest, "step must be a non-negative integer")
                case (_, None) => error(StatusCodes.BadRequest, s"timeoutMs must be an integer in [0, $StepPairMaxTimeoutMs]")
                case (Some(n), Some(t)) =>
                  onSuccess(Future(spaceRuntime.awaitStepPair(n, t))(stepWaitEc)) {
                    case Right((isre, osre)) =>
                      complete(Json.obj("stepNumber" -> Json.fromLong(n), "isre" -> isre.asJson, "osre" -> osre.asJson))
                    case Left(408) => error(StatusCodes.RequestTimeout, s"step $n not resolved within $t ms")
                    case Left(_)   => error(StatusCodes.Gone, s"step $n is no longer retained")
                  }
              }
            } } }
          )
        },

        // Perception
        path("perception" / "observe") { post { entity(as[Json]) { body =>
          val data     = body.hcursor.downField("data").as[Vector[Double]].getOrElse(Vector.empty)
          val source   = body.hcursor.get[String]("source").toOption
          val meta     = body.hcursor.downField("metadata").as[Map[String, Json]].getOrElse(Map.empty)
          val obs      = PerceptionOfReality.createObservation(data, source, meta)
          val perceived = perception.perceive(obs)
          complete(Json.obj(
            "success"            -> Json.fromBoolean(true),
            "inputEvent"        -> perceived.inputVector.asJson,
            "transformations"    -> perceived.transformations.asJson,
            "processingTimestamp" -> Json.fromLong(perceived.processingTimestamp)
          ))
        } } },

        // Sampler
        pathPrefix("sampler") {
          concat(
            path("start") { post { entity(as[Json]) { body =>
              val strat = body.hcursor.get[String]("strategy").toOption.map {
                case "periodic"     => SamplingStrategy.PERIODIC
                case "continuous"   => SamplingStrategy.CONTINUOUS
                case "event-driven" => SamplingStrategy.EVENT_DRIVEN
                case _              => SamplingStrategy.MANUAL
              }.getOrElse(SamplingStrategy.MANUAL)
              val intervalMs = body.hcursor.get[Long]("intervalMs").toOption
              if (sampler.get().isEmpty) sampler.compareAndSet(None, Some(new RealitySampler(perception, engine,
                SamplingConfig(strat, intervalMs))))
              sampler.get().get.start()
              complete(Json.obj("success" -> Json.fromBoolean(true), "stats" -> sampler.get().get.getStats))
            } } },
            path("stop") { post {
              sampler.get().foreach(_.stop())
              complete(Json.obj("success" -> Json.fromBoolean(true)))
            } },
            path("sample") { post { entity(as[Json]) { body =>
              val data   = body.hcursor.downField("data").as[Vector[Double]].getOrElse(Vector.empty)
              val source = body.hcursor.get[String]("source").toOption
              val meta   = body.hcursor.downField("metadata").as[Map[String, Json]].getOrElse(Map.empty)
              val obs    = PerceptionOfReality.createObservation(data, source, meta)
              if (sampler.get().isEmpty) sampler.compareAndSet(None, Some(new RealitySampler(perception, engine, SamplingConfig(SamplingStrategy.MANUAL))))
              val result = sampler.get().get.sample(obs)
              complete(Json.obj("success" -> Json.fromBoolean(true), "result" -> result.asJson))
            } } },
            path("stats") { get {
              val statsJson = sampler.get().map(_.getStats).getOrElse(Json.obj("isRunning" -> Json.fromBoolean(false), "sampleCount" -> Json.fromInt(0), "bufferSize" -> Json.fromInt(0), "strategy" -> Json.fromString("MANUAL")))
              complete(Json.obj("stats" -> statsJson))
            } }
          )
        },

        pathPrefix("buses" / "semantic") {
          concat(
            pathEnd { get {
              semanticBusRegistryJson match {
                case Success(registry) => complete(registry)
                case Failure(e)        => complete(StatusCodes.NotFound -> Json.obj("error" -> Json.fromString(s"semantic bus registry unavailable: ${e.getMessage}")))
              }
            } },
            path(Segment) { id => get {
              semanticBusRegistryJson match {
                case Failure(e) =>
                  complete(StatusCodes.NotFound -> Json.obj("error" -> Json.fromString(s"semantic bus registry unavailable: ${e.getMessage}")))
                case Success(registry) =>
                  val buses = registry.hcursor.downField("semanticBuses").as[Vector[Json]].getOrElse(Vector.empty)
                  buses.find(_.hcursor.get[String]("id").contains(id)) match {
                    case Some(bus) => complete(Json.obj("bus" -> bus))
                    case None      => complete(StatusCodes.NotFound -> Json.obj("error" -> Json.fromString("Semantic bus not found")))
                  }
              }
            } }
          )
        },

        // Semantic audit trail (SEMANTIC_AUDIT_CONTRACT.md, milestone M5):
        // re:SequenceObservation records emitted by machine processing,
        // IRI-enriched from the corpus semantics manifest at read time.
        path("audit" / "semantics") { get { parameters("limit".as[Int].withDefault(100)) { limit =>
          val semantics = semanticsByName
          def sanitizeLocal(local: String): String = local.replaceAll("[^A-Za-z0-9_-]", "_")
          val records = com.realityengine.services.SemanticAuditLog.recent(limit).map { o =>
            val base = semantics.get(o.machineName).flatMap { case (_, entry) =>
              entry.hcursor.get[String]("iri").toOption.map(_.stripSuffix("#machine"))
            }
            def iri(prefix: String, local: String): Json =
              base.map(b => Json.fromString(s"$b#$prefix-${sanitizeLocal(local)}")).getOrElse(Json.Null)
            Json.obj(
              "type"             -> Json.fromString("re:SequenceObservation"),
              "at"               -> Json.fromLong(o.at),
              "machineId"        -> Json.fromString(o.machineId),
              "machineName"      -> Json.fromString(o.machineName),
              "machineIri"       -> base.map(b => Json.fromString(s"$b#machine")).getOrElse(Json.Null),
              "sequenceId"       -> Json.fromString(o.sequenceId),
              "sequenceIri"      -> iri("seq", o.sequenceId),
              "stepId"           -> Json.fromString(o.stepId),
              "stepIri"          -> iri("step", o.stepId),
              "completed"        -> Json.fromBoolean(o.completed),
              "determinationIri" -> o.determinationId.map(d => iri("out", d)).getOrElse(Json.Null),
              "actionCode"       -> o.actionCode.map(Json.fromString).getOrElse(Json.Null),
              "ragStatus"        -> o.ragStatus.map(Json.fromString).getOrElse(Json.Null)
            )
          }
          complete(Json.obj("records" -> Json.arr(records: _*), "count" -> Json.fromInt(records.length)))
        } } },

        // Machines — fixed paths BEFORE parameterized
        pathPrefix("machines") {
          concat(
            // Cloneable machines (SURFACE_SPEC.md, "Cloneable machines"), ahead
            // of path(Segment), which would read "cloneable" as a machine id.
            // Assessed on every read against the machines registered now — the
            // specification's reassessment after every POST, PUT and DELETE.
            path("cloneable") { get { complete(CloneSpace.listing(engine.getAllMachines)) } },
            // Fixed: /machines/json/...
            path("json" / "list") { get {
              val dir = new File(machinesDir)
              val dirPath = dir.getAbsoluteFile.toPath
              val files = if (dir.exists()) collectJsonFiles(dir) else Nil
              // A catalog of files, never opened (SURFACE_SPEC "The corpus file
              // catalog", RealityEngine_CI#677, option C): filename, relFile and
              // the semantics fields by path key. name, description, version,
              // metadata and sequenceCount were read from each file here and
              // were placeholders on C++ and LSP, a 2-1 split on all five.
              val semantics = semanticsByKey
              val machineList = files.flatMap { file =>
                Try {
                  val relFile = dirPath.relativize(file.getAbsoluteFile.toPath).toString.replace(File.separatorChar, '/')
                  val base = Json.obj(
                    "filename" -> Json.fromString(file.getName),
                    "relFile"  -> Json.fromString(relFile)
                  )
                  semantics.get(semanticsKeyForRel(relFile)).fold(base) { entry =>
                    val c = entry.hcursor
                    base.deepMerge(Json.obj(
                      "semanticsIri"  -> c.get[String]("iri").toOption.map(Json.fromString).getOrElse(Json.Null),
                      "semanticsHash" -> c.get[String]("sha256").toOption.map(Json.fromString).getOrElse(Json.Null)
                    ))
                  }
                }.toOption
              }
              complete(Json.obj("machines" -> Json.arr(machineList: _*)))
            } },
            // Fixed: /machines/semantics/:name — OWL semantic identity of a
            // loaded machine (IRI + ABox content hash from the corpus
            // semantics manifest); keyed by machine name.
            path("semantics" / Segment) { name => get {
              semanticsByName.get(name) match {
                case None =>
                  complete(StatusCodes.NotFound -> Json.obj("error" -> Json.fromString(s"No semantics manifest entry for machine: $name")))
                case Some((key, entry)) =>
                  val c = entry.hcursor
                  complete(Json.obj(
                    "name"          -> Json.fromString(name),
                    "machineKey"    -> Json.fromString(key),
                    "semanticsIri"  -> c.get[String]("iri").toOption.map(Json.fromString).getOrElse(Json.Null),
                    "semanticsHash" -> c.get[String]("sha256").toOption.map(Json.fromString).getOrElse(Json.Null),
                    "sourceFile"    -> c.get[String]("sourceFile").toOption.map(Json.fromString).getOrElse(Json.Null),
                    "ontology"      -> semanticsManifestJson.toOption.flatMap(_.hcursor.get[String]("ontology").toOption).map(Json.fromString).getOrElse(Json.Null)
                  ))
              }
            } },
            path("json" / Segment) { name =>
              get {
                val filename = if (name.endsWith(".json")) name else s"$name.json"
                val flat = new File(machinesDir, filename)
                // Corpus files may live in domain subdirectories — fall back to
                // a recursive basename search (corpus filenames are unique).
                val file =
                  if (flat.exists() || name.contains("..")) flat
                  else collectJsonFiles(new File(machinesDir)).find(_.getName == filename).getOrElse(flat)
                if (!file.exists()) complete(StatusCodes.NotFound -> Json.obj("error" -> Json.fromString(s"Machine file not found: $name")))
                else Try {
                  val json    = readJsonFile(file)
                  val baseName = name.replaceAll("\\.json$", "").toLowerCase.replaceAll("[^a-z0-9]+", "-")
                  val machine = MachineLoader.loadFromJson(json, Some(s"machine-$baseName"))
                  machine.sourceFile = Some(file.getName)
                  addMachineToSystem(machine)
                  machine
                } match {
                  case Failure(e: com.realityengine.services.NotDisjoint) => complete(StatusCodes.UnprocessableEntity -> notDisjointJson(e))
                  case Failure(e)       => complete(StatusCodes.InternalServerError -> Json.obj("error" -> Json.fromString(e.getMessage)))
                  // The full form, as GET /api/machines/:id serves it; with
                  // machineJsonSummary on, the list form, as GET /api/machines
                  // lists it (RealityEngine_CI#886). It served the list form
                  // only, and named the machine in its message.
                  case Success(machine) => complete(Json.obj("success" -> Json.fromBoolean(true),
                    "machine" -> (if (machineJsonSummaryRef.get) machine.toJson else machine.toFullJson),
                    "message" -> Json.fromString("Machine loaded successfully")))
                }
              }
            },
            path("json" / "import") { post { entity(as[String]) { body =>
              Try(MachineLoader.loadFromJson(body)) match {
                case Failure(e: com.realityengine.services.NotDisjoint) => complete(StatusCodes.UnprocessableEntity -> notDisjointJson(e))
                case Failure(e)       => complete(StatusCodes.BadRequest -> Json.obj("error" -> Json.fromString(e.getMessage)))
                case Success(machine) => addMachineToSystem(machine); complete(Json.obj("success" -> Json.fromBoolean(true), "machine" -> machine.toJson))
              }
            } } },
            // Fixed: /machines/process-universal/all
            path("process-universal" / "all") { post { entity(as[Json]) { body =>
              val vec = body.hcursor.downField("universalInputSpace").as[Vector[Double]].getOrElse(Vector.empty)
              complete(engine.processUniversalInputForAllMachines(vec).map { results =>
                Json.obj("results" -> Json.fromFields(results.view.mapValues(_.asJson).toSeq))
              })
            } } },
            // Fixed: /machines/machine-graph
            pathEnd {
              concat(
                get  { complete(Json.obj("machines" -> Json.arr(engine.getAllMachines.map(_.toJson): _*))) },
                post { entity(as[Json]) { body =>
                  // A corpus-declared id is kept when no resident machine holds
                  // it, and minted otherwise (SURFACE_SPEC, "POST /api/machines
                  // keeps a declared id"; owner decision 2026-10-18). This
                  // minted for every POST while LSP kept the declared id, so a
                  // machine loaded at runtime had a different identity on each
                  // engine and the byte-equivalence surfaces diverged.
                  val root     = body.hcursor.downField("machine").focus.filter(_.isObject).getOrElse(body)
                  val declared = root.hcursor.downField("id").as[String].toOption
                    .filter(id => id.nonEmpty && engine.getMachine(id).isEmpty)
                  Try(MachineLoader.loadFromJson(body.noSpaces, declared)) match {
                    case Failure(e: com.realityengine.services.NotDisjoint) => complete(StatusCodes.UnprocessableEntity -> notDisjointJson(e))
                    case Failure(e) => complete(StatusCodes.BadRequest -> Json.obj("error" -> Json.fromString(e.getMessage)))
                    case Success(machine) =>
                      // Always ingests; a resident name is versioned and
                      // reallocated rather than rejected or replaced (#357).
                      val versioned = versionOnConflict(machine)
                      addMachineToSystem(machine)
                      // The machine AS INGESTED, not as requested: versioned
                      // name, minted id, allocated regions. A caller has no
                      // other way to learn what it received.
                      complete(Json.obj("success"   -> Json.fromBoolean(true),
                                        "versioned" -> Json.fromBoolean(versioned),
                                        "machine"   -> machine.toJson))
                  }
                } }
              )
            },
            path(Segment) { id =>
              concat(
                // toFullJson, not toJson: the detail endpoint must carry the
                // Reality Events. toJson is the shallow summary used by the
                // machine *list*, whose sequences hold only id, name and
                // initialVectorIds — so asking this endpoint for one machine
                // returned `sequences[].vectors` as an empty array while
                // reporting a non-zero totalVectors, and C++ and LSP both
                // returned the events in full (#48).
                //
                // The REs carry isActive, state and wasJustMatched. Matching
                // runs against the REs that are currently active and a match
                // propagates active to the connected REs, so that flag is the
                // machine's operating state; without it, this runtime's
                // activation could not be observed from outside the process at
                // all, and the model invariant that every initial RE is active
                // was uncheckable here.
                get    { engine.getMachine(id).fold(complete(StatusCodes.NotFound -> Json.obj("error" -> Json.fromString("Machine not found"))))(m => complete(Json.obj("machine" -> m.toFullJson))) },
                patch  { entity(as[Json]) { body =>
                  if (cloneSpace.isClone(id)) cloneRefused else
                  engine.getMachine(id).fold(
                    complete(StatusCodes.NotFound -> Json.obj("error" -> Json.fromString("Machine not found")))
                  ) { existing =>
                    val c           = body.hcursor
                    val newName     = c.get[String]("name").getOrElse(existing.name)
                    val newDesc     = c.get[String]("description").getOrElse(existing.description)
                    val metaPatch   = c.downField("metadata").as[Map[String, Json]].getOrElse(Map.empty)
                    val newMetadata = existing.metadata ++ metaPatch
                    val updated     = new Machine(newName, newDesc, newMetadata, existing.getArbiter.getRule, existing.perceptualMapping, id)
                    updated.matchAlgorithm = existing.matchAlgorithm
                    updated.sourceFile = existing.sourceFile
                    existing.getAllSequences.foreach(updated.addSequence)
                    engine.removeMachine(id); spaceRuntime.removeMachine(id)
                    addMachineToSystem(updated)
                    complete(Json.obj("success" -> Json.fromBoolean(true), "machine" -> updated.toJson))
                  }
                } },
                put    { entity(as[Json]) { body =>
                  if (cloneSpace.isClone(id)) cloneRefused else
                  Try(MachineLoader.loadFromJson(body.noSpaces, Some(id))) match {
                    case Failure(e: com.realityengine.services.NotDisjoint) => complete(StatusCodes.UnprocessableEntity -> notDisjointJson(e))
                    case Failure(e) => complete(StatusCodes.BadRequest -> Json.obj("error" -> Json.fromString(e.getMessage)))
                    case Success(machine) =>
                      // A replaced corpus machine keeps its file.
                      machine.sourceFile = engine.getMachine(id).flatMap(_.sourceFile)
                      engine.removeMachine(id); spaceRuntime.removeMachine(id)
                      addMachineToSystem(machine)
                      complete(Json.obj("success" -> Json.fromBoolean(true), "machine" -> machine.toJson))
                  }
                } },
                delete {
                  if (cloneSpace.isClone(id)) cloneRefused
                  else { engine.removeMachine(id); spaceRuntime.removeMachine(id); complete(Json.obj("success" -> Json.fromBoolean(true))) }
                }
              )
            },
            // Re-deployment (SURFACE_SPEC "Re-deployment", RealityEngine_CI#972).
            path(Segment / "prepare") { key => post { entity(as[Json]) { body =>
              resolveMachineId(key) match {
                case None => complete(StatusCodes.NotFound -> Json.obj("error" -> Json.fromString("Machine not found")))
                case Some(id) if cloneSpace.isClone(id) => cloneRefused
                case Some(id) =>
                  val live = engine.getMachine(id).get
                  body.hcursor.downField("form").focus.filter(_.isObject) match {
                    case None => complete(StatusCodes.BadRequest -> Json.obj("error" -> Json.fromString("body needs a form")))
                    case Some(form) =>
                      Try(MachineLoader.loadFromJson(form.noSpaces, Some(id))) match {
                        case Failure(e: com.realityengine.services.NotDisjoint) => complete(StatusCodes.UnprocessableEntity -> notDisjointJson(e))
                        case Failure(e) => complete(StatusCodes.BadRequest -> Json.obj("error" -> Json.fromString(e.getMessage)))
                        case Success(next) if next.name != live.name =>
                          complete(StatusCodes.UnprocessableEntity -> Json.obj("error" -> Json.fromString("a re-deployment keeps the machine's name")))
                        case Success(next) if next.perceptualMapping.isEmpty =>
                          complete(StatusCodes.BadRequest -> Json.obj("error" -> Json.fromString("a re-deployed machine needs a perceptualMapping")))
                        case Success(next) =>
                          val digest = declaredDigest(next)
                          // The same notification cell as the live machine: the name is unchanged.
                          addNotification(next)
                          spaceRuntime.hold(id, digest, next)
                          complete(Json.obj("success" -> Json.True, "machine" -> Json.fromString(live.name),
                            "from" -> Json.fromString(declaredDigest(live)), "digest" -> Json.fromString(digest)))
                      }
                  }
              }
            } } },
            path(Segment / "prepared") { key => get {
              resolveMachineId(key).flatMap(engine.getMachine) match {
                case None => complete(StatusCodes.NotFound -> Json.obj("error" -> Json.fromString("Machine not found")))
                case Some(live) =>
                  complete(Json.obj("machine" -> Json.fromString(live.name), "id" -> Json.fromString(live.id),
                    "notificationCell" -> live.notificationBus.flatMap(live.buses.get).map(r => Json.fromInt(r._1.offset)).getOrElse(Json.Null),
                    "live" -> Json.fromString(declaredDigest(live)),
                    "prepared" -> Json.arr(spaceRuntime.preparedDigests(live.id).map(Json.fromString): _*)))
              }
            } },
            path(Segment / "swap") { key => post { entity(as[Json]) { body =>
              val digest = body.hcursor.get[String]("digest").getOrElse("")
              resolveMachineId(key) match {
                case None => complete(StatusCodes.NotFound -> Json.obj("error" -> Json.fromString("Machine not found")))
                case Some(_) if digest.isEmpty => complete(StatusCodes.BadRequest -> Json.obj("error" -> Json.fromString("body needs a digest")))
                case Some(id) =>
                  spaceRuntime.swap(id, digest, declaredDigest) match {
                    case Left((code, msg)) => complete(StatusCodes.custom(code, msg) -> Json.obj("error" -> Json.fromString(msg)))
                    case Right((name, from, to)) =>
                      // The machine registry's copy follows the running one.
                      spaceRuntime.runningMachine(id).foreach { n => engine.removeMachine(id); engine.addMachine(n) }
                      complete(Json.obj("success" -> Json.True, "machine" -> Json.fromString(name),
                        "from" -> Json.fromString(from), "to" -> Json.fromString(to)))
                  }
              }
            } } },
            path(Segment / "process") { id => post { entity(as[Json]) { body =>
              val vec = body.hcursor.downField("inputEvent").as[Vector[Double]].getOrElse(Vector.empty)
              onComplete(engine.processMachineInput(id, vec)) {
                case Success(r) => complete(r.asJson)
                case Failure(e: NoSuchElementException)  => complete(StatusCodes.NotFound  -> Json.obj("error" -> Json.fromString(e.getMessage)))
                case Failure(e)                          => complete(StatusCodes.BadRequest -> Json.obj("error" -> Json.fromString(e.getMessage)))
              }
            } } },
            path(Segment / "process-universal") { id => post { entity(as[Json]) { body =>
              val vec = body.hcursor.downField("universalInputSpace").as[Vector[Double]].getOrElse(Vector.empty)
              onComplete(engine.processUniversalInput(vec, id)) {
                case Success(r) => complete(r.asJson)
                case Failure(e: NoSuchElementException)  => complete(StatusCodes.NotFound  -> Json.obj("error" -> Json.fromString(e.getMessage)))
                case Failure(e)                          => complete(StatusCodes.BadRequest -> Json.obj("error" -> Json.fromString(e.getMessage)))
              }
            } } },
            path(Segment / "whatif") { id => post { entity(as[Json]) { body =>
              val vec = body.hcursor.downField("inputEvent").as[Vector[Double]].getOrElse(Vector.empty)
              Try(engine.processWhatIf(id, vec)) match {
                case Success(r) => complete(r.asJson)
                case Failure(e) => complete(StatusCodes.BadRequest -> Json.obj("error" -> Json.fromString(e.getMessage)))
              }
            } } },
            path(Segment / "whatif-universal") { id => post { entity(as[Json]) { body =>
              val vec = body.hcursor.downField("universalInputSpace").as[Vector[Double]].getOrElse(Vector.empty)
              Try(engine.processUniversalWhatIf(vec, id)) match {
                case Success(r) => complete(r.asJson)
                case Failure(e) => complete(StatusCodes.BadRequest -> Json.obj("error" -> Json.fromString(e.getMessage)))
              }
            } } },
            // The merge knob, readable always and settable only while unlocked.
            //
            // Declared on the machine (`outputMergeTransformation`, default
            // "or") so it is carried from the moment the machine is interned,
            // and mutable here so a run can be retuned between steps without
            // reloading the corpus. It is a training variable; both properties
            // are needed.
            //
            // The interlock starts LOCKED. Retuning a training variable by
            // accident produces a run whose results mean nothing and which
            // nothing distinguishes from a valid one, so unlocking is a
            // separate, deliberate act.
            path(Segment / "output-merge") { id =>
              concat(
                get {
                  engine.getMachine(id).fold(
                    complete(StatusCodes.NotFound -> Json.obj("error" -> Json.fromString("Machine not found")))
                  )(m => complete(Json.obj(
                    "machineId"                 -> Json.fromString(m.id),
                    "machineName"               -> Json.fromString(m.name),
                    "outputMergeTransformation" -> Json.fromString(m.outputMergeTransformation),
                    "locked"                    -> Json.fromBoolean(m.outputMergeLocked),
                    "available"                 -> Json.arr(
                      OutputMergeTransformation.All.toList.sorted.map(Json.fromString): _*)
                  )))
                },
                put {
                  entity(as[Json]) { body =>
                    val requested = body.hcursor.get[String]("outputMergeTransformation").toOption
                    engine.getMachine(id) match {
                      case None =>
                        complete(StatusCodes.NotFound -> Json.obj("error" -> Json.fromString("Machine not found")))
                      case Some(_) if requested.isEmpty =>
                        complete(StatusCodes.BadRequest -> Json.obj(
                          "error" -> Json.fromString("outputMergeTransformation must be a string")))
                      case Some(_) if !OutputMergeTransformation.All.contains(requested.get.trim.toLowerCase) =>
                        complete(StatusCodes.BadRequest -> Json.obj(
                          "error" -> Json.fromString(s"Unknown output merge transformation: ${requested.get}")))
                      // 423 rather than 403: the refusal is about the resource's
                      // current state and is cleared by unlocking, not about who
                      // is asking.
                      case Some(m) if m.outputMergeLocked =>
                        complete(StatusCodes.Locked -> Json.obj("error" -> Json.fromString(
                          "outputMergeTransformation is locked; unlock it before changing a training variable")))
                      case Some(m) =>
                        m.outputMergeTransformation = OutputMergeTransformation.normalise(requested)
                        complete(Json.obj(
                          "success"                   -> Json.fromBoolean(true),
                          "machineId"                 -> Json.fromString(m.id),
                          "outputMergeTransformation" -> Json.fromString(m.outputMergeTransformation),
                          "locked"                    -> Json.fromBoolean(m.outputMergeLocked)))
                    }
                  }
                }
              )
            },
            path(Segment / "output-merge" / "lock") { id =>
              put {
                entity(as[Json]) { body =>
                  body.hcursor.get[Boolean]("locked").toOption match {
                    case None =>
                      complete(StatusCodes.BadRequest -> Json.obj(
                        "error" -> Json.fromString("locked must be a boolean")))
                    case Some(locked) =>
                      engine.getMachine(id).fold(
                        complete(StatusCodes.NotFound -> Json.obj("error" -> Json.fromString("Machine not found")))
                      ) { m =>
                        m.outputMergeLocked = locked
                        complete(Json.obj(
                          "success"   -> Json.fromBoolean(true),
                          "machineId" -> Json.fromString(m.id),
                          "locked"    -> Json.fromBoolean(locked)))
                      }
                  }
                }
              }
            },
            path(Segment / "checkpoints") { id =>
              concat(
                get  { complete(Json.arr(engine.listCheckpoints(id).map(_.asJson): _*)) },
                post { entity(as[Json]) { body =>
                  val label = body.hcursor.get[String]("label").toOption
                  Try(engine.createCheckpoint(id, label)) match {
                    case Success(cpId) => complete(Json.obj("success" -> Json.fromBoolean(true), "checkpointId" -> Json.fromString(cpId)))
                    case Failure(e)    => complete(StatusCodes.NotFound -> Json.obj("error" -> Json.fromString(e.getMessage)))
                  }
                } }
              )
            },
            path(Segment / "checkpoints" / Segment / "restore") { (machineId, cpId) =>
              post { Try(engine.restoreCheckpoint(machineId, cpId)) match {
                case Success(_) => complete(Json.obj("success" -> Json.fromBoolean(true)))
                case Failure(e) => complete(StatusCodes.NotFound -> Json.obj("error" -> Json.fromString(e.getMessage)))
              } }
            },
            path(Segment / "checkpoints" / Segment) { (machineId, cpId) =>
              delete { complete(Json.obj("success" -> Json.fromBoolean(engine.deleteCheckpoint(machineId, cpId)))) }
            },
            path(Segment / "export") { id =>
              get { engine.getMachine(id).fold(complete(StatusCodes.NotFound -> Json.obj("error" -> Json.fromString("Machine not found")))) { m =>
                complete(HttpEntity(ContentTypes.`application/json`, MachineLoader.saveToJson(m)))
              } }
            }
          )
        },

        // K-lines (RealityEngine_CI#603; SURFACE_SPEC "Routes").
        pathPrefix("klines") {
          concat(
            pathEndOrSingleSlash { get { parameters("outcome".?, "machine".?, "sequence".?, "since".?, "limit".?,
                                                    "kind".?, "openReason".?) {
              (outcome, machine, sequence, since, limit, kind, openReason) =>
                def nonNegative(raw: Option[String], default: Long): Option[Long] = raw match {
                  case None | Some("") => Some(default)
                  case Some(r) if r.forall(_.isDigit) => r.toLongOption
                  case _ => None
                }
                (nonNegative(since, 0L), nonNegative(limit, 100L)) match {
                  case (Some(s), Some(l)) =>
                    complete(spaceRuntime.klineList(outcome.filter(_.nonEmpty), machine.filter(_.nonEmpty),
                      sequence.filter(_.nonEmpty), s, l.toInt, kind.filter(_.nonEmpty), openReason.filter(_.nonEmpty)))
                  case _ => complete(StatusCodes.BadRequest ->
                    Json.obj("error" -> Json.fromString("since and limit are non-negative integers")))
                }
            } } },
            path("open") { get { complete(spaceRuntime.klineOpen) } },
            path("stats") { get { complete(spaceRuntime.klineStats) } },
            path("export") { post { entity(as[Json]) { body =>
              val c = body.hcursor
              val outcomes = c.get[List[String]]("outcome").getOrElse(Nil).toSet
              val machinesSel = c.get[List[String]]("machines").getOrElse(Nil).toSet
              val since = c.get[Double]("since").map(_.toLong).getOrElse(0L)
              complete(HttpEntity(ContentType(MediaType.applicationWithFixedCharset("x-ndjson", HttpCharsets.`UTF-8`)),
                spaceRuntime.klineExport(outcomes, since, machinesSel)))
            } } },
            path(Segment) { id => get {
              spaceRuntime.klineGet(id) match {
                case Some(rec) => complete(rec)
                case None => complete(StatusCodes.NotFound -> Json.obj("error" -> Json.fromString(s"no K-line $id")))
              }
            } }
          )
        },

        // Machine graph
        path("machine-graph") { get { complete(spaceRuntime.getMachineGraphData) } },

        // Arbitration records for the most recent step (ARBITER_CONTRACT.md 6).
        // A resolution nobody can observe is indistinguishable from no
        // resolution, and a suppressed agent assessment has to stay
        // attributable — "the agent's answer was discarded" is exactly the
        // operational fact the domain bus exists to surface.
        //
        // Retention keyed by step (RealityEngine_CI#296): with
        // arbitrationRetention off this is the legacy object, its bytes
        // unchanged; on, it is the list of retained steps in the window, oldest
        // first, and `?step=N` addresses one of them.
        path("arbitration") { get { parameters("step".?) {
          case Some(raw) =>
            def error(status: StatusCode, message: String) =
              complete(status -> Json.obj("error" -> Json.fromString(message)))
            raw.toLongOption.filter(n => n >= 0 && raw.forall(_.isDigit)) match {
              case None => error(StatusCodes.BadRequest, "step must be a non-negative integer")
              case Some(n) => spaceRuntime.arbitrationAt(n) match {
                case Right((clockAt, records)) => complete(arbitrationStepJson(n, clockAt, records))
                case Left(409) => error(StatusCodes.Conflict,
                  "arbitration retention is off; GET /api/arbitration?step=N needs arbitrationRetention true")
                case Left(404) => error(StatusCodes.NotFound, s"step $n has not resolved")
                case Left(_)   => error(StatusCodes.Gone, s"step $n is no longer retained")
              }
            }
          case None if spaceRuntime.getArbitrationRetention =>
            complete(Json.arr(spaceRuntime.retainedArbitration.map { case (step, clockAt, records) =>
              arbitrationStepJson(step, clockAt, records)
            }: _*))
          case None =>
            val recs = spaceRuntime.getLastArbitration
            complete(Json.obj(
              "registryEntries" -> Json.fromInt(com.realityengine.engine.ArbitrationRegistry.size),
              "registrySource"  -> com.realityengine.engine.ArbitrationRegistry.source
                                     .map(Json.fromString).getOrElse(Json.Null),
              "shards"          -> Json.fromInt(com.realityengine.engine.ArbiterParallelism.shards),
              "count"           -> Json.fromInt(recs.length),
              "records"         -> arbitrationRecordsJson(recs, canonical = false)))
        } } },

        // Perceptual simulation
        pathPrefix("perceptual-simulation") {
          concat(
            path("configure" / "chunk") { post { entity(as[Json]) { body =>
              // The input sequence's Reality Events, under `events` (RealityEngine_CI#489).
              val chunk = body.hcursor.downField("events").as[Vector[Vector[Double]]].getOrElse(Vector.empty)
              if (body.hcursor.downField("reset").as[Boolean].getOrElse(false)) sequenceBuffer.set(Vector.empty)
              val newLen = sequenceBuffer.updateAndGet(_ ++ chunk).length
              // Accept config from nested "config" field OR top-level fields (backwards compat)
              val cfgSrc = body.hcursor.downField("config").as[Json].toOption.getOrElse(body)
              val c = cfgSrc.hcursor
              val hasRegion = c.downField("inputRegion").as[Json].isRight
              if (hasRegion || body.hcursor.downField("inputRegion").as[Json].isRight) {
                val src = if (hasRegion) c else body.hcursor
                val iOff = src.downField("inputRegion").get[Int]("offset").getOrElse(0)
                val iLen = src.downField("inputRegion").get[Int]("length").getOrElse(1)
                val delay = src.get[Long]("stepDelayMs").getOrElse(100L)
                val maxS  = src.get[Int]("maxSteps").toOption
                sequenceBufferConfig.set(Some((RegionMapping(iOff, iLen), delay, maxS)))
              }
              complete(Json.obj("success" -> Json.fromBoolean(true), "bufferedEvents" -> Json.fromInt(newLen)))
            } } },
            path("configure" / "commit") { post {
              sequenceBufferConfig.get() match {
                case None => complete(StatusCodes.BadRequest -> Json.obj("error" -> Json.fromString("No config buffered. Send a chunk with config first.")))
                case Some((region, delay, maxS)) =>
                  val cfg = SimulationConfig(sequenceBuffer.get(), region, delay, maxS)
                  simLock.synchronized { cancelAutoPlay(); spaceRuntime.configure(cfg) }
                  sequenceBuffer.set(Vector.empty); sequenceBufferConfig.set(None)
                  complete(Json.obj("success" -> Json.fromBoolean(true)))
              }
            } },
            path("start")   { post {
              try {
                spaceRuntime.start()
                val delayMs = spaceRuntime.getStepDelayMs
                startAutoPlay(delayMs)
                complete(Json.obj("success" -> Json.fromBoolean(true)))
              } catch { case e: Exception =>
                complete(StatusCodes.BadRequest -> Json.obj("error" -> Json.fromString(e.getMessage)))
              }
            } },
            path("stop")    { post { simLock.synchronized { cancelAutoPlay(); spaceRuntime.stop() }; complete(Json.obj("success" -> Json.fromBoolean(true))) } },
            path("step")    { post { simLock.synchronized(spaceRuntime.step()) match {
              case None    => complete(Json.obj("done" -> Json.fromBoolean(true), "success" -> Json.fromBoolean(true)))
              case Some(s) => complete(Json.obj("success" -> Json.fromBoolean(true),
                                                "step" -> withStepClock(s.asJson, s.stepNumber.toLong)))
            } } },
            path("reset")   { post { simLock.synchronized { cancelAutoPlay(); spaceRuntime.reset() }; complete(Json.obj("success" -> Json.fromBoolean(true))) } },
            path("state")   { get {
              val ps = spaceRuntime.getPerceptualSpace.getPerceptualVector
              val stateObj = Json.obj(
                "perceptualSpace" -> Json.arr(ps.map(Json.fromDoubleOrNull): _*),
                "currentStep"     -> Json.fromInt(spaceRuntime.getCurrentStep),
                "isRunning"       -> Json.fromBoolean(spaceRuntime.getIsRunning),
                "machines"        -> spaceRuntime.toJson.hcursor.downField("machines").as[Json].getOrElse(Json.arr())
              )
              complete(Json.obj("success" -> Json.fromBoolean(true), "state" -> stateObj))
            } },
            path("history") { get { complete(Json.obj("history" -> spaceRuntime.getHistory.asJson)) } }
          )
        },

        // Perception diagnostic
        path("perception" / "diagnostic") { post { entity(as[Json]) { body =>
          val vec = body.hcursor.downField("universalInputSpace").as[Vector[Double]].getOrElse(Vector.empty)
          complete(engine.getDiagnosticMapping(vec))
        } } },

        // Perceive (Perception Engine push endpoint)
        path("perceive") { post {
          handleExceptions(akka.http.scaladsl.server.ExceptionHandler {
            case e: CloneSnapshotFault => complete(e.status -> Json.obj("error" -> Json.fromString(e.message)))
          }) { entity(as[Json]) { body =>
          val vec      = body.hcursor.downField("vector").as[Vector[Double]].getOrElse(Vector.empty)
          val matchOvr = body.hcursor.get[String]("matchAlgorithmOverride").toOption.map(ComparatorType.fromString)
          val step = cloneLock.synchronized {
            body.hcursor.downField("cloneGenerations").focus.foreach { snapshot =>
              val g=snapshot.asObject.getOrElse(throw CloneSnapshotFault(StatusCodes.BadRequest,"invalid clone generation snapshot"))
              val live=cloneSpace.live
              if(g.size != live.size || live.exists(c=>g(c.cloneId).flatMap(_.asNumber).map(_.toDouble) != Some(c.generation.toDouble)))
                throw CloneSnapshotFault(StatusCodes.Conflict,"stale clone generation snapshot")
            }
            spaceRuntime.processImmediate(vec,matchOvr)
          }
          // No shadow copy of the space is kept in step with this call. The
          // engine's own PerceptionEngine holds a second PerceptualSpace, and
          // this line — plus an onStepComplete hook doing the same thing on
          // every step — mirrored the post-merge vector into it twice per push.
          // Nothing in the engine ever read that copy: its only other readers
          // are tests, and its only other writer is the output merge in
          // RealityEngine.processInput. It was state maintained in lockstep
          // with stepping for no observer, and a second place for the space to
          // be wrong. LSP does adopt the RE's post-merge space, but in its PE,
          // across the process boundary, from the /api/perceive response —
          // which is the observable path. C++ has no step mirror at all.
          // Non-blocking push to the SSE broadcast hub so observers never stall the caller
          // The SSE hub gets the whole step: subscribers are observation
          // points and asked for everything by subscribing.
          sseQueue.offer(step)
          // The SSE hub above gets the whole step: subscribers asked for
          // everything by subscribing. Only the caller's response is narrowed.
          complete(withStepClock(trimStepJson(selectStepSubset(step, body).asJson, body), step.stepNumber.toLong))
        } } } },

        // ── /api/engine/config — one pathway for every runtime control ────
        //
        // SURFACE_SPEC.md, "/api/engine/config". The control's name, scope and
        // default come from that document, not from here: three runtimes each
        // choosing a reasonable value is how historyLimit became 256/250/1000.
        pathPrefix("engine" / "config") { concat(
          pathEnd { get {
            // Emitted sorted by name. A set walked in each runtime's own
            // iteration order reports the same content three ways and no
            // comparison finds a majority (#197).
            complete(Json.obj("controls" -> Json.arr(engineControls.map(_.read()): _*)))
          } },
          path(Segment) { control =>
            val found = engineControls.find(_.name == control)
            val unknown = complete(StatusCodes.NotFound,
                                   Json.obj("error" -> Json.fromString(s"Unknown control: $control")))
            found match {
              case None => concat(get { unknown }, put { entity(as[Json]) { _ => unknown } }, delete { unknown })
              case Some(c) => concat(
                get { complete(c.read()) },
                put { entity(as[Json]) { body =>
                  c.write(body) match {
                    case Left(r)     => complete(r.status, Json.obj("error" -> Json.fromString(r.message)))
                    case Right(json) => complete(json)
                  }
                } },
                // "Restore the declared default", not "remove the control" —
                // controls are fixed by the specification.
                delete { complete(c.reset()) }
              )
            }
          }
        ) },

        // Runtime introspection — parity with /api/runtime/* on LSP and CPP runtimes
        pathPrefix("runtime") { concat(
          // ── Runtime snapshots (RealityEngine_CI#287; SURFACE_SPEC "Routes") ──
          path("snapshot") { post { entity(as[Json]) { body => complete(storeGuard(snapshotCapture(body))) } } },
          path("snapshots") { get { complete(storeGuard(
            if (snapshotStore.enabled) StatusCodes.OK -> snapshotStore.list else snapshotsOff)) } },
          path("snapshots" / "nearest") { post { entity(as[Json]) { body => complete(storeGuard(snapshotNearest(body))) } } },
          path("snapshot" / Segment) { id => concat(
            get { complete(storeGuard(
              if (!snapshotStore.enabled) snapshotsOff
              else snapshotStore.get(id).fold[(StatusCode, Json)](StatusCodes.NotFound -> err(s"no snapshot $id"))(StatusCodes.OK -> _))) },
            delete { complete(storeGuard(
              if (!snapshotStore.enabled) snapshotsOff
              else if (snapshotStore.remove(id)) StatusCodes.OK -> Json.obj("deleted" -> Json.fromString(id))
              else StatusCodes.NotFound -> err(s"no snapshot $id"))) }) },
          path("restore") { post { entity(as[Json]) { body => complete(storeGuard(snapshotRestore(body))) } } },
          path("metrics") { get { complete(Json.obj(
            "stats"            -> engine.getStats,
            "domainWorkerPool" -> Json.obj("semantics" -> Json.fromString("akka-futures"))
          )) } },
          path("vector-space") { get {
            val dim    = spaceRuntime.getPerceptualSpace.getPerceptualVector.length
            // Input AND output. This folded over input mappings alone, so it
            // under-reported for every machine whose output region sits beyond
            // its input — much of the corpus. Now shared with the write path,
            // which refuses below it (RealityEngine_CI#425).
            // The corpus requirement alone. Folding in `dim` reported
            // max(current width, corpus requirement), which is a different
            // quantity under the same name — and made this runtime disagree
            // with the other two: measured on one corpus, cpp and lsp reported
            // 7504 while this reported 7680, the width it happened to hold.
            //
            // The write path already reads `spaceRuntime.requiredDimension`
            // directly, so keeping the max() here meant the field a caller
            // reads and the bound the engine enforces were two different
            // numbers (RealityEngine_CI#425, #364).
            val reqDim = spaceRuntime.requiredDimension
            complete(Json.obj(
              "dimension"                 -> Json.fromInt(dim),
              "requiredDimension"         -> Json.fromInt(reqDim),
              "encoding"                  -> Json.fromString("dense-float64-clamped-0-1"),
              "mappingVersion"            -> Json.fromInt(100),
              "eventBusSubscriptionCount" -> Json.fromInt(spaceRuntime.eventBusSubscriptionCount)
            ))
          } },
          path("storage-footprint") { get { complete(storageFootprintJson()) } },
          path("options") { concat(
            get  { complete(runtimeOptionsJson()) },
            // Writes through the control table, so this verb and
            // /api/engine/config cannot disagree about which controls exist or
            // what they accept.
            patch { entity(as[Json]) { body =>
              engineControls.filter(_.scope == "engine").foreach { c =>
                if (body.hcursor.downField(c.name).succeeded)
                  c.write(Json.obj("value" -> body.hcursor.downField(c.name).focus.getOrElse(Json.Null)))
              }
              complete(runtimeOptionsJson())
            } }
          ) }
        ) },

        // Governance / paging decision resolver — single source of truth for on-call routing
        path("governance" / "route") { get {
          parameter("machineId".?) { mid =>
          parameter("sequenceId".?) { sid =>
          parameter("values".?) { vals =>
            (mid, sid, vals) match {
              case (Some(machineId), Some(sequenceId), Some(valuesStr)) =>
                engine.getMachine(machineId) match {
                  case None => complete(StatusCodes.NotFound -> Json.obj("error" -> Json.fromString(s"Machine not found: $machineId")))
                  case Some(machine) =>
                    val values = valuesStr.split(",").flatMap(s => Try(s.trim.toDouble).toOption).toVector
                    resolveGovernance(machine, sequenceId, values) match {
                      case None    => complete(StatusCodes.NotFound -> Json.obj("error" -> Json.fromString(s"No triggerConfig rule matches (sequenceId=$sequenceId, values=$valuesStr)")))
                      case Some(d) => complete(Json.obj("success" -> Json.fromBoolean(true), "decision" -> d))
                    }
                }
              case _ => complete(StatusCodes.BadRequest -> Json.obj("error" -> Json.fromString("machineId, sequenceId, and values query parameters are required")))
            }
          }}}
        } },

        // ── Demos ────────────────────────────────────────────────────────────────
        pathPrefix("demo") { concat(
          path("multi-step")  { get { demoMachineResponse("Multi-Step State Machine", "MultiStep.json",           "Multi-Step State Machine") } },
          path("data-center") { get { demoMachineResponse("Data Center Monitoring",   "DataCenterMonitoring.json", "Data Center Monitoring") } },
          path("kleene-star") { get { demoMachineResponse("Kleene Star Operator",     "KleeneStar.json",           "Kleene Star Operator") } },
        ) },

        // SSE step-stream — Visualizer Backend subscribes here as a passive observer.
        // Each subscriber gets a live-only feed; the dropHead queue ensures the VB
        // always sees the latest step and never blocks the PE.x.RE.x.PE cycle.
        // keepAlive injects a heartbeat comment every 15 s so the connection
        // survives Akka HTTP's default 60 s idle-timeout when no steps flow.
        path("engine" / "stream") { get {
          complete(sseBroadcast
            .map(step => ServerSentEvent(step.asJson.noSpaces))
            .keepAlive(15.seconds, () => ServerSentEvent.heartbeat))
        } },

          // Root /api
          pathEndOrSingleSlash { get { complete(Json.obj(
            "name"    -> Json.fromString("Reality Engine"),
            "version" -> Json.fromString("1.0.0"),
            "status"  -> Json.fromString("running")
          )) } }
        )
      }
    )
  } }

  /** A request body that is not valid JSON is bad input: 400 with the error
    * envelope, `{"error": "invalid JSON body: ..."}` and a JSON content type
    * (SURFACE_SPEC.md "Error envelope", owner ruling 2026-11-01,
    * RealityEngine_CI#691, Scala#202). akka-http's default answered the same
    * 400 as plain text. Every other rejection keeps the default. */
  val rejections: RejectionHandler = RejectionHandler.newBuilder()
    .handle { case MalformedRequestContentRejection(message, _) =>
      complete(StatusCodes.BadRequest, Json.obj("error" -> Json.fromString(s"invalid JSON body: $message")))
    }
    .result()
    .withFallback(RejectionHandler.default)

  /** The participant clock on every request (RealityEngine_CI#600): each
    * request is a receive, applied before it is handled -- max(local, received)
    * + 1 with an RE-Clock header, + 1 without -- and a malformed or repeated
    * header is refused with 400 (still a receive). Each response, a rejection
    * turned into one included, is a send: the clock ticks, then stamps it. */
  private def participantClock(inner: Route): Route = extractRequest { request =>
    val clock  = spaceRuntime.participantClock
    val values = request.headers.filter(_.lowercaseName == "re-clock").map(_.value)
    val stamp  = mapResponseHeaders(_ :+ RawHeader("RE-Clock", clock.header(clock.send())))
    values match {
      case Seq() =>
        clock.countHeader(InstanceClock.HeaderMissing); clock.receive(None)
        stamp(handleRejections(rejections)(inner))
      case Seq(one) if InstanceClock.parseHeader(one).isDefined =>
        clock.countHeader(InstanceClock.HeaderReceived); clock.receive(InstanceClock.parseHeader(one))
        stamp(handleRejections(rejections)(inner))
      case _ =>
        clock.countHeader(InstanceClock.HeaderRejected); clock.receive(None)
        stamp(complete(StatusCodes.BadRequest, Json.obj("error" -> Json.fromString("malformed RE-Clock header"))))
    }
  }

  val routes: Route = respondWithHeaders(corsHeaders) {
    participantClock {
      options { complete(StatusCodes.NoContent) } ~ innerRoutes
    }
  }
}

/** Types for the `/api/engine/config` control table.
  *
  * Outside `Routes` rather than inside it: declared as members they would be
  * path-dependent types, and every pattern match on one would carry an outer
  * reference the compiler cannot check at run time. Neither closes over a
  * `Routes` instance, so the nesting bought nothing and cost two warnings.
  */
private[api] object EngineConfig {
  /** A refusal a write returns instead of pretending to succeed. */
private[api] final case class ControlRefusal(message: String, status: StatusCode)

/** One control on the `/api/engine/config` pathway.
  *
  * Phase 1 carried its single control as `if (control != "transitionsInhibited")`
  * in each of four directives. A branch per control is how a runtime implements
  * four of five and answers 404 for the rest while reporting success on
  * everything it does support — and this surface exists to be compared, so a
  * control missing from one runtime is the defect rather than a difference.
  */
private[api] final case class EngineControl(
  name:  String,
  scope: String,
  read:  () => Json,
  write: Json => Either[ControlRefusal, Json],
  reset: () => Json
)
}

object Routes {
  private val DecimalNumber = """[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?""".r

  /** A query value read as a number (RealityEngine_CI#674): the whole string
   *  must be a decimal number and the result finite. `toDouble` alone would
   *  accept "NaN", "Infinity", "0x1p3", "1d" and surrounding spaces. */
  def parseFiniteNumber(text: String): Option[Double] =
    if (DecimalNumber.matches(text)) Some(text.toDouble).filter(_.isFinite) else None
}
