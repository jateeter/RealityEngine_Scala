package com.realityengine.perception.engine

import io.circe.Json

import com.fasterxml.uuid.Generators
import com.realityengine.perception.models._

import scala.util.Random

/**
 * PerceptionEngine — Scala port of the TypeScript PerceptionEngine.
 *
 * All public methods are synchronized: the auto-push Akka scheduler and
 * inbound HTTP requests both touch engine state concurrently.
 *
 * Signal generation lives in the companion object as pure functions.
 */
class PerceptionEngine(initialDimension: Int = sys.env.getOrElse("VECTOR_DIMENSION", "7680").toIntOption.getOrElse(7680)) {
  private val uuidGen = Generators.timeBasedReorderedGenerator()
  // Minted identity is `<prefix>-<uuid>` on every runtime (RealityEngine_CI#518):
  // a source id this engine mints carries the `source-` prefix the C++ and LSP
  // PEs use, so all three are one shape and recognisable as minted.
  private def mintSourceId(): String = s"source-${uuidGen.generate()}"

  private var retiredSourceCells: Set[Int] = Set.empty
  private var sources: Map[String, SourceConfig]        = Map.empty
  private var testStep: Map[String, Int]                = Map.empty
  private var walkState: Map[String, Vector[Double]]    = Map.empty
  // The OSRE cells of the last push: cell -> (writing machine's name, its
  // declared outputMergeTransformation) (ARBITER_CONTRACT.md §4.4b).
  private var osreFold: Map[Int, (String, String)]      = Map.empty
  // Source-vs-OSRE folds of the last push assembly (§4.4b, CI#525).
  private var lastFolds: Vector[Json]                   = Vector.empty
  // The RE-Clock {instance, lamport} of the request that last wrote each
  // source's value: the composition record's causedBy (CI#603). Beside the
  // source, as activatedAt is, so GET /api/sources is unchanged.
  private var causedByOf: Map[String, Json]             = Map.empty
  // Each input cell's winner at the last push assembly (CI#603).
  private var lastComposition: Vector[com.realityengine.perception.isre.Isre.Winner] = Vector.empty
  def foldsJson: Vector[Json] = synchronized { lastFolds }
  def composition: Vector[com.realityengine.perception.isre.Isre.Winner] = synchronized { lastComposition }

  /** Set from each push's mergeBatch; see OsreFold. */
  def setOsreFoldCells(cells: Map[Int, (String, String)]): Unit = synchronized { osreFold = cells }
  /** A bare operator per cell, no machine name. */
  def setOsreFold(cells: Map[Int, String]): Unit = synchronized { osreFold = cells.map { case (c, t) => c -> ("", t) } }
  // Activation instants (ARBITER_CONTRACT.md §4.4b): the globalStep at which
  // each source last became active. Kept beside the source rather than on it,
  // because SourceConfig is what GET /api/sources serialises.
  private var activatedAt: Map[String, Long]            = Map.empty
  // STT contention of the last push assembly, and per-source counters.
  private var lastContention: Vector[ContendedCell]     = Vector.empty
  private var contentionTransition: Long                = 0L
  private var contentionCounters: Map[String, (Long, Long)] = Map.empty
  // Run state the store cached, held aside until an integration registers the
  // source it belongs to. Membership comes from re-registration
  // (RealityEngine_CI SURFACE_SPEC.md point 5), so nothing here is a member of
  // the source set: it contributes no values, grows no space, and is invisible
  // to /api/sources until claimed.
  //
  // Boot used to restore these straight into `sources`. On a 12-machine corpus
  // that left scala-1 holding 815 sources against cpp-1 and lsp-1's 0, growing
  // the perceptual space to 16942 against their 14388 — and space length is
  // part of every ISRE and OSRE entry, so the runtimes diverged at step 0
  // before any stimulus (#58).
  private var cachedFromStore: Map[String, SourceConfig] = Map.empty
  // Persistent perceptual space — carries machine outputs forward.  Grows
  // dynamically as sources with higher offsets are added so machines whose
  // perceptualMapping extends beyond the initial dimension still receive
  // input on every push.  Without this, sources whose region starts at or
  // beyond vectorDimension are silently skipped in assembleVector and the
  // corresponding machines never see their inputs change.
  @volatile private var _vectorDimension: Int           = initialDimension
  private var persistentVector: Array[Double]           = new Array[Double](initialDimension)
  def vectorDimension: Int = _vectorDimension

  /** Expand persistentVector and vectorDimension to cover [0, requiredEnd). */
  private def ensureCapacity(requiredEnd: Int): Unit = {
    if (requiredEnd > _vectorDimension) {
      val previous = _vectorDimension
      val grown = new Array[Double](requiredEnd)
      System.arraycopy(persistentVector, 0, grown, 0, previous)
      persistentVector  = grown
      _vectorDimension  = requiredEnd
      System.err.println(s"[PerceptionEngine] perceptionDimension grew $previous → $requiredEnd")
    }
  }

  var globalStep: Long = 0L
  var matchAlgorithm: MatchAlgorithm = MatchAlgorithm.Gte

  def setMatchAlgorithm(algo: MatchAlgorithm): Unit = synchronized {
    matchAlgorithm = algo
  }

  // ── Source CRUD ───────────────────────────────────────────────────────────

  /** Add a source, keeping a caller-supplied id and generating one only when
    * the config does not carry one.
    *
    * This matches C++ (`if (source.id.empty()) source.id = make_id("source")`),
    * which is the canonical definition. Overwriting unconditionally meant the
    * deterministic `test-<machineId>` id that bootstrapSourcesFromMachines
    * builds was discarded, so Scala served random UUIDs where C++ and LSP
    * served `test-machine-dcmemoryalertff` — the last thing keeping
    * /api/sources and /api/state off three-way byte equality
    * (RealityEngine_CI#91).
    *
    * The decoders default an absent `id` to "", so sources created through
    * POST /api/sources are unaffected unless the caller supplies one.
    */
  /** A sensor's stored activity, derived rather than accepted.
    *
    * An integration source's activity is always traceable to an ingress event:
    * registration declares the source — completely, and inactive
    * (RealityEngine_CI#163 point 2a) — and activity is earned by the first
    * value (point 2b). So no registration path may originate activity for a
    * sensor, and the flag a caller asks for is not consulted: it is derived
    * from whether a value is in hand and inside its TTL.
    *
    * Enforced here because every construction path funnels through addSource
    * and updateSource — the MQTT bridge's auto-provision, the
    * signal/HealthKit/CareKit ingest paths, POST /api/sources and PATCH
    * /api/sources/:id. Several of those hand in `active = true` inline, which
    * advertised a sensor that had never reported (RealityEngine_CI#199). A path
    * that constructs the source while delivering a value still comes out
    * active, because it sets lastValue/lastUpdated first and so satisfies the
    * predicate.
    *
    * Activation is earned; deactivation is not. Callers that mean to pause a
    * source clear the flag through the route, which honours it explicitly —
    * see PerceptionRoutes. This function only refuses to *originate* activity.
    *
    * Applied at the HTTP surface rather than inside addSource. addSource is a
    * constructor and is documented as honouring the activity it is given —
    * "it is not a registration" (SourceDeclarationSpec) — and the integration
    * paths that ARE registrations already use declareSource, which declares
    * inactive. What was missing is that POST /api/sources reaches addSource
    * directly, so an external caller could assert a sensor active where an
    * integration could not. The invariant belongs where that caller arrives.
    */
  def deriveSensorActivity(src: SourceConfig, now: Long): SourceConfig = src match {
    // A conjunction, and the second term is "has a value ever arrived", not "is
    // that value still fresh":
    //
    //     stored_active = requested_active AND (lastUpdated is set)
    //
    // Asking for `true` on a sensor that has never reported yields `false` —
    // the whole of #199. Asking for `false` yields `false` whatever the value
    // says, so a pause is honoured.
    //
    // Freshness is deliberately not part of it. Expiry is a read-time question:
    // `reported` is `stored AND validated` (#175), and that separation is
    // load-bearing — a sensor fed and then lapsed keeps its stored flag and is
    // demoted on the way out, so a later value revives it without anything
    // having to re-establish the flag. Validating at storage time writes the
    // demotion back, which ReportedActivitySpec asserts against directly.
    //
    // Narrower than C++'s add_source, which derives from liveness and does
    // write the demotion back. Both refuse to originate activity — the
    // invariant #163 point 2b states and the one #199 is about; they differ on
    // whether storage or serialization owns expiry, and here that is settled.
    // The TypeScript PE uses this same rule.
    case s: SensorSourceConfig => s.withActive(s.active && s.lastUpdated.isDefined)
    case other                 => other
  }

  /** Activity for the kinds whose rule is answerable at registration.
    *
    * RealityEngine_CI#358, settled in RealityEngine_CI SURFACE_SPEC.md
    * "Already-settled instances" (2026-09-12): the point-3 rules are *the*
    * activity rules, evaluated wherever activity is computed. A test source's
    * term — its interned sequence is non-empty — is answerable the moment the
    * source is declared, so it is answered then rather than deferred to the
    * first reset. This runtime declared 21 of 41 active at registration and 26
    * after a reset against the same unchanged state; two observation points
    * evaluating the same rules must agree.
    *
    * Sensors are deliberately excluded. Point 2(a)'s "declares ... inactive" is
    * scoped to integration sources, matching 2(b)'s "a source from an
    * integration", so activation stays earned by ingress and never asserted by
    * a caller (#199) — and `SourceDeclarationSpec` pins exactly that for
    * `addSource`, which honours the activity a sensor is given.
    */
  private def deriveRegistrationActivity(src: SourceConfig): SourceConfig = src match {
    case t: TestSourceConfig      => t.withActive(t.inputs.nonEmpty)
    case s: SimulatedSourceConfig => s.withActive(true)
    case other                    => other
  }

  private def isForeignSource(src: SourceConfig): Boolean = src match {
    case s: SensorSourceConfig => s.foreignOrigin
    case _                     => false
  }

  private def originInstanceOf(src: SourceConfig): String = src match {
    case s: SensorSourceConfig => s.originInstance.getOrElse("")
    case _                     => ""
  }

  def addSource(config: SourceConfig): SourceConfig = addSource(config, Json.Null)
  def addSource(config: SourceConfig, causedBy: Json): SourceConfig = synchronized {
    val id  = if (config.id.nonEmpty) config.id else mintSourceId()
    sources.get(id).foreach { existing =>
      if (isForeignSource(existing) != isForeignSource(config) ||
          originInstanceOf(existing) != originInstanceOf(config)) {
        throw new IllegalArgumentException(
          "source_ownership_conflict: foreign-origin and locally owned sources cannot merge or overwrite"
        )
      }
    }
    causedByOf = causedByOf + (id -> causedBy)
    val src = deriveRegistrationActivity(applyId(config, id))
    ensureCapacity(src.region.offset + src.region.length)
    val withCached = inheritCached(src)
    store(id, withCached)
    initRuntimeState(id, withCached)
    withCached
  }

  /** Register a sensor Source from a committed A2A message/send payload,
    * isolating foreign-origin Sources under foreign:<originUuid>:<baseId> (AAUTH-16).
    */
  def registerA2AIngressSource(
    values: Json,
    ext: Json,
    originInstance: Option[String] = None,
    foreignOrigin: Boolean = false,
  ): Option[SourceConfig] = {
    val obj = values.asObject.getOrElse(return None)
    val nums = Vector.newBuilder[Double]
    for (k <- obj.keys.toVector.sorted) {
      obj(k).foreach { v =>
        v.asNumber.map(_.toDouble) match {
          case Some(d) if !d.isNaN && !d.isInfinite => nums += d
          case _ =>
            v.asArray.foreach(_.foreach(_.asNumber.map(_.toDouble).foreach { d =>
              if (!d.isNaN && !d.isInfinite) nums += d
            }))
        }
      }
    }
    val vec = nums.result()
    if (vec.isEmpty) return None

    val extDisp = ext.hcursor.downField("dispatch").focus.getOrElse(Json.obj())
    val extFrame = ext.hcursor.downField("frame").focus.getOrElse(Json.obj())
    val baseId = extDisp.hcursor.get[String]("sensorId").toOption.filter(_.nonEmpty)
      .orElse(extFrame.hcursor.get[String]("assetId").toOption.filter(_.nonEmpty))
      .orElse(extDisp.hcursor.get[String]("dispatchId").toOption.filter(_.nonEmpty))
      .getOrElse("a2a-ingress")

    val regOpt = extDisp.hcursor.downField("region").focus.filter(_.isObject)
      .orElse(extFrame.hcursor.downField("region").focus.filter(_.isObject))
    val region = regOpt.flatMap { r =>
      val off = r.hcursor.get[Int]("offset").getOrElse(0)
      val len = r.hcursor.get[Int]("length").getOrElse(0)
      if (off >= 0 && len > 0) Some(Region(off, len)) else None
    }.getOrElse(Region(0, vec.length))
    val ttlMs = extDisp.hcursor.get[Long]("ttlMs").toOption.filter(_ > 0L).getOrElse(30000L)
    val now = System.currentTimeMillis()

    val src = if (foreignOrigin && originInstance.exists(_.nonEmpty)) {
      val low = originInstance.get.trim.toLowerCase
      val uuid = if (low.startsWith("urn:uuid:")) low.stripPrefix("urn:uuid:") else low
      val scoped = s"foreign:$uuid:$baseId"
      SensorSourceConfig(
        id = scoped,
        name = scoped,
        region = region,
        active = true,
        sensorId = scoped,
        lastValue = vec,
        lastUpdated = Some(now),
        ttlMs = ttlMs,
        origin = Some(s"a2a.foreign.$uuid"),
        originInstance = Some(s"urn:uuid:$uuid"),
        foreignOrigin = true,
      )
    } else {
      SensorSourceConfig(
        id = baseId,
        name = s"a2a:$baseId",
        region = region,
        active = true,
        sensorId = baseId,
        lastValue = vec,
        lastUpdated = Some(now),
        ttlMs = ttlMs,
        origin = Some("a2a"),
        originInstance = None,
        foreignOrigin = false,
      )
    }
    Some(addSource(src))
  }

  /** Declare a source as part of an integration registering — the membership
    * half of the source contract (RealityEngine_CI#163 points 1, 2a and 3).
    *
    * Registration happens two ways with one meaning: at boot from declared
    * configuration (the MQTT mapping registry, INTEGRATIONS_CONFIG source
    * mappings, the PE source-bootstrap flag) or dynamically at runtime
    * (POST /api/mqtt/enable, an ACP session opening, the HealthKit bridge
    * handshake). Either way the integration declares its full source set up
    * front, and `GET /api/sources` reflects it before any traffic arrives.
    *
    * Two properties distinguish this from `addSource`:
    *
    *  - **Declared inactive.** Activity is earned by the first value and stays
    *    lazy by design (point 2b). Materialising a source `active = true` on
    *    its first value — which MQTT and the completion/HealthKit ingest paths
    *    both did — means no declared-inactive state ever exists for those
    *    integrations, so nothing can observe the set before it is live.
    *  - **Idempotent.** Re-registration is the same event as first
    *    registration, so it must not disturb an existing source's activity,
    *    cached value or playback cursor. Sensors dedupe on their logical
    *    `sensorId` as well as their id, matching what the ingest paths check.
    *
    * Returns the source now under that identity — the freshly declared one, or
    * the existing one left untouched.
    */
  def declareSource(config: SourceConfig): SourceConfig = synchronized {
    val existing = config match {
      case s: SensorSourceConfig =>
        sources.get(s.id).orElse(
          sources.values.collectFirst { case e: SensorSourceConfig if e.sensorId == s.sensorId => e })
      case other => sources.get(other.id)
    }
    existing.getOrElse {
      val id       = if (config.id.nonEmpty) config.id else mintSourceId()
      // Declared inactive (point 2a); inheritCached may then restore a cached
      // value and, if that value still supports it, the cached activity.
      val declared = inheritCached(applyId(config.withActive(false), id))
      ensureCapacity(declared.region.offset + declared.region.length)
      store(id, declared)
      initRuntimeState(id, declared)
      declared
    }
  }

  /** Restore a previously persisted source preserving its original ID.
    *
    * The store caches run state — cached value and cached activity — and never
    * membership (RealityEngine_CI#163 point 5). So a restored source brings its
    * recorded `active` flag back with it, and that claim is then **validated**
    * rather than overridden: a sensor holding a value outside its TTL is
    * deactivated, one holding a live value is left active.
    *
    * This supersedes the blanket "restore always inactive" rule (#55). That
    * rule was aimed at the right target — on a freshly booted one-machine
    * universe scala-1 arrived holding 56 PE sources against C++'s 1 and LSP's
    * 0, and emitted `localai` output cells at step 0 that neither of the others
    * did (#54):
    *
    *     osre cpp-1   set=0 []
    *     osre lsp-1   set=0 []
    *     osre scala-1 set=4 [7449, 7457, 7581, 7589]
    *
    * Every value in a `localai` window is a *response* to a dispatch this
    * process has not yet made, so a value present at step 0 is last run's
    * answer to a question nobody asked. But those values are stale by their own
    * TTL, so validation deactivates them on the evidence — which is what the
    * blanket rule was approximating.
    *
    * Forcing inactive additionally cost something: an integration with a
    * dispatch in flight when the process ended — an ACP completion pending, an
    * MQTT signal mid-delivery, a HealthKit batch part-ingested — needs the fact
    * that its source was live to survive the restart, or the retry resumes
    * against a source the engine believes never carried data.
    */
  def restoreSource(src: SourceConfig): Unit = synchronized {
    cachedFromStore = cachedFromStore + (src.id -> src)
  }

  /** Cached run state an integration inherits when it registers a source.
    *
    * Membership is not restored — that is the whole point (#58). A persisted
    * record no integration has re-registered this run is not a member of the
    * set, so it stays here, contributes nothing to `assembleVector`, and does
    * not grow the perceptual space.
    *
    * When registration does arrive for that id, the cached value and cached
    * activity come with it — validated, so a value outside its TTL restores as
    * inactive. That is what lets an interrupted dispatch resume against a
    * source known to have been live, without letting a stale one claim it.
    *
    * Only a sensor's activity is inherited. A test or simulated source's
    * activity is its rule's, already evaluated by the registration that is
    * declaring it (RealityEngine_CI#358), and nothing the store kept can add to
    * or subtract from that. Applying the cached flag to them overwrote the rule
    * with `false` — `cachedValueSupportsActivity` has no evidence for any
    * non-sensor — so every corpus test source this runtime had ever persisted
    * booted inactive while C++ and LSP armed it: 0 of 21 against 21 and 21 on a
    * restarted regression universe.
    */
  private def inheritCached(declared: SourceConfig): SourceConfig =
    cachedFromStore.get(declared.id) match {
      case None => declared
      case Some(cached) =>
        cachedFromStore = cachedFromStore - declared.id
        (declared, cached) match {
          case (d: SensorSourceConfig, c: SensorSourceConfig) =>
            val withValue = d.copy(lastValue = c.lastValue, lastUpdated = c.lastUpdated)
            withValue.withActive(
              cached.active && cachedValueSupportsActivity(withValue, System.currentTimeMillis()))
          case _ => declared
        }
    }

  /** Sources the store cached that nothing has registered this run.
    *
    * Reported for diagnosis — a growing count means integrations are not
    * re-registering what the store remembers.
    */
  def unclaimedCachedCount: Int = synchronized { cachedFromStore.size }

  /** Dimension the currently-registered sources actually require.
    *
    * Never below the configured initial dimension: that is a deployment input,
    * not something the source set earns.
    */
  private def requiredDimension: Int =
    sources.values.foldLeft(initialDimension)((acc, s) => math.max(acc, s.region.offset + s.region.length))

  def removeSource(id: String): Boolean = synchronized {
    if (sources.contains(id)) {
      testStep      = testStep  - id
      walkState     = walkState - id
      sources       = sources   - id
      activatedAt   = activatedAt - id
      contentionCounters = contentionCounters - id
      true
    } else false
  }

  def updateSource(id: String, patch: SourceConfig): Option[SourceConfig] = synchronized {
    if (!sources.contains(id)) None
    else {
      val updated = applyId(patch, id)
      store(id, updated)
      Some(updated)
    }
  }

  /** Clear a source's stored active flag.
    *
    * Activation is earned; deactivation is not, and the two directions do not
    * need the same rule. Clearing the flag asserts nothing about ingress: the
    * source keeps its value, keeps its TTL, and the next value re-earns
    * activity through the ordinary path. It says only "do not use this right
    * now" — the one lever an operator has, and derivation applied to both
    * directions would disconnect it (RealityEngine_CPP#43).
    */
  def deactivateSource(id: String): Boolean = synchronized {
    sources.get(id) match {
      case None => false
      case Some(src) =>
        store(id, src.withActive(false))
        true
    }
  }

  /** CAS retirement under the same monitor as ingress and push assembly.
    * The cache fence also rejects stale cells echoed by a late RE reply. */
  def reconcileExpiredSource(id: String, expected: Json): Option[SourceConfig] = synchronized {
    sources.get(id) match {
      case Some(s: SensorSourceConfig) =>
        val fields = Vector("id", "sensorId", "name", "type", "origin", "ttlMs", "region", "lastUpdated", "lastValue")
        val actual = PerceptionJsonCodecs.encodeSourceConfig(reported(s))
        val equal = expected.asObject.exists(_.size == fields.size) && fields.forall { key =>
          expected.hcursor.downField(key).focus.isDefined && expected.hcursor.downField(key).focus == actual.hcursor.downField(key).focus
        }
        val Region(offset, length) = s.region
        val valid = offset >= 0 && length > 0 && offset.toLong+length <= persistentVector.length && s.ttlMs > 0 && s.origin.exists(_.nonEmpty)
        val expired = s.lastUpdated match {
          case None => s.lastValue.isEmpty
          case Some(at) => at >= 0 && System.currentTimeMillis()-at > s.ttlMs
        }
        val collision = sources.exists { case (otherId, other) =>
          otherId != id && (other.region.offset < 0 || other.region.length < 0 || (other match { case x: SensorSourceConfig => x.sensorId == s.sensorId; case _ => false }) ||
            (other.region.length > 0 && other.region.offset.toLong < offset.toLong+length && offset.toLong < other.region.offset.toLong+other.region.length))
        }
        if (!equal || !valid || !expired || collision || (offset until offset+length).exists(osreFold.contains)) None
        else {
          (offset until offset+length).foreach { cell => persistentVector(cell)=0.0; retiredSourceCells += cell }
          val retired = s.copy(active=false)
          sources = sources.updated(id, retired)
          Some(retired)
        }
      case _ => None
    }
  }

  def getSource(id: String): Option[SourceConfig] = synchronized { sources.get(id) }

  /** Sources in canonical order: (name, id).
    *
    * `sources` is a Map keyed by id and ids are generated per runtime, so every
    * PE listed sources differently — C++ by id, Scala and LSP by hash order,
    * TypeScript by insertion order.  Four engines, four orderings, on an
    * endpoint under byte comparison.
    *
    * This is the **stored** view: each source carries the `active` flag the
    * engine is holding for it. That is what the store persists and what a PATCH
    * merges onto. What gets *reported* is `reportedSources` — see there. */
  def getSources: Vector[SourceConfig] =
    synchronized { sources.values.toVector.sortBy(s => (s.name, s.id)) }

  /** Sources as they are **reported**, with every `active` flag validated
    * against the state backing it (RealityEngine_CI#175).
    *
    *     reported_active = stored_active AND validated_active(kind)
    *
    * Activity expiry is continuous, not an event. Nothing runs when a sensor's
    * TTL lapses, so between resets the stored flag drifts away from what the
    * source can actually supply: `assembleVector` was already zeroing an expired
    * sensor's window while `/api/sources` and `/api/state` still advertised it
    * `active: true`. Validating at reset closed the gap only at reset; deriving
    * the reported value at every read closes it always.
    *
    * Both conjuncts carry weight and neither can be dropped:
    *
    *  - `stored_active` keeps activity something a source has to be *given*. An
    *    operator pause (PATCH /api/sources/:id) and a finished non-looping test
    *    source both read inactive through it, and it is what preserves the
    *    ingress invariant — a declared sensor that has never been fed has
    *    `stored_active = false` and no amount of validation can make it live.
    *  - `validated_active` stops a stale flag being reported as live.
    *
    * So validation can only ever take activity away. Granting it stays with the
    * paths entitled to: `updateSensorValue` for a sensor's first (or next)
    * value, `reset` for a rewound run, `addSource`/`declareSource` for what the
    * registration asked for.
    *
    * This is a read. The stored flag is untouched — a source demoted here is
    * still holding its own `active = true`, and the ingress or reset that
    * revalidates it finds exactly the state it left behind.
    *
    * The clock is read once for the whole pass, for the same reason `reset`
    * reads it once: two sensors with identical `lastUpdated` and `ttlMs` must
    * not serialize differently because the map crossed a millisecond boundary.
    */
  def reportedSources: Vector[SourceConfig] = synchronized {
    val now = System.currentTimeMillis()
    getSources.map(reportedView(_, now))
  }

  /** The reported view of a single source — `reportedSources` for the
    * one-source responses (`POST /api/sources`, `PATCH /api/sources/:id`, the
    * ingest and bootstrap payloads that echo the source they touched).
    *
    * Those serialize a source too, and a reported `active` that depends on
    * which endpoint answered would be the same drift in a new place. */
  def reported(src: SourceConfig): SourceConfig =
    reportedView(src, System.currentTimeMillis())

  /** Find an existing sensor source by its logical sensorId (not its UUID). */
  def findSensorBySensorId(sensorId: String): Option[SensorSourceConfig] = synchronized {
    sources.values.collectFirst { case s: SensorSourceConfig if s.sensorId == sensorId => s }
  }

  // ── Sensor push ───────────────────────────────────────────────────────────

  /** Feed a sensor source its next value.
    *
    * This is where a declared sensor **earns its activity**. Registration
    * declares the source inactive (`declareSource`) and the first value is what
    * makes it live — the stack's standing rule, "PE sources are declared
    * inactive and activated by their first value" (RealityEngine_CI#163 point
    * 2b).
    *
    * Setting the flag here is what makes the declared-inactive state and
    * reset's TTL validation safe to have. Both can deactivate a sensor; without
    * an ingress path that reactivates, a sensor demoted by an expired TTL would
    * stay demoted through every subsequent reading and contribute zeros forever
    * while holding a fresh value — a worse defect than the stale `active: true`
    * the validation is there to fix.
    */
  def updateSensorValue(sensorId: String, values: Vector[Double]): Boolean = updateSensorValue(sensorId, values, Json.Null)
  def updateSensorValue(sensorId: String, values: Vector[Double], causedBy: Json): Boolean = synchronized {
    sources.values.find {
      case s: SensorSourceConfig if s.sensorId == sensorId => true
      case _ => false
    } match {
      case Some(s: SensorSourceConfig) =>
        val updated = s.copy(
          active      = true,
          lastValue   = values.take(s.region.length),
          lastUpdated = Some(System.currentTimeMillis()),
        )
        store(s.id, updated)  // earning activity is an activation (§4.4b)
        causedByOf = causedByOf + (s.id -> causedBy)
        true
      case _ => false
    }
  }

  // ── Vector assembly ───────────────────────────────────────────────────────

  /**
   * Assemble the next push vector from persistentVector + active sources.
   * Pure read — does not modify persistentVector.
   */
  def assembleVector(): Vector[Double] = synchronized { assembleWithFolds()._1 }

  /** The assembled vector and every Source-vs-OSRE fold it made, ascending by
    * cell. Only the push records the folds (recordContention). */
  def assembleWithFolds(): (Vector[Double], Vector[Json]) = synchronized { val (v, f, _) = assembleFull(); (v, f) }

  /** As assembleWithFolds, with the source whose value landed in each cell. */
  private def assembleFull(): (Vector[Double], Vector[Json], Array[(String, SourceConfig)]) = synchronized {
    val out    = persistentVector.clone()
    retiredSourceCells.foreach { cell =>
      if (cell >= 0 && cell < out.length && !osreFold.contains(cell)) out(cell) = 0.0
    }
    val outLen = out.length
    // Which cells a source wrote this instant: only those are folded with the
    // OSRE term; a cell only the OSRE holds keeps its value. `writer` is the
    // source whose value landed -- the last writer in composition order.
    val sourceWrote = new Array[Boolean](outLen)
    val writer      = new Array[(String, SourceConfig)](outLen)
    // Canonical order, not Map order. Two machines may declare the same input
    // region — AGX032 and AGX054 both map [228:232] — and a source owns its
    // region, so where regions overlap the last writer wins. Iterating `sources`
    // directly made that winner depend on Map iteration order, which is
    // unspecified; C++ walked a std::map keyed by source id and LSP used
    // maphash, so the three runtimes assembled different input vectors from
    // identical corpora (RealityEngine_CI corpus parity sweep, 2026-08-19).
    //
    // Sorted by (name, id) — the order already used for the listing endpoints,
    // and derived from corpus-declared names rather than runtime-minted ids.
    //
    // Preceded by a tier: the seed first, live inputs last. Interned test
    // sources are ISRESeed(n), the base every live input folds over — the
    // direction of the OSRE->ISRE fold — so where a machine's seed and a live
    // source share a lane the live source wins, always (owner decision,
    // 2026-10-02, RealityEngine_CPP#146). Within each tier the canonical
    // (name, id) order is unchanged, so the runtimes still compose identically.
    //
    // Within a tier the incumbent writer keeps the cell (ARBITER_CONTRACT.md
    // §4.4b, owner decision 2026-10-02): two sources on one cell in one
    // transition violates the single transition time constraint, and the
    // source activated earliest wins; equal instants — every seed interned at
    // boot — fall back to canonical (name, id), first winning. Assembly is
    // last-writer-wins, so compositionOrder writes each tier newest first in
    // descending (name, id) and the incumbent lands last.
    for ((id, src) <- compositionOrder) {
      val values = getSourceValues(id, src)
      val Region(offset, length) = src.region
      // Growth on addSource and on RE sync should make this unreachable; if a
      // region still does not fit, name the machine that lost its input rather
      // than dropping it silently.  Silence is how the same defect stayed
      // invisible in the other runtimes.
      if (offset < 0 || offset + length > outLen) {
        // machineId lives on TestSourceConfig, not on the SourceConfig trait.
        val machineId = src match {
          case t: TestSourceConfig => t.machineId
          case _                   => ""
        }
        System.err.println(
          s"[PerceptionEngine] source '${src.name}' region [$offset,${offset + length}) " +
            s"exceeds perceptionDimension $outLen — region not written " +
            s"(machineId=$machineId, sourceId=$id)"
        )
      }
      if (offset < outLen) {
        var i = 0
        while (i < length && i < values.length && offset + i < outLen) {
          if (offset + i >= 0) {
            out(offset + i) = math.max(0.0, math.min(1.0, values(i)))
            sourceWrote(offset + i) = true
            writer(offset + i) = (id, src)
          }
          i += 1
        }
      }
    }
    // A source on an OSRE cell is folded with the OSRE value rather than
    // replacing it: by the cell's declared arbitration rule where the registry
    // declares one -- PRECEDENCE takes the higher-ranked provider's value whole,
    // so a deterministic machine beats a generated source at any value
    // (criterion 5a) -- and otherwise by the writing machine's operator
    // (ARBITER_CONTRACT.md §4.4b, amended 2026-10-04, RealityEngine_CI#525).
    // A don't-care the RE committed (SURFACE_SPEC 1.6.3) never reaches the
    // ISRE: a cell no source wrote presents 0 (1.6.2).
    var c = 0
    while (c < outLen) {
      if (out(c) == -1.0 && !sourceWrote(c)) out(c) = 0.0
      c += 1
    }
    val folds = Vector.newBuilder[Json]
    // A don't-care OSRE cell abstains: the source's value stands (1.6.3).
    for ((cell, (machine, transformation)) <- osreFold.toVector.sortBy(_._1)
         if cell >= 0 && cell < outLen && sourceWrote(cell) && persistentVector(cell) != -1.0) {
      val s = out(cell)
      val o = persistentVector(cell)
      val (id, src) = writer(cell)
      val ref = sourceRef(id, src)
      val origin = src match { case x: SensorSourceConfig => x.origin; case _ => None }
      val provider = FoldArbitration.sourceProvider(origin, ref.kind)
      val entry = FoldArbitration.entryFor(cell)
      // The declared rule applies only to a provider the cell names. An unnamed
      // provider keeps T_M and is flagged for review: it is either ranked
      // explicitly or placed in the unnamed-provider trustability ranking,
      // never overridden by default (owner decision 2026-10-04, CI#525).
      val named = entry.exists(_.providerRanks.contains(provider))
      val ranks = entry.filter(e => e.rule == "PRECEDENCE" && named).map(e =>
        (FoldArbitration.rank("machine", e), FoldArbitration.rank(provider, e)))
      val byRule = ranks.exists { case (m, p) => m != p }
      val osreWins = ranks.exists { case (m, p) => m > p }
      val resolved = if (byRule) (if (osreWins) o else s) else OsreFold(transformation, s, o)
      out(cell) = math.max(0.0, math.min(1.0, resolved))
      val kept =
        if (byRule) (if (osreWins) "osre" else "source")
        else if (resolved == o && resolved == s) "both"
        else if (resolved == o) "osre"
        else if (resolved == s) "source"
        else "combined"
      val how =
        if (byRule) List("resolution" -> Json.fromString("declared-rule"), "rule" -> Json.fromString(entry.get.rule))
        else List("resolution" -> Json.fromString("osre-fold"), "operator" -> Json.fromString(transformation)) ++
          entry.map(e => "declaredRule" -> Json.fromString(e.rule)).toList ++
          entry.filter(_ => !named).map(_ => "review" -> Json.fromString("provider-unranked")).toList
      folds += Json.fromFields(List("cell" -> Json.fromInt(cell)) ++ how ++ List(
        "osre" -> Json.obj("machine" -> Json.fromString(machine), "provider" -> Json.fromString("machine"),
                           "value" -> Json.fromDoubleOrNull(o)),
        "source" -> Json.obj("id" -> Json.fromString(id), "name" -> Json.fromString(ref.name),
                             "kind" -> Json.fromString(ref.kind), "provider" -> Json.fromString(provider),
                             "value" -> Json.fromDoubleOrNull(s)),
        "resolved" -> Json.fromDoubleOrNull(resolved),
        "kept" -> Json.fromString(kept)))
    }
    (out.toVector, folds.result(), writer)
  }

  /** Each input cell's winner, as RealityEngine_CPP PerceptionEngine::composition:
    * a source wins the cells it wrote unless the fold kept OSRE; OSRE cells no
    * source wrote are the feedback term. */
  private def compositionOf(writer: Array[(String, SourceConfig)], folds: Vector[Json]) = {
    import com.realityengine.perception.isre.Isre.Winner
    val keptOsre = folds.filter(_.hcursor.get[String]("kept").contains("osre"))
      .flatMap(_.hcursor.get[Int]("cell").toOption).toSet
    val out = Vector.newBuilder[Winner]
    var cell = 0
    while (cell < writer.length) {
      val w = writer(cell)
      val osre = osreFold.contains(cell)
      if (w != null && !(osre && keptOsre(cell))) {
        val (id, src) = w
        val origin = src match { case x: SensorSourceConfig => x.origin.getOrElse(""); case _ => "" }
        out += Winner(cell, feedback = false, id, sourceRef(id, src).kind, origin, causedByOf.getOrElse(id, Json.Null))
      } else if (w != null || osre) out += Winner(cell, feedback = true)
      cell += 1
    }
    out.result()
  }

  /** Sync the persistent base vector from the RE post-merge state.  RE may
    * return a vector larger than our current dimension if it has grown to fit
    * machines whose perceptualMapping extends past our initial allocation;
    * we grow to match so the next assembleVector covers the same range. */
  def clearCloneBlock(offset: Int): Unit = synchronized {
    (offset until offset+64).foreach { i => if(i<persistentVector.length)persistentVector(i)=0d }
    osreFold = osreFold.filterNot {case (i,_)=>i>=offset && i<offset+64}
  }

  /** A reply's vector and ownership describe one committed RE step. */
  def publishReply(ps: Vector[Double], cells: Map[Int, (String, String)]): Unit = synchronized {
    updateFromPerceptualSpace(ps)
    osreFold = cells
  }

  def updateFromPerceptualSpace(ps: Vector[Double]): Unit = synchronized {
    if (ps.length > _vectorDimension) ensureCapacity(ps.length)
    var i = 0
    val n = _vectorDimension
    while (i < n) {
      persistentVector(i) = if (i < ps.length) ps(i) else 0.0
      i += 1
    }
  }

  // ── Advance (call after each push) ────────────────────────────────────────

  def advance(): Unit = synchronized {
    globalStep += 1
    for ((id, src) <- sources if src.active) {
      src match {
        case t: TestSourceConfig =>
          val current = testStep.getOrElse(id, 0)
          val next    = current + 1
          if (next >= t.inputs.length) {
            if (t.loop) {
              testStep = testStep + (id -> 0)
            } else {
              store(id, t.copy(active = false))
              testStep = testStep + (id -> 0)
            }
          } else {
            testStep = testStep + (id -> next)
          }

        case s: SimulatedSourceConfig if s.pattern == SimPattern.RandomWalk =>
          val prev = walkState.getOrElse(id, Vector.fill(s.region.length)(s.dcOffset))
          val next = prev.map { v =>
            val delta = (Random.nextDouble() * 2 - 1) * 0.05
            math.max(0.0, math.min(1.0, v + delta))
          }
          walkState = walkState + (id -> next)

        case _ => // no per-step state for other simulated patterns or sensors
      }
    }
  }

  // ── Progress ──────────────────────────────────────────────────────────────

  def getTestProgress(id: String): Option[TestProgress] = synchronized {
    sources.get(id) collect { case t: TestSourceConfig =>
      TestProgress(testStep.getOrElse(id, 0), t.inputs.length)
    }
  }

  // ── Reset ─────────────────────────────────────────────────────────────────

  /** Clear run state, then **validate** each source's activity against it.
    *
    * Reset is membership-neutral: it rewinds playback cursors, `globalStep`,
    * the persistent vector and (in `resetAndBroadcast`) `lastPush`. It never
    * manufactures sources and never re-derives the set from boot configuration
    * — doing so would drop every integration registered since boot
    * (RealityEngine_CI#163 point 4).
    *
    * What it does own is the `active` flag, and it *recomputes* that flag from
    * the rules for each kind rather than forcing a constant (point 3). All four
    * PE runtimes used to force `active = true` on every test source and leave
    * every other kind exactly as it was, so a sensor whose TTL had expired
    * before the reset was still reported `active: true` after it. The assembled
    * vector was right — an expired sensor already contributes zeros at assembly
    * — but `GET /api/sources` and `GET /api/state` advertised a source that
    * contributes nothing as live, and `active` is byte-compared across
    * runtimes (RealityEngine_CI#166).
    *
    * The rules, identical on all four runtimes:
    *
    *  - **sensor** — active iff holding a value inside its TTL. Same predicate
    *    the assembly path uses to decide what it contributes.
    *  - **test** — active iff its interned sequence is non-empty. A test source
    *    supplies its own values and the reset has rewound it to step 0, so it
    *    has one to give; a source with nothing interned can supply nothing, and
    *    reporting *that* active would be assignment rather than validation.
    *  - **simulated** — active. It generates from `globalStep`, which the reset
    *    has zeroed.
    *
    * Recomputed from the rules alone: the prior flag is not read and not
    * carried forward. An operator-deactivated source is run state, not
    * configuration, so the reset that clears run state clears the pause too.
    *
    * `lastValue` and `lastUpdated` are deliberately left alone — they are the
    * evidence the sensor rule is validated against, so clearing them would
    * destroy the information the validation needs.
    *
    * The clock is read once for the whole pass: two sensors with the same
    * `lastUpdated` and `ttlMs` must not come out differently because the fold
    * crossed a millisecond boundary.
    *
    * Reset and serialization apply the *same* predicate (`validatedActive`) and
    * differ only in what they do with the answer: reset assigns it, because a
    * rewound run is entitled to re-arm what it rewound; serialization intersects
    * it with the stored flag, because a read may take activity away but must not
    * grant it (RealityEngine_CI#175).
    */
  def reset(): Unit = synchronized {
    globalStep = 0L

    // No membership to drop. The store no longer restores sources at boot — it
    // caches their run state until an integration registers them (#58) — so a
    // persisted record nothing claimed was never a member and there is nothing
    // here to remove. Reset stays membership-neutral in the strict sense.

    persistentVector = new Array[Double](_vectorDimension)
    // No push since the reset, so no OSRE term to fold with.
    osreFold = Map.empty
    val now = System.currentTimeMillis()
    for ((id, src) <- sources) {
      // Run state first — the flags below are validated against the state the
      // reset leaves behind, not the one it found.
      src match {
        case _: TestSourceConfig =>
          testStep = testStep + (id -> 0)
        case s: SimulatedSourceConfig if s.pattern == SimPattern.RandomWalk =>
          walkState = walkState + (id -> Vector.fill(s.region.length)(s.dcOffset))
        case _ =>
      }
      val validated = validatedActive(src, now)
      if (validated != src.active) sources = sources + (id -> src.withActive(validated))
    }
    // A reset is a boot for the run: every source starts at instant 0 and the
    // canonical (name, id) tie-break decides contended cells; contention
    // records and counters start over (§4.4b).
    activatedAt          = sources.keys.map(_ -> 0L).toMap
    lastContention       = Vector.empty
    lastFolds            = Vector.empty
    contentionTransition = 0L
    contentionCounters   = Map.empty
  }

  // ── State snapshot ────────────────────────────────────────────────────────

  /** The snapshot `GET /api/state` and every WebSocket state-update serialize.
    *
    * Sources come from `reportedSources`, not `getSources`: `/api/state` embeds
    * the same source objects `/api/sources` lists, and the two must not report a
    * source's activity differently. */
  def getState(lastPush: Json, auto: AutoConfig): EngineState = synchronized {
    EngineState(
      sources         = reportedSources,
      assembledVector = assembleVector(),
      globalStep      = globalStep,
      auto            = auto,
      lastPush        = lastPush,
      matchAlgorithm  = matchAlgorithm,
      perceptionDimension = _vectorDimension,
    )
  }

  // ── STT contention (ARBITER_CONTRACT.md §4.4b) ───────────────────────────

  private def isLive(src: SourceConfig): Boolean = src match {
    case _: TestSourceConfig => false
    case _                   => true
  }

  /** Active sources in the order assembly writes them: seed tier, then live;
    * within a tier newest activation first, then descending (name, id). */
  private def compositionOrder: Seq[(String, SourceConfig)] =
    sources.toSeq.filter(_._2.active).sortWith { case ((ia, a), (ib, b)) =>
      val (la, lb) = (isLive(a), isLive(b))
      if (la != lb) !la
      else {
        val (ta, tb) = (activatedAt.getOrElse(ia, 0L), activatedAt.getOrElse(ib, 0L))
        if (ta != tb) ta > tb
        else if (a.name != b.name) a.name > b.name
        else ia > ib
      }
    }

  private def sourceRef(id: String, src: SourceConfig): SourceRef =
    SourceRef(id, src.name, src match {
      case _: TestSourceConfig      => "test"
      case _: SensorSourceConfig    => "sensor"
      case _: SimulatedSourceConfig => "simulated"
    }, activatedAt.getOrElse(id, 0L))

  /** Cells written by more than one active source, resolved as `assembleVector`
    * resolves them. A pure read: it neither records nor counts. */
  def sourceContention(): Vector[ContendedCell] = synchronized {
    val outLen  = persistentVector.length
    val writers = scala.collection.mutable.TreeMap.empty[Int, Vector[(String, SourceConfig)]]
    for ((id, src) <- compositionOrder) {
      val values = getSourceValues(id, src)
      val Region(offset, length) = src.region
      var i = 0
      while (i < length && i < values.length) {
        val cell = offset + i
        if (cell >= 0 && cell < outLen) writers(cell) = writers.getOrElse(cell, Vector.empty) :+ (id -> src)
        i += 1
      }
    }
    writers.iterator.collect { case (cell, ws) if ws.length > 1 =>
      val (wid, w) = ws.last
      val lost = ws.init.sortBy { case (i, s) => (s.name, i) }
      val sameTier = lost.exists { case (_, l) => isLive(l) == isLive(w) }
      ContendedCell(cell, if (sameTier) "incumbent" else "live-over-seed",
        sourceRef(wid, w), lost.map { case (i, s) => sourceRef(i, s) })
    }.toVector
  }

  /** Record the contention of the assembly a push sends, and count it. Push path only. */
  def recordContention(): Unit = synchronized {
    lastContention       = sourceContention()
    val (_, folds, writer) = assembleFull()
    lastFolds            = folds
    lastComposition      = compositionOf(writer, folds)
    contentionTransition = globalStep
    // A fold counts toward its source's `contended`, and toward `suppressed`
    // when the OSRE side was kept (§4.4b, CI#525).
    def foldSource(f: Json) = f.hcursor.downField("source").get[String]("id").getOrElse("")
    val foldLost  = lastFolds.filter(_.hcursor.get[String]("kept").contains("osre")).map(foldSource).toSet
    val lost      = lastContention.flatMap(_.suppressed.map(_.id)).toSet ++ foldLost
    val contended = lastContention.flatMap(c => c.winner.id +: c.suppressed.map(_.id)).toSet ++ lastFolds.map(foldSource)
    for (id <- contended) {
      val (c, s) = contentionCounters.getOrElse(id, (0L, 0L))
      contentionCounters = contentionCounters + (id -> ((c + 1, if (lost(id)) s + 1 else s)))
    }
  }

  /** GET /api/sources/contention. */
  def contentionJson: Json = synchronized {
    def ref(r: SourceRef): Json = Json.obj(
      "id" -> Json.fromString(r.id), "name" -> Json.fromString(r.name),
      "kind" -> Json.fromString(r.kind), "activatedAt" -> Json.fromLong(r.activatedAt))
    Json.obj(
      "transition" -> Json.fromLong(contentionTransition),
      "cells" -> Json.fromValues(lastContention.map(c => Json.obj(
        "cell" -> Json.fromInt(c.cell), "resolution" -> Json.fromString(c.resolution),
        "winner" -> ref(c.winner), "suppressed" -> Json.fromValues(c.suppressed.map(ref))))),
      "folds" -> Json.fromValues(lastFolds),
      "counters" -> Json.fromValues(getSources.flatMap { s =>
        contentionCounters.get(s.id).map { case (c, l) =>
          Json.obj("id" -> Json.fromString(s.id), "name" -> Json.fromString(s.name),
            "contended" -> Json.fromLong(c), "suppressed" -> Json.fromLong(l))
        }
      })
    )
  }

  /** Every write to `sources` goes through here so the activation instant is
    * kept: a source that was active and stays active keeps its claim; any
    * other write stamps the current transition (§4.4b). */
  private def store(id: String, next: SourceConfig): Unit = {
    val continuing = sources.get(id).exists(_.active) && next.active
    if (!continuing) activatedAt = activatedAt + (id -> globalStep)
    sources = sources + (id -> next)
  }

  // ── Private helpers ───────────────────────────────────────────────────────

  private def applyId(src: SourceConfig, id: String): SourceConfig = src match {
    case s: TestSourceConfig      => s.copy(id = id)
    case s: SimulatedSourceConfig => s.copy(id = id)
    case s: SensorSourceConfig    => s.copy(id = id)
  }

  private def initRuntimeState(id: String, src: SourceConfig): Unit = src match {
    case _: TestSourceConfig =>
      testStep = testStep + (id -> 0)
    case s: SimulatedSourceConfig if s.pattern == SimPattern.RandomWalk =>
      walkState = walkState + (id -> Vector.fill(s.region.length)(s.dcOffset))
    case _ =>
  }

  /** Whether a source is holding a value it can still supply.
    *
    * The one definition of sensor freshness in this engine. The assembly path
    * decides what a sensor contributes with it, and `reset`/`restoreSource`
    * decide whether a sensor's `active` claim is still supported by it, so the
    * reported flag and the contributed values can never disagree about whether
    * a TTL has run out.
    *
    * Test and simulated sources supply their own values — from an interned
    * sequence and from `globalStep` respectively — so nothing about them
    * expires and the answer is unconditionally true.
    *
    * `now` is a parameter rather than a call so a whole validation pass reads
    * the clock once: two sensors with the same `lastUpdated` and `ttlMs` must
    * not come out differently because the fold crossed a millisecond boundary.
    */
  private def holdsLiveValue(src: SourceConfig, now: Long): Boolean = src match {
    case s: SensorSourceConfig => s.lastUpdated.exists(ts => now - ts <= s.ttlMs)
    case _                     => true
  }

  /** Whether a source's state supports calling it active, per kind.
    *
    * The single definition of validated activity in this engine, and the one
    * `reset` assigns from and `reportedSources` intersects with. Identical on
    * all four PE runtimes:
    *
    *  - **sensor** — holds a value inside its TTL (`holdsLiveValue`, the same
    *    predicate the assembly path uses to decide the sensor's contribution,
    *    so the reported flag and the contributed values cannot disagree).
    *  - **test** — its interned sequence is non-empty. A test source supplies
    *    its own values, so with a sequence it has one to give; with nothing
    *    interned it can supply nothing.
    *  - **simulated** — generates from `globalStep`, so always.
    *
    * `now` is a parameter so a whole pass reads the clock once.
    */
  private def validatedActive(src: SourceConfig, now: Long): Boolean = src match {
    case t: TestSourceConfig      => t.inputs.nonEmpty
    case _: SimulatedSourceConfig => true
    case s: SensorSourceConfig    => holdsLiveValue(s, now)
  }

  /** `stored_active AND validated_active` for one source, without touching the
    * stored one — the whole of the reporting rule (RealityEngine_CI#175).
    *
    * Returns the source itself when the two agree, so the common case allocates
    * nothing and a serialization pass over an unchanged set is identity. */
  private def reportedView(src: SourceConfig, now: Long): SourceConfig = {
    val reported = src.active && validatedActive(src, now)
    if (reported == src.active) src else src.withActive(reported)
  }

  /** Whether a restored source's cached `active` flag is supported by cached
    * evidence — a different question from `holdsLiveValue`, and it has to be.
    *
    * `holdsLiveValue` asks "can this source supply a value *now*", which a test
    * or simulated source always can: it carries its own sequence or generates
    * from `globalStep`. That is the right question for the assembly path and
    * for reset, both of which run inside a live run.
    *
    * Restore asks something narrower: does this activity claim trace back to
    * anything? Activity is earned by an ingress event, and after a restart the
    * only evidence any such event happened is the cached value the store kept
    * for it. A sensor holding a live value carries that evidence, and that is
    * the case worth restoring — an integration whose dispatch was in flight
    * when the process ended needs its source to still be live for the retry to
    * resume against.
    *
    * Nothing else carries it. A restored test or simulated source has no cached
    * value at all, so an `active` flag on one is a claim with nothing behind
    * it — which is exactly what put 808 armed test sources into a freshly
    * booted scala-1 while C++ held 1 and LSP held 0, and made this runtime
    * perceive stimulus the others never saw (#54).
    *
    * Their owners re-arm them anyway: startup seeding re-declares corpus
    * sources at the activation the boot configuration asks for, and reset
    * validates every test source with a sequence back to active. So this loses
    * nothing that is not immediately re-established by whoever is entitled to
    * establish it.
    */
  private def cachedValueSupportsActivity(src: SourceConfig, now: Long): Boolean = src match {
    case s: SensorSourceConfig => s.lastUpdated.exists(ts => now - ts <= s.ttlMs)
    case _                     => false
  }

  private def getSourceValues(id: String, src: SourceConfig): Vector[Double] = src match {
    case t: TestSourceConfig =>
      val step = testStep.getOrElse(id, 0)
      t.inputs.applyOrElse(step, (_: Int) => Vector.fill(t.region.length)(0.0))
    case s: SimulatedSourceConfig =>
      PerceptionEngine.simValues(id, s, globalStep, walkState)
    case s: SensorSourceConfig =>
      if (!holdsLiveValue(s, System.currentTimeMillis())) Vector.fill(s.region.length)(0.0)
      else {
        val padded = Array.fill(s.region.length)(0.0)
        var i = 0
        while (i < s.lastValue.length && i < s.region.length) { padded(i) = s.lastValue(i); i += 1 }
        padded.toVector
      }
  }
}

object PerceptionEngine {

  def simValues(
    id: String,
    src: SimulatedSourceConfig,
    globalStep: Long,
    walkState: Map[String, Vector[Double]],
  ): Vector[Double] = {
    (0 until src.region.length).toVector.map { i =>
      computeSample(id, src.pattern, globalStep + i * 0.1, src.frequency, src.amplitude, src.dcOffset, walkState)
    }
  }

  def computeSample(
    id: String,
    pattern: SimPattern,
    t: Double,
    frequency: Double,
    amplitude: Double,
    dcOffset: Double,
    walkState: Map[String, Vector[Double]],
  ): Double = {
    val period = if (frequency > 0) 1.0 / frequency else 1.0
    val phase  = (t / period) % 1.0

    pattern match {
      case SimPattern.Sine =>
        dcOffset + amplitude * math.sin(2 * math.Pi * phase)

      case SimPattern.Sawtooth =>
        dcOffset + amplitude * (2 * phase - 1)

      case SimPattern.Square =>
        dcOffset + amplitude * (if (phase < 0.5) 1.0 else -1.0)

      case SimPattern.LinearRamp =>
        dcOffset + amplitude * phase

      case SimPattern.Constant =>
        dcOffset

      case SimPattern.RandomWalk =>
        walkState.get(id).flatMap(_.headOption).getOrElse(dcOffset)

      case SimPattern.GaussianNoise =>
        // Box-Muller transform
        val u1 = math.max(Random.nextDouble(), 1e-10)
        val u2 = Random.nextDouble()
        val z  = math.sqrt(-2.0 * math.log(u1)) * math.cos(2 * math.Pi * u2)
        dcOffset + amplitude * z

      case SimPattern.Binary =>
        if (phase < 0.5) 1.0 else 0.0
    }
  }
}

/** A source as an STT contention record names it (ARBITER_CONTRACT.md §4.4b). */
final case class SourceRef(id: String, name: String, kind: String, activatedAt: Long)

/** One contended cell from the most recent push assembly. */
final case class ContendedCell(cell: Int, resolution: String, winner: SourceRef, suppressed: Vector[SourceRef])
