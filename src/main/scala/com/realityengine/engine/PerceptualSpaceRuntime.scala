package com.realityengine.engine

import com.realityengine.models._
import io.circe.Json

/**
 * PerceptualSpaceRuntime — runs Reality Event flows through interconnected machines.
 *
 * Manages a shared PerceptualSpace and orchestrates the 3-phase
 * snapshot → process → merge loop over all registered machines.
 */
// Compose event-bus subscription: one record per (producerMachineId|producerSequenceId) → subscriber.
private case class ComposeSubscription(subscriberMachineId: String, bitOffset: Int,
                                       producerMachineId: String, producerSequenceId: String)

class PerceptualSpaceRuntime(dimension: Int = sys.env.getOrElse("VECTOR_DIMENSION", "7680").toIntOption.getOrElse(7680)) {
  private val perceptualSpace    = new PerceptualSpace(dimension)
  private var machines:          Map[String, Machine] = Map.empty
  private var history:           List[SimulationStep] = Nil
  // Trajectory histories — see SURFACE_SPEC.md, "Trajectory histories".
  private var isreHistory:       Vector[TrajectoryEntry] = Vector.empty
  private var osreHistory:       Vector[TrajectoryEntry] = Vector.empty
  private val maxTrajectory:     Int                     = 1024
  private var currentStep:       Int                  = 0
  private var immediateStepCount: Int                 = 0
  private var isRunning:         Boolean              = false
  private var config:            Option[SimulationConfig] = None
  private var cachedEdges:       List[Json]           = Nil
  // The machine graph's edges are derived from the machine set and rebuilt on
  // the first read after it changes, never per mutation. Rebuilding on every
  // addMachine made loading n machines cost ~n^3/3 region-pair tests (every
  // ordered pair, once per machine added): 55-60s of the full corpus's
  // 1,552-machine boot was this loop, past start.sh's 45-attempt health window.
  // Guarded by machinesLock, like the machine set it is derived from.
  private var edgesStale:        Boolean              = true
  // Arbitration records for the most recent step. Observability is not optional:
  // the domain bus exists to make dynamic operation visible, and a resolution
  // nobody can see is indistinguishable from no resolution at all.
  private var lastArbitration:   List[Arbiter.ArbitrationRecord] = Nil
  // CES coverage registry — attached at boot in Main.scala to the same
  // instance the engine holds, so /api/perceive and /api/process-universal
  // bump the same counters that /api/metrics emits.
  private var coverageRegistry:  Option[com.realityengine.services.CesCoverageRegistry] = None

  // Compose / meta-CES event bus — mirrors C++ PerceptualSpaceRuntime.
  // Keyed by "producerMachineId|producerSequenceId" → list of subscribers.
  private var eventBusSubscriptions: Map[String, List[ComposeSubscription]] = Map.empty
  private var latchedEventBits:      Set[Int]                               = Set.empty
  // Output cells each machine has presented since the last reset, by
  // (machine id, region offset) (SURFACE_SPEC "Latched and single-shot
  // outputs", 1.6.3).
  private var heldOutputs:           Map[(String, Int), HeldRegion]         = Map.empty

  /** The held output cells, for a snapshot's `heldAfter` (RealityEngine_CI#1108). */
  def heldSnapshot: List[Snapshot.Held] = heldOutputs.toList.collect {
    case ((id, _), h) if machines.contains(id) =>
      Snapshot.Held(h.machineName, h.region,
        h.values.indices.collect { case i if h.latched(i) => (h.region.offset + i, h.values(i)) }.toVector)
  }

  /** Installs `held` for the machines named in `names`. */
  def restoreHeld(names: Set[String], held: List[Snapshot.Held]): Unit = {
    val byName = machines.values.map(m => m.name -> m).toMap
    for (h <- held if names.contains(h.machine) && h.region.length > 0; m <- byName.get(h.machine)) {
      val values = Array.fill(h.region.length)(-1.0)
      val latched = Array.fill(h.region.length)(false)
      for ((c, v) <- h.latched; i = c - h.region.offset if i >= 0 && i < h.region.length) {
        values(i) = v; latched(i) = true
      }
      heldOutputs += (m.id, h.region.offset) -> HeldRegion(h.machine, m.outputMergeTransformation, h.region,
        values.toVector, latched.toVector)
    }
  }

  // Domain fail-safe vector (s_safe, GOV-R25; SURFACE_SPEC.md
  // GET|PUT /api/engine/failsafe, POST /api/engine/failsafe/activate|release).
  private var failSafeVector:          Map[Int, Double] = Map.empty
  private var failSafeTriggerCells:    Vector[Int]      = Vector.empty
  private var failSafeActive:          Boolean          = false
  private var failSafeReason:          Option[String]   = None
  private var failSafeActivatedAtStep: Option[Int]      = None

  private def failSafeConfigured: Boolean = failSafeVector.nonEmpty
  private def failSafeMaxCell: Int =
    if (failSafeVector.isEmpty) 0 else failSafeVector.keys.max + 1

  private def resetFailSafeActive(): Unit = {
    failSafeActive = false
    failSafeReason = None
    failSafeActivatedAtStep = None
  }

  private def failSafeJsonLocked(): Json = {
    val vecFields = failSafeVector.toSeq.sortBy(_._1).map { case (c, v) =>
      c.toString -> Json.fromDoubleOrNull(v)
    }
    val configured = failSafeConfigured
    Json.obj(
      "configured"                   -> Json.fromBoolean(configured),
      "active"                       -> Json.fromBoolean(failSafeActive),
      "reason"                       -> (if (failSafeActive) failSafeReason.fold(Json.Null)(Json.fromString) else Json.Null),
      "triggerCells"                 -> Json.fromValues(failSafeTriggerCells.map(Json.fromInt)),
      "failSafeVector"               -> Json.obj(vecFields: _*),
      "activatedAtStep"              -> (if (failSafeActive) failSafeActivatedAtStep.fold(Json.Null)(Json.fromInt) else Json.Null),
      "engineFailSafeVectorAsserted" -> Json.fromBoolean(failSafeActive && configured)
    )
  }

  def getFailSafeJson(): Json = stepLock.synchronized { failSafeJsonLocked() }

  def setFailSafe(body: Json): Either[(Int, String), Json] = {
    val obj = body.asObject match {
      case Some(o) => o
      case None    => return Left(400 -> "JSON object required")
    }
    val vecObj = obj("failSafeVector").flatMap(_.asObject) match {
      case Some(v) => v
      case None    => return Left(400 -> "failSafeVector object is required")
    }
    val parsedVec = scala.collection.mutable.Map.empty[Int, Double]
    for ((k, v) <- vecObj.toIterable) {
      if (k.isEmpty || !k.forall(ch => ch >= '0' && ch <= '9')) {
        return Left(400 -> s"invalid cell index $k")
      }
      val cell = try {
        val n = k.toLong
        if (n < 0 || n > Int.MaxValue) return Left(400 -> s"invalid cell index $k")
        n.toInt
      } catch {
        case _: NumberFormatException => return Left(400 -> s"invalid cell index $k")
      }
      val num = v.asNumber.map(_.toDouble) match {
        case Some(d) if !d.isNaN && !d.isInfinite => d
        case _ => return Left(400 -> s"failSafeVector[$k] must be a finite number")
      }
      parsedVec(cell) = num
    }
    val triggerSet = scala.collection.mutable.SortedSet.empty[Int]
    obj("triggerCells").foreach { rawTrig =>
      if (!rawTrig.isNull) {
        val arr = rawTrig.asArray match {
          case Some(a) => a
          case None    => return Left(400 -> "triggerCells must be an array of non-negative integers")
        }
        for (item <- arr) {
          val okInt = item.asNumber.flatMap(_.toLong).filter(n => n >= 0 && n <= Int.MaxValue) match {
            case Some(n) => n.toInt
            case None    => return Left(400 -> "triggerCells entries must be non-negative integers")
          }
          triggerSet += okInt
        }
      }
    }
    stepLock.synchronized {
      failSafeVector = parsedVec.toMap
      failSafeTriggerCells = triggerSet.toVector
      if (!failSafeConfigured) {
        resetFailSafeActive()
      } else {
        val need = failSafeMaxCell
        if (need > perceptualSpace.getPerceptualVector.length) {
          perceptualSpace.growTo(need)
        }
      }
      Right(failSafeJsonLocked())
    }
  }

  def activateFailSafe(reasonOpt: Option[String]): Either[(Int, String), Json] = stepLock.synchronized {
    if (!failSafeConfigured) {
      Left(409 -> "failSafeVector is not configured")
    } else {
      failSafeActive = true
      failSafeReason = Some(reasonOpt.filter(_.nonEmpty).getOrElse("manual"))
      failSafeActivatedAtStep = Some(immediateStepCount)
      val need = failSafeMaxCell
      if (need > perceptualSpace.getPerceptualVector.length) {
        perceptualSpace.growTo(need)
      }
      failSafeVector.toSeq.sortBy(_._1).foreach { case (c, v) =>
        perceptualSpace.updateRegion(c, Vector(v))
      }
      Right(failSafeJsonLocked())
    }
  }

  def releaseFailSafe(): Json = stepLock.synchronized {
    resetFailSafeActive()
    failSafeJsonLocked()
  }

  private def applyFailSafeOnCommit(stepNum: Int, cells: List[TrajectoryCell]): List[TrajectoryCell] = {
    if (!failSafeConfigured) return cells
    val osreMap = scala.collection.mutable.Map.empty[Int, Double]
    cells.foreach(c => osreMap(c.index) = c.value)
    if (!failSafeActive && failSafeTriggerCells.nonEmpty) {
      failSafeTriggerCells.find(tc => osreMap.getOrElse(tc, 0.0) > 0.0).foreach { tc =>
        failSafeActive = true
        failSafeReason = Some(s"trigger-cell:$tc")
        failSafeActivatedAtStep = Some(stepNum)
      }
    }
    if (!failSafeActive) return cells
    val need = failSafeMaxCell
    if (need > perceptualSpace.getPerceptualVector.length) {
      perceptualSpace.growTo(need)
    }
    failSafeVector.toSeq.sortBy(_._1).foreach { case (c, v) =>
      perceptualSpace.updateRegion(c, Vector(v))
      if (v != 0.0) osreMap(c) = v else osreMap.remove(c)
    }
    osreMap.collect { case (c, v) if v != 0.0 => TrajectoryCell(c, v) }.toList.sortBy(_.index)
  }

  private def composeKey(machineId: String, seqId: String): String = s"$machineId|$seqId"

  def eventBusSubscriptionCount: Int = eventBusSubscriptions.values.map(_.size).sum

  private def registerComposeSubscriptions(machine: Machine): Unit = {
    machine.metadata.get("compose").foreach { composeJson =>
      composeJson.hcursor.downField("subscriptions").as[Vector[io.circe.Json]]
        .getOrElse(Vector.empty)
        .foreach { sub =>
          val c = sub.hcursor
          for {
            pmId  <- c.get[String]("producerMachineId").toOption if pmId.nonEmpty
            psId  <- c.get[String]("producerSequenceId").toOption if psId.nonEmpty
            bit   <- c.get[Int]("bitOffset").toOption if bit >= 0
          } {
            val key  = composeKey(pmId, psId)
            val sub  = ComposeSubscription(machine.id, bit, pmId, psId)
            eventBusSubscriptions = eventBusSubscriptions +
              (key -> (sub :: eventBusSubscriptions.getOrElse(key, Nil)))
            perceptualSpace.growTo(bit + 1)
          }
        }
    }
  }

  private def unregisterComposeSubscriptions(machineId: String): Unit = {
    eventBusSubscriptions = eventBusSubscriptions.flatMap { case (key, subs) =>
      val remaining = subs.filterNot(_.subscriberMachineId == machineId)
      if (remaining.isEmpty) None else Some(key -> remaining)
    }
  }

  // Returns the writes it performed. They used to be applied and discarded, so
  // the step could not carry `eventBus` — a key SURFACE_SPEC.md requires of
  // every runtime and which C++ and LSP both emitted.
  private def applyEventBus(firedSequences: Seq[(String, String)]): List[EventBusWrite] = {
    if (eventBusSubscriptions.isEmpty || firedSequences.isEmpty) return Nil
    val seen    = scala.collection.mutable.Set.empty[String]
    val writes  = List.newBuilder[EventBusWrite]
    for ((machineId, seqId) <- firedSequences) {
      val key = composeKey(machineId, seqId)
      eventBusSubscriptions.getOrElse(key, Nil).foreach { sub =>
        val dedup = s"${sub.subscriberMachineId}|${sub.bitOffset}|$machineId|$seqId"
        if (seen.add(dedup)) {
          perceptualSpace.growTo(sub.bitOffset + 1)
          perceptualSpace.updateRegion(sub.bitOffset, Vector(1.0))
          latchedEventBits = latchedEventBits + sub.bitOffset
          writes += EventBusWrite(machineId, seqId, sub.subscriberMachineId, sub.bitOffset, 1.0)
        }
      }
    }
    writes.result()
  }

  private def applyLatchedEventBits(): Unit =
    latchedEventBits.foreach { bit =>
      perceptualSpace.growTo(bit + 1)
      perceptualSpace.updateRegion(bit, Vector(1.0))
    }

  // ── Configuration ─────────────────────────────────────────────────────────

  def setCoverageRegistry(reg: com.realityengine.services.CesCoverageRegistry): Unit =
    { coverageRegistry = Some(reg) }

  // Machines are added and removed from Akka HTTP's request threads, several
  // at once when a caller loads in parallel (Manager's Load Machines posts 8
  // at a time). `machines` is an immutable Map in a var, so an unserialized
  // `machines = machines + (...)` lost a concurrent update: the engine's own
  // TrieMap held the machine while this runtime, the simulation and the
  // machine graph did not (found by the release install, 2026-10-18).
  // Every mutation of the machine set, and of what is derived from it, runs
  // under this lock; readers see a consistent immutable snapshot.
  private val machinesLock = new Object

  def addMachine(machine: Machine): Unit = machinesLock.synchronized {
    require(machine.perceptualMapping.isDefined,
      s"Machine ${machine.name} does not have a perceptual mapping")
    perceptualSpace.growTo(requiredFor(machine))
    unregisterComposeSubscriptions(machine.id)
    machines = machines + (machine.id -> machine)
    registerComposeSubscriptions(machine)
    edgesStale = true
  }

  def removeMachine(machineId: String): Unit = {
    // Its open K-lines close `interrupted` (machine-removed) first (#603).
    stepLock.synchronized {
      machines.get(machineId).foreach { m =>
        try klines.onMachineRemoved(m.name) catch { case e: Throwable => klineFailed(e) }
      }
    }
    removeMachineFromRegistry(machineId)
  }
  private def removeMachineFromRegistry(machineId: String): Unit = machinesLock.synchronized {
    unregisterComposeSubscriptions(machineId)
    machines = machines - machineId
    edgesStale = true
  }

  /** The machine graph's edges for the machine set as it stands: rebuilt once
    * after any change, from the same snapshot under the same lock, so the
    * result is exactly what a per-mutation rebuild would have left cached. */
  private def currentEdges: List[Json] = machinesLock.synchronized {
    if (edgesStale) { rebuildEdgeCache(); edgesStale = false }
    cachedEdges
  }

  private def rebuildEdgeCache(): Unit = {
    val machineList = Machine.inCanonicalOrder(machines.values)
    cachedEdges = for {
      sourceM <- machineList if sourceM.perceptualMapping.isDefined
      targetM <- machineList if targetM.id != sourceM.id && targetM.perceptualMapping.isDefined
      srcOut   = sourceM.perceptualMapping.get.output
      tgtIn    = targetM.perceptualMapping.get.input
      srcEnd   = srcOut.offset + srcOut.length
      tgtEnd   = tgtIn.offset + tgtIn.length
      if !(srcEnd <= tgtIn.offset || srcOut.offset >= tgtEnd)
    } yield Json.obj(
      "source"       -> Json.fromString(sourceM.id),
      "target"       -> Json.fromString(targetM.id),
      "sourceRegion" -> Json.obj("offset" -> Json.fromInt(srcOut.offset), "length" -> Json.fromInt(srcOut.length)),
      "targetRegion" -> Json.obj("offset" -> Json.fromInt(tgtIn.offset),  "length" -> Json.fromInt(tgtIn.length)),
      "overlap"      -> Json.fromBoolean(true)
    )
  }
  /** Canonical order — see Machine.canonicalOrder. */
  def getMachines: List[Machine]             = Machine.inCanonicalOrder(machines.values)
  def getPerceptualSpace: PerceptualSpace    = perceptualSpace

  /** The furthest cell any resident machine declares, over input AND output.
    *
    * `/api/runtime/vector-space` computed this inline from input mappings only —
    * `m.input.offset + m.input.length` — so it under-reported for every machine
    * whose output region sits beyond its input, which is much of the corpus.
    * That was cosmetic while nothing consumed it. It is load-bearing now: it is
    * the floor `widenTo` refuses below, and an under-reported requirement would
    * let a caller shrink the space below a machine's output region — the one
    * outcome the floor exists to prevent (RealityEngine_CI#364, #425).
    */
  def requiredDimension: Int =
    machines.values.flatMap(_.perceptualMapping).foldLeft(0) { (acc, m) =>
      math.max(acc, math.max(m.input.offset + m.input.length,
                             m.output.offset + m.output.length))
    }

  /** Widen the perceptual space, refusing anything that would not widen it.
    *
    * The space is read-only downward (SURFACE_SPEC, "PUT /api/config/dimension
    * is read-only downward"). The floor is `max(requiredDimension, current
    * width)`: a request below what the resident corpus needs, and equally one
    * below the width already held, are both refused without mutating.
    *
    * Returns false rather than clamping. Applying the floor instead of the
    * requested value would make the response disagree with the request while
    * reporting success, and answering 200 for a write that did not take effect
    * is exactly what this route did before — it echoed the caller's own
    * parameter and assigned nothing at all (RealityEngine_CI#425).
    */
  def widenTo(requested: Int): Boolean = {
    val current = perceptualSpace.getPerceptualVector.length
    if (requested < requiredDimension || requested < current) false
    else { perceptualSpace.growTo(requested); true }
  }

  // ── The step completion point (RealityEngine_CI#375) ─────────────────────
  //
  // One monitor, stepLock, guards every step, every reset and every read of the
  // trajectory histories, so a step and its pair are committed together and a
  // reader never sees half of one. When a step's (ISRE, OSRE) pair is committed
  // -- after every composer has joined and OSRE has resolved -- completedStep
  // takes its number and every waiter is woken (notifyAll). awaitStepPair waits
  // on the same monitor, which releases it while waiting so the step can run.
  // Steps are numbered from 0; -1 means none has completed.
  private val stepLock      = new Object
  private var completedStep = -1L

  // ── The instance clock and arbitration retention (RealityEngine_CI#296) ──
  //
  // The clock is {instance, lamport, step}: `lamport` ticks once per committed
  // step and never resets; the step count does. Main boots it from
  // INSTANCE_UUID before the corpus loads; a runtime built without one (tests)
  // runs a minted clock. Ticked under stepLock.
  @volatile private var clock: InstanceClock = InstanceClock.minted()
  def useInstanceClock(booted: InstanceClock): Unit = stepLock.synchronized {
    clock = booted
    lastCommit = (booted.lamport, booted.commit)
    klines = KlineTracker.forEngine(booted.instance, () => clock.send())
  }

  // ── K-lines (RealityEngine_CI#603) ─────────────────────────────────────────
  // Captured at the step completion point, beside arbitration retention.
  // Capture is RE_KLINE_CAPTURE=1 until the three voters serve K-lines; its
  // controls are not on /api/engine/config, which is compared. Guarded by
  // stepLock.
  @volatile private var klines: KlineTracker = new KlineTracker(clock.instance, new KlineStore(None), () => clock.send())
  private var fingerprintFor: Map[String, Machine] = null
  private var corpusFingerprint = ""
  private def refreshCorpusFacts(): Unit = if (!(fingerprintFor eq machines)) {
    val now = machines
    corpusFingerprint = Kline.corpusFingerprint(now.values.toSeq.map(m =>
      m.name -> (if (m.declared.isObject) m.declared else io.circe.Json.obj("name" -> io.circe.Json.fromString(m.name)))))
    klines.longestPath = KlineTracker.longestPath(now.values)
    fingerprintFor = now
  }
  private def captureKlines(step: Long, commit: Long, sim: SimulationStep, isre: TrajectoryEntry, osre: TrajectoryEntry): Unit = {
    // The step reports its corpus whatever capture says (#972), and the
    // re-deployments swapped in before it.
    try refreshCorpusFacts() catch { case e: Throwable => klineFailed(e) }
    redeployedAt = (step, pendingRedeployed.sortBy(_.hcursor.get[String]("machine").getOrElse(""))(Ordering.fromLessThan(Kline.bytesLess)))
    pendingRedeployed = Vector.empty
    if (klines.capture) {
      try {
        klines.onStep(step, commit, sim, machines.values, isre, osre, corpusFingerprint, heldSnapshot)
      } catch { case e: Throwable => klineFailed(e) }
    }
  }

  /** What step `step` reports beside its clock (SURFACE_SPEC 1.3.0, #972): the
    * corpus fingerprint, whether capture is on, and the step's K-line delta. */
  def stepFacts(step: Long): (String, Boolean, Option[KlineTracker#StepDelta]) = stepLock.synchronized {
    val t = klines
    (corpusFingerprint, t.capture, if (t.capture) t.deltaFor(step) else None)
  }
  def runningMachine(id: String): Option[Machine] = machines.get(id)
  def redeployedFor(step: Long): Vector[Json] = stepLock.synchronized {
    if (redeployedAt._1 == step) redeployedAt._2 else Vector.empty
  }
  private def klineFailed(e: Throwable): Unit = {
    System.err.println(s"K-line capture stopped: $e")
    klines.capture = false
  }
  /** Replaces the tracker (tests; a store and capture set by the caller). */
  def useKlineTracker(t: KlineTracker): Unit = stepLock.synchronized { klines = t; fingerprintFor = null }
  // The controls (SURFACE_SPEC "Controls"): off leaves the store untouched;
  // on starts afresh, closing what the checkpoint holds.
  def klineCapture: Boolean = stepLock.synchronized(klines.capture)
  def setKlineCapture(on: Boolean): Unit = stepLock.synchronized {
    if (on && !klines.capture) {
      // Mid-drive: the paths in flight open `entry` K-lines.
      try { klines.startCapture(); klines.setBaseline(machines.values, heldSnapshot) } catch { case e: Throwable => klineFailed(e) }
    }
    else if (!on) klines.capture = false
  }
  def klineFeedbackHops: Int = stepLock.synchronized(klines.feedbackHops)
  def klineMaxSpan: Int = stepLock.synchronized(klines.maxSpan)
  def setKlineMaxSpan(v: Int): Unit = stepLock.synchronized { klines.maxSpan = v }
  def klineFlowCapture: Boolean = stepLock.synchronized(klines.flowCapture)
  def setKlineFlowCapture(v: Boolean): Unit = stepLock.synchronized { klines.flowCapture = v }
  def klineQuietSteps: Int = stepLock.synchronized(klines.quietSteps)
  def setKlineQuietSteps(v: Int): Unit = stepLock.synchronized { klines.quietSteps = v }
  def setKlineFeedbackHops(v: Int): Unit = stepLock.synchronized { klines.feedbackHops = v }
  def klineStoreMaxBytes: Long = stepLock.synchronized(klines.storeMaxBytes)
  def setKlineStoreMaxBytes(v: Long): Unit = stepLock.synchronized { klines.storeMaxBytes = v; klines.store.refreshWarnings(v) }
  /** The K-line store's budget warnings, for /api/health; never takes the step lock. */
  def klineHealthWarnings: Seq[String] = klines.store.healthWarnings
  // A K-line read starts a pending capture first (its checkpoint recovery), so
  // the store's first reader sees what a restart closed.
  private def klineRead[A](read: => A): A = stepLock.synchronized { klines.beginIfPending(); read }
  def klineOpen: io.circe.Json = klineRead(klines.openJson)
  def klineStats: io.circe.Json = klineRead(klines.stats)
  def klineGet(id: String): Option[io.circe.Json] = klineRead(klines.get(id))
  def klineList(outcome: Option[String], machine: Option[String], sequence: Option[String], since: Long, limit: Int,
                kind: Option[String] = None, openReason: Option[String] = None): io.circe.Json =
    klineRead(klines.list(outcome, machine, sequence, since, limit, kind, openReason))
  def klineExport(outcomes: Set[String], since: Long, machinesSel: Set[String]): String =
    klineRead(klines.exportBundle(outcomes, since, machinesSel))
  /** The participant clock itself: the routes apply the receive and send rules
    * to it on every request (RealityEngine_CI#600). */
  def participantClock: InstanceClock = clock
  // (lamport, commit) of the newest committed step since boot -- the clock as
  // booted before the first -- and of each recent step, so a step's reply
  // reports the clock it committed at even when another push commits right
  // after it. Guarded by stepLock; a reset clears the per-step map.
  private var lastCommit: (Long, Long) = (0L, 0L)
  private var commitClocks = scala.collection.immutable.TreeMap.empty[Long, (Long, Long)]
  /** The clock step `step` committed at, while it is recent. */
  def clockForStep(step: Long): Option[(Long, Long)] = stepLock.synchronized(commitClocks.get(step))

  // Retention keyed by step. Off by default: GET /api/arbitration answers in
  // its legacy shape and nothing is kept per step. On, each committed step's
  // records are kept under its step number, stamped with the Lamport value it
  // committed at, for the window of steps ending at the latest. A map keyed by
  // step rather than a ring of the latest n, so the window's anchor can later
  // move (K-line histories). Guarded by stepLock.
  private var arbitrationRetention = false
  private var arbitrationWindow    = PerceptualSpaceRuntime.ArbitrationWindowDefault
  private var arbitrationSteps     =
    scala.collection.immutable.TreeMap.empty[Long, ((Long, Long), List[Arbiter.ArbitrationRecord])]

  // Step phase timing (SURFACE_SPEC.md, "phaseDetail"): the five universal step
  // phases, each the span between two declared boundaries (B0 step start, B1
  // ISRE captured, B2 every composer joined, B3 OSRE resolved, B4 pair
  // committed, B5 completion published), summed in nanoseconds over the steps
  // measured while phaseDetail is on. stepPhaseActive is decided at B0, so a
  // toggle mid-step cannot split one step's phases. Guarded by stepLock, which
  // every step holds.
  private var phaseDetail     = false
  private val stepPhaseNanos  = new Array[Long](5)
  private var stepDetailSteps = 0L
  private var stepPhaseActive = false
  private var stepPhaseMark   = 0L
  def getPhaseDetail: Boolean = stepLock.synchronized(phaseDetail)
  def setPhaseDetail(on: Boolean): Unit = stepLock.synchronized { phaseDetail = on }
  /** (nanoseconds per universal phase, steps measured). */
  def stepPhaseTimings: (Vector[Long], Long) = stepLock.synchronized((stepPhaseNanos.toVector, stepDetailSteps))
  private def tickStepPhase(phase: Int): Unit =
    if (stepPhaseActive) {
      val now = System.nanoTime()
      stepPhaseNanos(phase) += now - stepPhaseMark
      stepPhaseMark = now
    }

  def getArbitrationRetention: Boolean = stepLock.synchronized(arbitrationRetention)
  def getArbitrationWindow: Int        = stepLock.synchronized(arbitrationWindow)

  /** Turning retention off drops what was kept, so the escape restores the
    * memory profile as well as the shape; turning it on starts with the next
    * committed step. */
  def setArbitrationRetention(on: Boolean): Unit = stepLock.synchronized {
    arbitrationRetention = on
    if (!on) arbitrationSteps = arbitrationSteps.empty
  }

  /** Narrowing takes effect at once, so the next read answers for the new window. */
  def setArbitrationWindow(window: Int): Unit = stepLock.synchronized {
    arbitrationWindow = window
    pruneArbitrationSteps(completedStep)
  }

  private def pruneArbitrationSteps(latest: Long): Unit =
    arbitrationSteps = arbitrationSteps.rangeFrom(latest - arbitrationWindow + 1)

  /** {instance, lamport, commit, step}: the newest committed step's lamport and
    * commit (the clock as booted before the first) and its number (-1 before
    * the first since boot or reset). */
  def clockNow: (String, Long, Long, Long) =
    stepLock.synchronized((clock.instance, lastCommit._1, lastCommit._2, completedStep))

  /** The retained steps in the window ending at the latest, oldest first, each
    * as (step, lamport, records). Fewer than the window when fewer exist. */
  def retainedArbitration: List[(Long, (Long, Long), List[Arbiter.ArbitrationRecord])] = stepLock.synchronized {
    arbitrationSteps.range(math.max(0L, completedStep - arbitrationWindow + 1), completedStep + 1)
      .toList.map { case (step, (clockAt, records)) => (step, clockAt, records) }
  }

  /** One retained step. Left(409) with retention off, Left(404) for a step that
    * has not resolved, Left(410) for one no longer retained. */
  def arbitrationAt(step: Long): Either[Int, ((Long, Long), List[Arbiter.ArbitrationRecord])] = stepLock.synchronized {
    if (!arbitrationRetention) Left(409)
    else if (step > completedStep) Left(404)
    else arbitrationSteps.get(step).toRight(410)
  }

  def instanceUuid: String = clock.instance

  // ── Runtime snapshots (RealityEngine_CI#287; SURFACE_SPEC "Routes") ──────────
  private val snapshotRetention = new Snapshot.Retention
  /** historyLimit: how many steps the snapshot retention and the step history keep
    * (SURFACE_SPEC "historyLimit converges on 250"). The step history was never
    * trimmed, so under autopush it grew until the heap ran out (#222); C++ resizes
    * its history to maxHistory the same way, 0 included. */
  @volatile private var historyLimitValue: Int = 250
  def snapshotLimit: Int = historyLimitValue
  def snapshotLimit_=(limit: Int): Unit = stepLock.synchronized {
    historyLimitValue = math.max(0, limit)
    history = history.take(historyLimitValue)
  }
  /** Newest first, at most historyLimit entries. */
  private def remember(result: SimulationStep): Unit =
    history = (result :: history).take(historyLimitValue)

  def currentCorpusFingerprint: String = stepLock.synchronized { refreshCorpusFacts(); corpusFingerprint }

  def captureSnapshot(scope: Option[Set[String]], scopeGiven: Boolean, from: Option[Long], to: Option[Long],
                      controls: Json, machineControls: Json, overrides: Json,
                      arbitration: Json): Either[(Int, Json), Json] =
    stepLock.synchronized {
      refreshCorpusFacts()
      Snapshot.capture(snapshotRetention, Snapshot.Request(scope, from, to, scopeGiven, corpusFingerprint,
        machines.size, controls, machineControls, overrides, arbitration, machines.values))
    }

  def snapshotNewestStep: Long = stepLock.synchronized(snapshotRetention.newest.getOrElse(-1L))

  /** Re-establish a snapshot's activeAfter; for a corpus scope also the history and
    * the step count. Each scoped machine's events take exactly the listed state;
    * restored events start a fresh predecessor chain (a snapshot carries none). A
    * restore is a reset for K-line capture: open K-lines close interrupted/reset.
    * It commits no step, so lamport does not tick. The step it leaves the engine at. */
  def restoreSnapshot(snap: Json): Long = stepLock.synchronized {
    val kl = snap.hcursor.downField("kline")
    val corpus = kl.get[String]("scope").isRight
    val scope: Set[String] =
      if (corpus) machines.values.map(_.name).toSet else kl.get[List[String]]("scope").getOrElse(Nil).toSet
    val after = kl.downField("activeAfter").as[List[Json]].getOrElse(Nil).map { e =>
      val c = e.hcursor
      Kline.Active(c.get[String]("machine").getOrElse(""), c.get[String]("sequence").getOrElse(""),
        c.get[String]("event").getOrElse(""), c.get[Boolean]("justMatched").getOrElse(false))
    }
    for (m <- machines.values if scope.contains(m.name); s <- m.getAllSequences; ev <- s.getAllVectors) {
      ev.clearActive(); ev.clearWasJustMatched()
    }
    // A restore replaces the held output cells of the machines it restores, as
    // it replaces their active lists: the snapshot's `heldAfter` is
    // re-instantiated (SURFACE_SPEC 1.6.3; RealityEngine_CI#1108).
    val restoredIds = machines.values.filter(m => scope.contains(m.name)).map(_.id).toSet
    heldOutputs = heldOutputs.filterNot { case ((id, _), _) => restoredIds.contains(id) }
    restoreHeld(scope, Snapshot.parseHeld(kl.downField("heldAfter").focus.getOrElse(Json.Null)))
    val byName = machines.values.map(m => m.name -> m).toMap
    for (a <- after if scope.contains(a.machine); m <- byName.get(a.machine); s <- m.getSequence(a.sequence);
         ev <- s.getVector(a.event)) {
      ev.setActive()
      if (a.justMatched) ev.setWasJustMatched()
    }
    // Any restore is a retention boundary (#904): the next step starts from the
    // live list, and until it the restored snapshot is what a capture returns.
    snapshotRetention.restore(Snapshot.allActives(machines.values), kl.focus.getOrElse(Json.Null),
      snap.hcursor.downField("arbitration").focus.getOrElse(Json.Null))
    if (corpus) {
      def entry(j: Json): TrajectoryEntry = {
        val c = j.hcursor
        TrajectoryEntry(c.get[Int]("stepNumber").getOrElse(0), c.get[Int]("length").getOrElse(0),
          c.downField("nonZero").as[List[Json]].getOrElse(Nil).map(x =>
            TrajectoryCell(x.hcursor.get[Int]("index").getOrElse(0), x.hcursor.get[Double]("value").getOrElse(0.0))))
      }
      val pairs = kl.downField("pairs").as[List[Json]].getOrElse(Nil)
      val to = kl.downField("span").get[Long]("to").getOrElse(0L)
      isreHistory = pairs.map(p => entry(p.hcursor.downField("isre").focus.getOrElse(Json.Null))).toVector
      osreHistory = pairs.map(p => entry(p.hcursor.downField("osre").focus.getOrElse(Json.Null))).toVector
      history = Nil
      immediateStepCount = (to + 1).toInt
      lastArbitration = Nil
      arbitrationSteps = arbitrationSteps.empty
      completedStep = to
      stepLock.notifyAll()
    }
    // A restore is a reset for capture; the paths it restored in flight open `entry` K-lines.
    if (klines.capture) { try { klines.onReset(); klines.setBaseline(machines.values, heldSnapshot) } catch { case e: Throwable => klineFailed(e) } }
    if (corpus) completedStep else immediateStepCount - 1L
  }

  /** The (ISRE, OSRE) pair for step `n`, waiting up to `timeoutMs` for it.
    * Left(408) when step `n` has not resolved within the window; Left(410)
    * when it resolved and is no longer retained. */
  def awaitStepPair(n: Long, timeoutMs: Long): Either[Int, (TrajectoryEntry, TrajectoryEntry)] =
    stepLock.synchronized {
      val deadline = System.nanoTime() + timeoutMs * 1000000L
      var remaining = timeoutMs * 1000000L
      while (completedStep < n && remaining > 0) {
        stepLock.wait(math.max(1L, remaining / 1000000L))
        remaining = deadline - System.nanoTime()
      }
      if (completedStep < n) Left(408)
      else {
        val isre = isreHistory.find(_.stepNumber == n)
        val osre = osreHistory.find(_.stepNumber == n)
        (isre, osre) match {
          case (Some(i), Some(o)) => Right((i, o))
          case _                  => Left(410)
        }
      }
    }

  def configure(cfg: SimulationConfig): Unit = stepLock.synchronized {
    config = Some(cfg)
    reset()
  }

  private def requiredFor(machine: Machine): Int = {
    val mapping = machine.perceptualMapping.get
    (Seq(mapping.input.offset + mapping.input.length, mapping.output.offset + mapping.output.length) ++
      machine.buses.values.flatMap { case (in, out) => Seq(in.offset + in.length, out.offset + out.length) }).max
  }

  // ── Re-deployment (SURFACE_SPEC "Re-deployment", RealityEngine_CI#972) ─────
  // Prepared forms by machine id, in arrival order; the swaps the next committed
  // step reports.
  private val preparedLock = new Object
  private var prepared = Map.empty[String, Vector[(String, Machine)]]
  private var pendingRedeployed = Vector.empty[Json]
  private var redeployedAt: (Long, Vector[Json]) = (-2L, Vector.empty)

  def hold(id: String, digest: String, next: Machine): Unit = preparedLock.synchronized {
    val held = prepared.getOrElse(id, Vector.empty)
    if (!held.exists(_._1 == digest)) prepared = prepared + (id -> (held :+ (digest -> next)))
  }
  def preparedDigests(id: String): Vector[String] = preparedLock.synchronized(prepared.getOrElse(id, Vector.empty).map(_._1))

  /** The swap: under stepLock, so it lands between two steps. Each event of the
    * prepared form takes its activity from the live machine by sequence and
    * event id (new ones at rest); the changed CESs' K-lines close; the machine
    * is replaced in one assignment. Left(status, message) when it cannot be. */
  def swap(id: String, digest: String, digestOf: Machine => String): Either[(Int, String), (String, String, String)] =
    stepLock.synchronized {
      val next = preparedLock.synchronized {
        val held = prepared.getOrElse(id, Vector.empty)
        held.find(_._1 == digest).map { found =>
          val rest = held.filterNot(_._1 == digest)
          prepared = if (rest.isEmpty) prepared - id else prepared + (id -> rest)
          found._2
        }
      }
      (next, machines.get(id)) match {
        case (None, _) => Left(409 -> s"no prepared form $digest")
        case (_, None) => Left(409 -> "Machine not running")
        case (Some(n), Some(live)) =>
          def forms(m: Machine): Map[String, String] =
            m.declared.hcursor.downField("sequences").as[Vector[Json]].getOrElse(Vector.empty)
              .map(sj => sj.hcursor.get[String]("id").getOrElse("") -> Kline.jcs(sj)).toMap
          val (liveForms, nextForms) = (forms(live), forms(n))
          val removed = liveForms.keySet -- nextForms.keySet
          val changed = removed ++ nextForms.collect { case (sid, f) if liveForms.get(sid).exists(_ != f) => sid }
          n.getAllSequences.foreach { seq =>
            val old = live.getSequence(seq.id)
            seq.getAllVectors.foreach { ev =>
              old.flatMap(_.getVector(ev.id)) match {
                case Some(o) =>
                  if (o.isActive) ev.setActive(o.provenanceChain.dropRight(1)) else ev.clearActive()
                  if (o.wasJustMatched) ev.setWasJustMatched() else ev.clearWasJustMatched()
                case None =>
                  if (ev.isInitial) ev.setActive() else ev.clearActive()
                  ev.clearWasJustMatched()
              }
            }
          }
          n.outputMergeLocked = live.outputMergeLocked
          n.sourceFile = live.sourceFile
          try klines.onMachineRedeployed(live.name, changed, removed) catch { case e: Throwable => klineFailed(e) }
          machinesLock.synchronized {
            perceptualSpace.growTo(requiredFor(n))
            unregisterComposeSubscriptions(id)
            machines = machines + (id -> n)  // the pointer swap
            registerComposeSubscriptions(n)
            edgesStale = true
          }
          val (from, to) = (digestOf(live), digestOf(n))
          pendingRedeployed :+= Json.obj("machine" -> Json.fromString(n.name), "from" -> Json.fromString(from),
                                         "to" -> Json.fromString(to))
          Right((n.name, from, to))
      }
    }

  def reset(): Unit = stepLock.synchronized {
    // A reset releases every prepared re-deployment (#972).
    preparedLock.synchronized { prepared = Map.empty }
    // Open K-lines close `interrupted` (reset) at the last committed step (#603).
    try klines.onReset() catch { case e: Throwable => klineFailed(e) }
    // Step numbers restart, so the completion point does too (#375).
    completedStep = -1L
    stepLock.notifyAll()
    // Arbitration records belong to a step, and a reset ends every step there
    // was. GET /api/arbitration kept answering with the step before the reset
    // until the next one ran (RealityEngine_CI#296, baseline finding B). The
    // retained steps go too; the clock keeps its value.
    lastArbitration = Nil
    arbitrationSteps = arbitrationSteps.empty
    commitClocks = commitClocks.empty
    snapshotRetention.onReset()
    stop()
    perceptualSpace.reset()
    history = Nil
    isreHistory = Vector.empty
    osreHistory = Vector.empty
    currentStep = 0
    // Reset cleared the histories and left this counting, so the first step of
    // a reset engine was stepNumber 19 while its history held one entry. LSP
    // zeroed its step counter here and this did not, which makes `stepNumber`
    // mean something different per runtime the moment anything resets — and the
    // trajectory histories are compared by it (RealityEngine_CI#148).
    immediateStepCount = 0
    latchedEventBits = Set.empty
    heldOutputs = Map.empty
    resetFailSafeActive()
    machines.values.foreach(_.reset())
  }

  // ── Step execution ────────────────────────────────────────────────────────

  def step(): Option[SimulationStep] = stepLock.synchronized {
    // IllegalArgumentException is the route's 400: an unconfigured step is a
    // caller precondition, not a server fault (RealityEngine_CI#489). It was
    // IllegalStateException, which the handler answers 500.
    val cfg = config.getOrElse(throw new IllegalArgumentException("Simulation not configured. Call configure() first."))
    if (currentStep >= cfg.inputSequence.length)     { stop(); return None }
    if (cfg.maxSteps.exists(currentStep >= _))        { stop(); return None }

    val inputVector = cfg.inputSequence(currentStep)
    perceptualSpace.updateRegion(cfg.inputRegion.offset, inputVector)

    val result = runPhases(currentStep)
    currentStep += 1
    remember(result)
    // A live run ends on the step that finishes the walk -- the end of the
    // sequence or maxSteps (RealityEngine_CI#489; maxSteps was not checked here).
    if (isRunning && (currentStep >= cfg.inputSequence.length || cfg.maxSteps.exists(currentStep >= _))) stop()
    Some(result)
  }

  /**
   * Process a pre-assembled full perceptual vector (used by Perception Engine integration).
   * Does not touch currentStep or the configured input sequence.
   */
  def processImmediate(vector: Vector[Double], matchAlgorithmOverride: Option[ComparatorType] = None): SimulationStep = stepLock.synchronized {
    perceptualSpace.setPerceptualVector(vector)
    val result = runPhases(immediateStepCount, matchAlgorithmOverride)
    immediateStepCount += 1
    remember(result)
    result
  }

  private def runPhases(stepNum: Int, matchOverride: Option[ComparatorType] = None): SimulationStep = {
    stepPhaseActive = phaseDetail                       // B0: the step starts
    if (stepPhaseActive) stepPhaseMark = System.nanoTime()
    val mappedMachines = Machine.inCanonicalOrder(machines.values.filter(_.perceptualMapping.isDefined))

    // Phase 1: snapshot + re-apply latched event bits
    applyLatchedEventBits()

    // ISRE(n) observation point. This is the input space reality event the
    // corpus is about to be presented with: the snapshots below are extracted
    // from exactly this state, so capturing it here — after the latched bits
    // are re-applied and before the first extract — records what the corpus
    // read rather than an approximation of it. The arbitration feedback from
    // step n-1 is already merged in; the gap between this and the seed is what
    // arbitration did.
    // A -1 the previous commit left is a don't-care output cell, never an
    // input: the ISRE reads it as 0 (SURFACE_SPEC 1.6.2, 1.6.3).
    perceptualSpace.getPerceptualVector.zipWithIndex.foreach { case (v, i) =>
      if (v == -1.0) perceptualSpace.updateRegion(i, Vector(0.0))
    }
    val isre = sparseTrajectory(stepNum, perceptualSpace.getPerceptualVector)
    tickStepPhase(0)                                    // B1: ISRE captured

    val inputSnapshots: Map[String, Vector[Double]] =
      mappedMachines.map(m => m.id -> perceptualSpace.extractMachineInput(m.perceptualMapping.get)).toMap

    // Phase 2: process
    val machineResults    = scala.collection.mutable.Map.empty[String, MachineStepResult]
    // GATHER — contributions, not writes. Nothing touches the perceptual array
    // until the arbiter has resolved every contended cell (ARBITER_CONTRACT.md 2).
    // The contribution carries cesId and the resolved governance because the
    // trigger-rule join (4.3.1) needs them; the previous
    // ListBuffer[(Machine, Vector[Double])] discarded both, which is what made
    // SEVERITY unimplementable. Since the fold moved into the machine's step
    // these are derived from the merge operations rather than built alongside
    // them, so the arbiter now resolves only genuine contention — between
    // machines, and between machines and integrations, which is what SEVERITY
    // was for. Intra-machine cell overlap is the machine's own composition and
    // the arbiter resolving it was the defect.
    val contributions     = scala.collection.mutable.ListBuffer.empty[Arbiter.Contribution]
    val firedSequences    = scala.collection.mutable.ListBuffer.empty[(String, String)]
    val mergeOps          = scala.collection.mutable.ListBuffer.empty[MergeOperation]
    // Per (machine, region), the cells a latched final event wrote (1.6.3).
    val latchedWrites     = scala.collection.mutable.Map.empty[(String, Int), Vector[Boolean]]
    def noteLatched(machine: Machine, offset: Int, sequenceId: String, out: OutputVector): Unit =
      if (machine.outputLatched(sequenceId, out.provenance.lastOption.getOrElse(""))) {
        val key   = (machine.id, offset)
        val cells = latchedWrites.getOrElse(key, Vector.empty).padTo(out.vector.length, false)
        latchedWrites(key) = cells.zipWithIndex.map { case (b, i) => b || (i < out.vector.length && out.vector(i) != -1.0) }
      }

    // Composition, in parallel (RealityEngine_CI#375). Every machine composes its
    // Reality Event from ISRE(n) at once, each as a Future on its own machine;
    // Future.sequence + Await is the join, so nothing below runs until every
    // composer has completed. Only then are the results folded — here, in
    // canonical machine order — and OSRE(n) resolved atomically. This loop used
    // to call processInput machine after machine: canonical, but serial, and
    // with no join for the contract to rest on. The audit is recorded after the
    // join, in the same canonical order, so it does not follow completion order.
    val composed: Map[String, MachineTransitionResult] = {
      import scala.concurrent.{Await, Future}
      import scala.concurrent.duration.Duration
      implicit val ec: scala.concurrent.ExecutionContext = ArbiterParallelism.ec
      Await.result(
        Future.sequence(mappedMachines.map { m =>
          Future(m.id -> m.processInput(inputSnapshots(m.id), matchOverride, audit = false,
            busInputs = m.buses.map { case (b, (in, out)) => b -> perceptualSpace.extractMachineInput(PerceptualMapping(in, out)) }))
        }),
        Duration.Inf
      ).toMap
    }

    tickStepPhase(1)                                    // B2: every composer joined
    for (machine <- mappedMachines) {
      val transition   = composed(machine.id)
      machine.recordSemanticAudit(transition)
      coverageRegistry.foreach(_.record(machine, transition))
      val outputVector = transition.machineOutput.map(_.vector)
      val mapping      = machine.perceptualMapping.get

      // The machine's collection of potential outputs — one entry per completed
      // Reality Event, paired with the CES that completed it.
      //
      // Enumerated in canonical (sequenceId, position-within-sequence) order.
      // `sequenceResults` is a Map keyed by ids generated per runtime, so its
      // iteration order was arbitrary and everything derived from it inherited
      // that: the event-bus write list, the governance tie-break, and the order
      // the collection reaches the fold. The fold is symmetric so it did not
      // care, but the other two do, and "arbitrary but stable" is the shape of
      // defect that reproduces perfectly and reads as correct
      // (RealityEngine_CI#91).
      //
      // Gated on `shouldOutput`, matching C++'s `pendingOutputs`. This runtime
      // folded ungated, so an AND-ruled machine that did not clear its arbiter
      // still reported a `mergedOutputVector` where C++ reported none. All 1328
      // corpus machines are PASSTHROUGH, under which the gate and the emptiness
      // check coincide, so this closes a latent divergence without moving a
      // corpus result.
      // A bus-bound CES presents on its bus's output region, as an entry of its
      // own folded under `or`, whatever the machine's own CESs did
      // (SURFACE_SPEC "Re-deployment", #972).
      val busOf = machine.getAllSequences.flatMap(s => s.bus.map(s.id -> _)).toMap
      busOf.values.toList.distinct.sorted.foreach { b =>
        val outs = transition.sequenceResults.toList.sortBy(_._1)
          .filter { case (seqId, _) => busOf.get(seqId).contains(b) }
          .flatMap { case (seqId, sr) => sr.assertedOutputs.map(seqId -> _) }
        for {
          (_, out) <- machine.buses.get(b)
          if outs.nonEmpty
          folded   <- OutputMergeTransformation.fold(outs.map(_._2.vector), OutputMergeTransformation.Or, None)
        } {
          val busOp = MergeOperation(
            region      = out,
            machineId   = machine.id,
            machineName = machine.name,
            outputMergeTransformation = OutputMergeTransformation.Or,
            sequenceIds = outs.map(_._1).distinct.sorted,
            values      = folded,
            provenance  = outs.flatMap(_._2.provenance).distinct)
          mergeOps += busOp
          outs.foreach { case (seqId, ov) => noteLatched(machine, out.offset, seqId, ov) }
          var i = 0
          while (i < folded.length && i < out.length) {
            contributions += Arbiter.Contribution(
              cell = out.offset + i, value = folded(i), provider = "machine", originId = machine.id,
              cesId = Some(busOp.sequenceIds.mkString(",")), outputVectorId = None, ragStatusCode = None)
            i += 1
          }
        }
      }

      val contributors: List[(String, OutputVector)] =
        if (transition.arbiterMetadata.shouldOutput)
          transition.sequenceResults.toList.sortBy(_._1).flatMap {
            case (seqId, sr) if !busOf.contains(seqId) => sr.assertedOutputs.map(seqId -> _)
            case _ => Nil
          }
        else Nil

      // Presenting the machine's output is the Reality Engine's job and the
      // last thing it does in the step. Folded here, in the sequential machine
      // loop — the parallel work in this step is the arbiter's cell sharding
      // further down, which this precedes and does not touch.
      //
      // ONE fold, feeding both the reported `mergedOutputVector` and the merge
      // operation below. They were two computations over two differently-built
      // collections; a single expression is what keeps them from drifting.
      //
      // `outputVector` is a single member of the collection chosen by the
      // arbiter, and which member that is has differed per runtime — the same
      // corpus presented one runtime's pick to its PE and another's to its own
      // (RealityEngine_CI#154). It is left as it was so nothing reading it today
      // changes; the fold is what now reaches arbitration.
      val merged = OutputMergeTransformation.fold(
        contributors.map(_._2.vector),
        machine.outputMergeTransformation,
        mapping.outputAlphabetTop,
        machine.outputAlphabet,
        binary = mapping.binaryRead)

      // The event bus fires for EVERY contributing sequence, exactly as before
      // (FOLD_PLACEMENT.md §5). It is driven from the contributor list rather
      // than from the merge operation because it must survive a fold refusal:
      // the refusal withdraws the machine's value from arbitration, it does not
      // retract the Reality Events that completed. This is the one consumer
      // where the behaviour must be identical rather than analogous — it writes
      // into the perceptual space, and it is how compose/meta machines observe
      // their producers.
      contributors.foreach { case (seqId, _) => firedSequences += ((machine.id, seqId)) }

      // One operation per machine per output region (§1). A fold refusal — the
      // Łukasiewicz pair with no declared chain top — yields no output, so the
      // machine contributes nothing for the region, the same as completing no
      // Reality Event. It must not contribute a zero vector: a machine presenting
      // nothing is a visible, diagnosable signature, and a machine presenting a
      // plausible wrong severity is not (RealityEngine_CI#158).
      merged.foreach { values =>
        val sequenceIds = contributors.map(_._1).distinct.sorted
        val governance  = Arbiter.joinGovernanceWithActions(
                            machine,
                            contributors.map { case (s, ao) =>
                              (s, ao.vector, ao.metadata.get("action").flatMap(_.asString))
                            })

        // Deprecation — attached when ANY contributor's sequence is deprecated,
        // reporting the lexicographically smallest one so the mark is
        // deterministic (§4). `sequenceIds` is sorted, so the first deprecated
        // sequence met is that one.
        val deprecation = sequenceIds.iterator
          .flatMap(id => machine.getSequence(id).filter(_.isDeprecated).map(id -> _))
          .nextOption()
          .map { case (_, seq) =>
            DeprecationMark(seq.deprecatedAt.getOrElse(""), seq.replacedBy, seq.daysSinceDeprecation)
          }

        // The Reality Events walked to produce this machine's contribution,
        // across the contributing sequences, first-seen order, deduplicated —
        // which is what FOLD_PLACEMENT.md §1 specifies: "union of
        // contributors' provenance, order-preserved, deduped".
        //
        // The chain, not just this step's matches. A Reality Event completed at
        // the end of a multi-step CES was reached through its predecessors, and
        // reporting only the final match dropped them: dlx-011 reported
        // [step-2] where C++ and LSP reported [step-1, step-2]. Successors now
        // inherit their activator's chain (CriticalEventSequence.transition),
        // as they do in C++.
        //
        // This was `Nil`, on the reasoning that this runtime's OutputVector
        // carries no evidence chain and filling it would be a change to the
        // machine model. It does not need one: the evidence is the step's own
        // `matchedVectors`, already in scope here, and the machines and their
        // live events within this RE/PE pair are the authoritative source for
        // the pair's own state (RealityEngine_CI#209).
        //
        // Not resolved from the corpus. The PE briefly did that, reading each
        // sequence's `initialVectorIds`, which names where a sequence *starts*
        // rather than the chain the Reality Event walked — wrong for the 37% of
        // corpus sequences carrying more than one vector, and a second view of
        // machines the pair can already describe itself.
        //
        // Restricted to contributing sequences so the union describes the
        // operation rather than everything the machine did this step.
        val contributingIds = contributors.map(_._1).toSet
        val provenance = transition.sequenceResults.toList.sortBy(_._1)
          .filter { case (seqId, _) => contributingIds.contains(seqId) }
          .flatMap { case (_, sr) => sr.provenance }
          .distinct

        val op = MergeOperation(
          region      = RegionMapping(mapping.output.offset, mapping.output.length),
          machineId   = machine.id,
          machineName = machine.name,
          outputMergeTransformation = machine.outputMergeTransformation,
          sequenceIds = sequenceIds,
          values      = values,
          provenance  = provenance,
          governance  = governance,
          deprecation = deprecation
        )
        mergeOps += op
        contributors.foreach { case (seqId, ov) => noteLatched(machine, mapping.output.offset, seqId, ov) }

        coverageRegistry.foreach { reg =>
          // The joined decision, recorded ONCE per operation (§3). Its totals
          // drop from per-firing to per-machine-per-step; dashboards reading
          // those counters step down with it, and that is the shape of the move
          // rather than a regression. This runtime recorded nothing at all
          // before — `recordPagingDecision` existed and was called from nowhere,
          // so `ces_paging_decisions_total` has always emitted zero here while
          // C++ emitted real counts.
          governance.foreach { g =>
            reg.recordPagingDecision(
              g.ownerTeam,
              g.processStatus.getOrElse("unknown"),
              g.ragStatusCode.getOrElse("unknown"),
              machine.id)
          }
          // Once per ASSERTED OUTPUT from a deprecated sequence, not once per
          // deprecated sequence (FOLD_PLACEMENT.md A4). A sequence that asserts
          // several outputs in a step fired several times, and this counter has
          // always counted firings; collapsing it to the deduplicated
          // `sequenceIds` would silently change what it means. The mark above
          // still collapses to one — that is the identity of the operation,
          // which is a different question from how often it fired.
          contributors.foreach { case (seqId, _) =>
            machine.getSequence(seqId).filter(_.isDeprecated).foreach { seq =>
              reg.recordDeprecatedFire(machine.id, machine.name, seqId, seq.replacedBy.getOrElse(""))
            }
          }
        }

        // GATHER — the contributions are derived FROM the operation, not built
        // beside it, so the value the arbiter resolves is by construction the
        // value the batch reports. `outputVectorId` is empty because
        // `outputIndex` is gone and the folded value belongs to no one asserted
        // output. Neither is a sort key any more — §6 makes machineId unique per
        // operation, so it orders the batch alone.
        //
        // `cesId` is the comma-joined sorted deduplicated set, no spaces
        // (FOLD_PLACEMENT.md A3). It is an OPAQUE KEY now, not a sequence
        // identifier: a one-element set renders as the bare id so
        // single-contributor machines are unchanged, but nothing may parse it
        // back into a sequence.
        val cesIds = if (op.sequenceIds.isEmpty) None else Some(op.sequenceIds.mkString(","))
        var i = 0
        while (i < values.length && i < mapping.output.length) {
          contributions += Arbiter.Contribution(
            cell           = mapping.output.offset + i,
            value          = values(i),
            provider       = "machine",
            originId       = machine.id,
            cesId          = cesIds,
            outputVectorId = None,
            ragStatusCode  = op.governance.flatMap(_.ragStatusCode)
          )
          i += 1
        }
      }

      machineResults(machine.id) = MachineStepResult(
        machineId        = machine.id,
        machineName      = machine.name,
        inputVector      = inputSnapshots(machine.id),
        outputVector     = outputVector,
        mergedOutputVector        = merged,
        outputMergeTransformation = machine.outputMergeTransformation,
        inputRegion      = RegionMapping(mapping.input.offset, mapping.input.length),
        outputRegion     = (outputVector orElse merged).map(_ => RegionMapping(mapping.output.offset, mapping.output.length)),
        transitionResult = transition
      )
    }

    // Latched and single-shot outputs (SURFACE_SPEC 1.6.3): a presentation
    // replaces what its region held; a region not presented now holds its
    // latched cells through a hold entry, and its other cells hold -1.
    val presented = mergeOps.map(op => (op.machineId, op.region.offset)).toSet
    mergeOps.foreach { op =>
      val lw = latchedWrites.getOrElse((op.machineId, op.region.offset), Vector.empty)
      heldOutputs += (op.machineId, op.region.offset) -> HeldRegion(op.machineName, op.outputMergeTransformation,
        op.region, op.values, op.values.indices.map(i => op.values(i) != -1.0 && i < lw.length && lw(i)).toVector)
    }
    heldOutputs = heldOutputs.filter { case ((id, _), _) => machines.contains(id) }
    val dontCare = scala.collection.mutable.ListBuffer.empty[Int]
    for (((id, offset), h) <- heldOutputs.toList.sortBy(_._1) if !presented.contains((id, offset))) {
      val values = h.values.indices.map(i => if (h.latched(i)) h.values(i) else -1.0).toVector
      heldOutputs += (id, offset) -> h.copy(values = values)
      if (h.latched.contains(true)) {
        mergeOps += MergeOperation(region = h.region, machineId = id, machineName = h.machineName,
          outputMergeTransformation = h.outputMergeTransformation, sequenceIds = Nil, values = values,
          provenance = Nil, hold = true)
        var i = 0
        while (i < values.length && i < h.region.length) {
          contributions += Arbiter.Contribution(
            cell = offset + i, value = values(i), provider = "machine", originId = id,
            cesId = None, outputVectorId = None, ragStatusCode = None)
          i += 1
        }
      } else dontCare ++= values.indices.map(offset + _)
    }

    // Phase 3: RESOLVE then COMMIT.
    //
    // Cells never interact, so the resolve is sharded across cell groups and
    // joined. That is safe only because every admissible rule is a commutative
    // monoid (4.1) — a rule that depended on ordering would make the result
    // depend on the sharding, which the contract forbids and byte equivalence
    // would catch.
    val byCell: Map[Int, List[Arbiter.Contribution]] =
      contributions.toList.groupBy(_.cell)

    val shardCount = math.min(ArbiterParallelism.shards, math.max(1, byCell.size))
    val shards     = byCell.toVector.grouped(math.max(1, (byCell.size + shardCount - 1) / shardCount)).toVector

    val resolvedShards: Vector[Vector[(Int, Double, Option[Arbiter.ArbitrationRecord])]] =
      if (shards.length <= 1) {
        shards.map(_.map { case (cell, cs) =>
          val (v, rec) = Arbiter.resolve(cell, stepNum, cs, ArbitrationRegistry.entryFor(cell))
          (cell, v, rec)
        })
      } else {
        import scala.concurrent.{Await, Future}
        import scala.concurrent.duration._
        implicit val ec: scala.concurrent.ExecutionContext = ArbiterParallelism.ec
        val futures = shards.map { shard =>
          Future {
            shard.map { case (cell, cs) =>
              val (v, rec) = Arbiter.resolve(cell, stepNum, cs, ArbitrationRegistry.entryFor(cell))
              (cell, v, rec)
            }
          }
        }
        Await.result(Future.sequence(futures), 30.seconds)
      }

    // COMMIT — exactly one write per cell, into the head of the input event.
    //
    // OSRE(n) observation point. The corpus's output for this step exists as a
    // single-valued vector at exactly one instant: after resolution, as it is
    // committed. Recording it in the same loop as the writes is what makes the
    // entry and the space agree by construction rather than by a later read
    // that could observe a different state. Sorted by cell because the shards
    // join in completion order and ordering is part of the contract.
    val records   = scala.collection.mutable.ListBuffer.empty[Arbiter.ArbitrationRecord]
    val osreCells = scala.collection.mutable.ListBuffer.empty[TrajectoryCell]
    resolvedShards.foreach(_.foreach { case (cell, value, rec) =>
      perceptualSpace.updateRegion(cell, Vector(value))
      if (value != 0.0) osreCells += TrajectoryCell(cell, value)
      rec.foreach(records += _)
    })
    // An unlatched cell no entry wrote at this step holds the don't-care
    // (SURFACE_SPEC "Latched and single-shot outputs", 1.6.3).
    // Once per cell: two machines presenting into one region both name it (#1108).
    dontCare.distinct.foreach { cell =>
      if (!byCell.contains(cell) && cell >= 0 && cell < perceptualSpace.getPerceptualVector.length) {
        perceptualSpace.updateRegion(cell, Vector(-1.0))
        osreCells += TrajectoryCell(cell, -1.0)
      }
    }
    val finalOsreCells = applyFailSafeOnCommit(stepNum, osreCells.toList.sortBy(_.index))
    val osre = TrajectoryEntry(stepNum, perceptualSpace.getPerceptualVector.length,
                               finalOsreCells)
    tickStepPhase(2)                                    // B3: OSRE resolved
    lastArbitration = records.toList
    val eventBusWrites = applyEventBus(firedSequences.toSeq)

    // Canonical ordering — offset, length, machineId, type (SURFACE_SPEC.md,
    // "Active regions"). The regions are built by walking machineResults, and
    // each runtime walks its own collection in its own order: all three
    // reported the same fifteen regions in three different orders (#197).
    // Because no two agreed byte-for-byte, the clustering in the
    // universal-vectors stage never found a majority and every divergence
    // there reported as "runtimes split evenly" whatever the engines had
    // actually done.
    //
    // machineId is in the key so the order is total. offset+length+type alone
    // is not: two machines may share a region, which is precisely the
    // contended case the arbiter exists for.
    val activeRegions = machineResults.values.flatMap { mr =>
      val inp = ActiveRegion(mr.inputRegion.offset, mr.inputRegion.length, mr.machineId, "input")
      mr.outputRegion match {
        case Some(out) => List(inp, ActiveRegion(out.offset, out.length, mr.machineId, "output"))
        case None      => List(inp)
      }
    }.toList.sortBy(r => (r.offset, r.length, r.machineId, r.`type`))

    val simulationStep = SimulationStep(
      stepNumber      = stepNum,
      timestamp       = System.currentTimeMillis(),
      perceptualSpace = perceptualSpace.getPerceptualVector,
      machineResults  = machineResults.toMap,
      activeRegions   = activeRegions,
      // Canonical merge ordering — `machineId` alone (FOLD_PLACEMENT.md §6).
      // The comparator was (machineId, sequenceId, outputIndex); with one
      // operation per machine the secondary keys are constant, so machineId is
      // already total. The batch stays a function of the corpus and the input
      // rather than of map iteration order.
      // `machineName` then `region.offset`, both corpus-declared — SURFACE_SPEC,
      // "Merge batch". This sorted on `machineId`, which is minted per runtime
      // for any machine the corpus does not declare an id for, so the same
      // operations came back permuted on each runtime (RealityEngine_CI#374).
      // RealityEngine_CI#270 had already rejected id-based ordering for the
      // engine-process join and moved it to machineName; this field kept the key
      // that change had just discarded.
      mergeBatch      = mergeOps.toList.sortBy(op => (op.machineName, op.region.offset)),
      eventBus        = eventBusWrites
    )
    recordTrajectory(isre, osre, simulationStep)
    simulationStep
  }

  /** Dense vector -> sparse trajectory entry. A cell absent from the result is
    * zero; `length` keeps the dense width so the reconstruction is exact. */
  private def sparseTrajectory(stepNum: Int, dense: Vector[Double]): TrajectoryEntry =
    TrajectoryEntry(stepNum, dense.length,
                    dense.iterator.zipWithIndex.collect {
                      case (v, i) if v != 0.0 => TrajectoryCell(i, v)
                    }.toList)

  /** Appends ISRE(n) and OSRE(n) together. They are captured at their own
    * observation points inside the step and recorded in one action, so no
    * observer can see a step whose trajectories are half-written.
    *
    * Ascending stepNumber — oldest first. The step history is newest first
    * because it is read as "what just happened"; these are read as sequences to
    * be compared element by element, and the index of the first disagreement is
    * the answer they exist to give. */
  private def recordTrajectory(isre: TrajectoryEntry, osre: TrajectoryEntry, sim: SimulationStep): Unit = stepLock.synchronized {
    isreHistory = (isreHistory :+ isre).takeRight(maxTrajectory)
    osreHistory = (osreHistory :+ osre).takeRight(maxTrajectory)
    // A committed step ticks the instance clock and is retained before the
    // completion is published, so an observer woken for step n finds n's
    // arbitration records already there (#296).
    val step = isre.stepNumber.toLong
    // A committed step ticks commit and lamport together (#600).
    val tick = clock.commitStep()
    lastCommit = tick
    commitClocks = commitClocks.updated(step, tick)
    if (commitClocks.size > PerceptualSpaceRuntime.CommitClocksKept) commitClocks = commitClocks.drop(1)
    if (arbitrationRetention && arbitrationWindow > 0) {
      arbitrationSteps = arbitrationSteps.updated(step, (tick, lastArbitration))
      pruneArbitrationSteps(step)
    }
    // K-lines that closed at this step are stored before its completion is
    // published (#603), the same place arbitration retention commits.
    captureKlines(step, tick._2, sim, isre, osre)
    // Snapshot retention (#287): every retained step's active list,
    // contributions and clock, whether or not K-line capture is on.
    snapshotRetention.onStep(step, clock.instance, tick._1, isre, osre, sim, machines.values, snapshotLimit,
      heldSnapshot)
    tickStepPhase(3)                                    // B4: pair committed
    // The pair is committed: the step's completion point (#375).
    completedStep = step
    stepLock.notifyAll()
    tickStepPhase(4)                                    // B5: completion published
    if (stepPhaseActive) { stepDetailSteps += 1; stepPhaseActive = false }
  }

  // ── Auto-play (synchronous scheduler stub) ────────────────────────────────

  def start(): Unit = {
    require(config.isDefined, "Simulation not configured. Call configure() first.")
    isRunning = true
    // Auto-play stepping is driven externally (e.g. Akka scheduler) in JVM context.
    // Call step() repeatedly from the scheduler.
  }

  def stop(): Unit = { isRunning = false }

  /** Arbitration records from the most recent step — contributors, rule applied,
    * resolved value, and what was suppressed. Observability is not optional: a
    * suppressed agent assessment must stay attributable, since "the agent's
    * answer was discarded" is exactly the operational fact the domain bus exists
    * to surface. */
  def getLastArbitration: List[Arbiter.ArbitrationRecord] = lastArbitration

  def getCurrentStep: Int = currentStep
  def getHistory: List[SimulationStep] = history

  /** Ascending stepNumber, oldest first. `from` is the first stepNumber to
    * include; `limit` caps the entries returned from there (0 = all). A
    * comparison walks these by index across engines and reports the first
    * disagreement, so the window has to be selectable by step, not by recency. */
  // Under stepLock: the histories are appended by the step, and an unguarded
  // read could see one before the other was written (RealityEngine_CI#375).
  def getOsreHistory(from: Int = 0, limit: Int = 0): List[TrajectoryEntry] = stepLock.synchronized(window(osreHistory, from, limit))
  def getIsreHistory(from: Int = 0, limit: Int = 0): List[TrajectoryEntry] = stepLock.synchronized(window(isreHistory, from, limit))

  private def window(entries: Vector[TrajectoryEntry], from: Int, limit: Int): List[TrajectoryEntry] = {
    val fromStep = entries.dropWhile(_.stepNumber < from)
    (if (limit > 0) fromStep.take(limit) else fromStep).toList
  }
  def getIsRunning: Boolean = isRunning
  def getConfig: Option[SimulationConfig] = config
  def getStepDelayMs: Long = config.map(_.stepDelayMs).getOrElse(100L)

  // ── Graph data ────────────────────────────────────────────────────────────

  def getMachineGraphData: Json = {
    import io.circe.syntax._
    val nodes = Machine.inCanonicalOrder(machines.values).map { machine =>
      val mapping = machine.perceptualMapping.get
      Json.obj(
        "id"           -> Json.fromString(machine.id),
        "name"         -> Json.fromString(machine.name),
        "description"  -> Json.fromString(machine.description),
        "inputMapping" -> Json.obj(
          "offset" -> Json.fromInt(mapping.input.offset),
          "length" -> Json.fromInt(mapping.input.length)
        ),
        "outputMapping" -> Json.obj(
          "offset" -> Json.fromInt(mapping.output.offset),
          "length" -> Json.fromInt(mapping.output.length)
        ),
        "metadata" -> machine.metadata.asJson
      )
    }

    Json.obj(
      "nodes"                    -> Json.arr(nodes: _*),
      "edges"                    -> Json.arr(currentEdges: _*),
      "perceptualSpaceDimension" -> Json.fromInt(perceptualSpace.dimension)
    )
  }

  def toJson: Json = {
    import io.circe.syntax._
    Json.obj(
      "perceptualSpace" -> perceptualSpace.toJson,
      "machines"        -> Json.arr(Machine.inCanonicalOrder(machines.values).map(_.toJson): _*),
      "currentStep"     -> Json.fromInt(currentStep),
      "historyLength"   -> Json.fromInt(history.length),
      "isRunning"       -> Json.fromBoolean(isRunning)
    )
  }
}

object PerceptualSpaceRuntime {
  /** GET /api/arbitration's window (RealityEngine_CI#296): the declared default
    * and ceiling, from SURFACE_SPEC.md. The ceiling matches the trajectory
    * capacity, the memory envelope every runtime already carries per step. */
  val ArbitrationWindowDefault: Int = 1
  /** Recent steps whose commit clock a reply can still look up (#600). */
  val CommitClocksKept: Int = 256
  val ArbitrationWindowMax: Int     = 1024
}
