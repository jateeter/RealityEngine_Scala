package com.realityengine.perception.models

import io.circe.Json

// ── Shared primitives ─────────────────────────────────────────────────────────

case class Region(offset: Int, length: Int)

sealed trait SimPattern
object SimPattern {
  case object Sine         extends SimPattern
  case object Sawtooth     extends SimPattern
  case object Square       extends SimPattern
  case object LinearRamp   extends SimPattern
  case object RandomWalk   extends SimPattern
  case object Constant     extends SimPattern
  case object GaussianNoise extends SimPattern
  case object Binary       extends SimPattern

  def fromString(s: String): SimPattern = s match {
    case "sine"          => Sine
    case "sawtooth"      => Sawtooth
    case "square"        => Square
    case "linear-ramp"   => LinearRamp
    case "random-walk"   => RandomWalk
    case "constant"      => Constant
    case "gaussian-noise"=> GaussianNoise
    case "binary"        => Binary
    case other           => throw new IllegalArgumentException(s"Unknown SimPattern: $other")
  }

  def asString(p: SimPattern): String = p match {
    case Sine          => "sine"
    case Sawtooth      => "sawtooth"
    case Square        => "square"
    case LinearRamp    => "linear-ramp"
    case RandomWalk    => "random-walk"
    case Constant      => "constant"
    case GaussianNoise => "gaussian-noise"
    case Binary        => "binary"
  }
}

sealed trait MatchAlgorithm
object MatchAlgorithm {
  case object Gte    extends MatchAlgorithm
  case object Equals extends MatchAlgorithm

  def fromString(s: String): MatchAlgorithm = s match {
    case "gte"    => Gte
    case "equals" => Equals
    case other    => throw new IllegalArgumentException(s"Unknown MatchAlgorithm: $other")
  }

  def asString(a: MatchAlgorithm): String = a match {
    case Gte    => "gte"
    case Equals => "equals"
  }
}

// ── Source configs ────────────────────────────────────────────────────────────

sealed trait SourceConfig {
  def id: String
  def name: String
  def region: Region
  def active: Boolean
  def withActive(a: Boolean): SourceConfig
}

case class TestSourceConfig(
  id: String,
  name: String,
  region: Region,
  active: Boolean,
  machineId: String,
  machineName: String,
  sequenceName: String,
  inputs: Vector[Vector[Double]],
  loop: Boolean,
  /** Canonical source shape (C++ is the definition, RealityEngine_CI#91):
    * `{"segments":[{"name","length"}, ...]}` — one entry per input sequence
    * feeding this source. */
  sequenceMetadata: Json = Json.obj(),
  /** Reserved by the canonical shape; C++ emits `{}`. */
  testSequence: Json = Json.obj(),
) extends SourceConfig {
  def withActive(a: Boolean): SourceConfig = copy(active = a)
}

case class SimulatedSourceConfig(
  id: String,
  name: String,
  region: Region,
  active: Boolean,
  pattern: SimPattern,
  frequency: Double,
  amplitude: Double,
  dcOffset: Double,
) extends SourceConfig {
  def withActive(a: Boolean): SourceConfig = copy(active = a)
}

case class SensorSourceConfig(
  id: String,
  name: String,
  region: Region,
  active: Boolean,
  sensorId: String,
  lastValue: Vector[Double],
  lastUpdated: Option[Long],
  ttlMs: Long,
  // Provenance — which integration feeds this source ("mqtt", "openclaw",
  // "ollama", "healthkit", "localai", "a2a", "a2a.foreign.<uuid>", ...).
  // None for manually created sources.
  origin: Option[String] = None,
  // Cross-instance AAuth attribution (AAUTH-16): verified foreign instance URN
  // and isolation marker. Omitted from JSON when unset / local.
  originInstance: Option[String] = None,
  foreignOrigin: Boolean = false,
) extends SourceConfig {
  def withActive(a: Boolean): SourceConfig = copy(active = a)
}

// ── API types ─────────────────────────────────────────────────────────────────

case class AutoConfig(running: Boolean, intervalMs: Long)

case class EngineState(
  sources: Vector[SourceConfig],
  assembledVector: Vector[Double],
  globalStep: Long,
  auto: AutoConfig,
  /** The last step object, or `Json.Null` before any push — SURFACE_SPEC.md,
    * "`lastPush` is the last step, not when it happened".
    *
    * Was `Option[Long]`, a bare timestamp. LSP reported the step; this runtime
    * and CPP reported a number, and the divergence was invisible because all
    * three report null until a push happens (RealityEngine_CI#407). The
    * timestamp a caller used to read is `lastPush.timestamp`, inside the object.
    */
  lastPush: Json,
  matchAlgorithm: MatchAlgorithm,
  /** Elements this engine will actually read and write.  Grows as sources are
    * added and as the RE reports a larger space, so it is not necessarily the
    * configured default.  Same name and meaning on every runtime. */
  perceptionDimension: Int,
)

case class PushResult(
  success: Boolean,
  step: Option[io.circe.Json],
  timestamp: Long,
  globalStep: Long,
  error: Option[String],
)

case class TestProgress(current: Int, total: Int)
