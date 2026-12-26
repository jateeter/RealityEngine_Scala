package com.realityengine.services

import java.util.ArrayDeque
import scala.jdk.CollectionConverters._

/**
 * SemanticAuditLog — in-memory ring buffer of re:SequenceObservation records
 * (RealityEngine_Machines docs/SEMANTIC_AUDIT_CONTRACT.md, milestone M5).
 *
 * Machines record one observation per sequence step match during real
 * processing (what-if evaluations are excluded); the Routes layer joins the
 * corpus semantics manifest to attach IRIs at read time and serves the
 * buffer via GET /api/audit/semantics.
 */
object SemanticAuditLog {
  final case class Observation(
    at:              Long,
    machineId:       String,
    machineName:     String,
    sequenceId:      String,
    stepId:          String,
    completed:       Boolean,
    determinationId: Option[String],
    actionCode:      Option[String],
    ragStatus:       Option[String]
  )

  val Capacity = 1000

  // A bounded ArrayDeque under a lock, not a ConcurrentLinkedDeque: that
  // class's size() walks every node, and record() called it on every append,
  // once per sequence step match. That was 7% of the RE's CPU per step at
  // 1,002 machines (RealityEngine_CI#1167). Appends come from the step's serial
  // audit pass, so the lock is uncontended.
  private val buffer = new ArrayDeque[Observation](Capacity + 1)

  def record(observation: Observation): Unit = buffer.synchronized {
    buffer.addLast(observation)
    if (buffer.size() > Capacity) buffer.pollFirst()
  }

  /** Oldest-to-newest, at most `limit` most recent observations. */
  def recent(limit: Int): List[Observation] = {
    val bounded = math.max(0, math.min(limit, Capacity))
    buffer.synchronized(buffer.asScala.toList).takeRight(bounded)
  }

  def size: Int = buffer.synchronized(buffer.size())

  def clear(): Unit = buffer.synchronized(buffer.clear())
}
