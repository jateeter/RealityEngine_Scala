package com.realityengine.services

import com.realityengine.models._
import io.circe.Json
import io.circe.parser._
import io.circe.syntax._
import java.util.UUID

/**
 * MachineLoader — loads and saves Machines from/to JSON format.
 * Mirrors the TypeScript MachineLoader exactly.
 */
/** A machine is interned only if its CESs are disjoint (SURFACE_SPEC "CESs are
  * disjoint"): within one sequence an event id appears once, and every
  * nextEventIds entry names an event of its own sequence. Boot logs and skips
  * such a machine; the POST routes answer 422. */
class NotDisjoint(val machine: String, val events: List[String], val error: String = "CESs are not disjoint")
    extends RuntimeException(error)

/** SURFACE_SPEC "A machine's alphabets": an element {"value": -1} that also
  * declares threshold or comparatorType, or -1 in an outputEvents vector.
  * Refused exactly like a machine whose CESs are not disjoint. */
final class DontCareMisuse(machine: String, events: List[String])
    extends NotDisjoint(machine, events, "don't-care symbol misused")

object MachineLoader {
  val MACHINE_JSON_VERSION = "1.0.0"

  /** The event ids that break disjointness, sorted (byte order) and unique. */
  def cesDisjointViolations(machine: io.circe.ACursor): List[String] = {
    val bad = scala.collection.mutable.TreeSet.empty[String]
    machine.downField("sequences").as[List[Json]].getOrElse(Nil).foreach { sj =>
      val events = sj.hcursor.downField("events").as[List[Json]].getOrElse(Nil)
      val ids = events.map(_.hcursor.get[String]("id").getOrElse(""))
      ids.diff(ids.distinct).foreach(bad += _)  // a repeated role
      val own = ids.toSet
      events.foreach(_.hcursor.downField("nextEventIds").as[List[String]].getOrElse(Nil).foreach { n =>
        if (!own(n)) bad += n  // reaches into another CES
      })
    }
    bad.toList.sortWith((a, b) => com.realityengine.engine.Kline.bytesLess(a, b))
  }


  /** The ids of the events that misuse the don't-care symbol, sorted (byte order) and unique. */
  def dontCareViolations(machine: io.circe.ACursor): List[String] = {
    val bad = scala.collection.mutable.TreeSet.empty[String]
    def isSymbol(j: Json): Boolean = j.asNumber.exists(_.toDouble == VectorElement.DontCareSymbol)
    machine.downField("sequences").as[List[Json]].getOrElse(Nil).foreach { sj =>
      sj.hcursor.downField("events").as[List[Json]].getOrElse(Nil).foreach { ej =>
        val id = ej.hcursor.get[String]("id").getOrElse("")
        ej.hcursor.downField("elements").as[List[Json]].getOrElse(Nil).foreach { el =>
          el.asObject.foreach { o =>
            if (o("value").exists(isSymbol) && (o.contains("threshold") || o.contains("comparatorType"))) bad += id
          }
        }
        ej.hcursor.downField("outputEvents").as[List[Json]].getOrElse(Nil).foreach { oj =>
          if (oj.hcursor.downField("vector").as[List[Json]].getOrElse(Nil).exists(isSymbol)) bad += id
        }
      }
    }
    bad.toList.sortWith((a, b) => com.realityengine.engine.Kline.bytesLess(a, b))
  }

  def loadFromJson(jsonString: String, id: Option[String] = None): Machine = {
    val root = parse(jsonString).getOrElse(throw new RuntimeException("JSON parse error"))
    val c    = root.hcursor

    // Two accepted shapes, disambiguated by an object-valued `machine` key:
    //
    //   {"version": "1.0.0", "machine": {…}}   the corpus file envelope
    //   {"name": …, "perceptualMapping": …}    the bare Machine object
    //
    // The second is what docs/openapi/scala-re.yaml declares for
    // POST /api/machines — $ref: '#/components/schemas/Machine' — and this
    // rejected it, so the runtime refused the schema its own published document
    // describes. A client generated from that document could not add a machine.
    //
    // The rejection also misled: a bare machine HAS a name, and it was reported
    // as "Missing machine.name" because this looked for body.machine.name in a
    // body that is itself the machine. A caller reading that message would add a
    // name it had already supplied (RealityEngine_CI#419).
    //
    // The rule is LSP's — src/loader.lisp:248 — which had it right. Adopting the
    // existing correct implementation rather than inventing a third reading.
    // Safe across the corpus: all 1328 files carry the envelope and none has an
    // inner machine with its own object-valued `machine` key, so no machine
    // reads differently under the two.
    val enveloped = c.downField("machine").focus.exists(_.isObject)
    val m         = if (enveloped) c.downField("machine") else c
    cesDisjointViolations(m) match {
      case Nil => ()
      case bad => throw new NotDisjoint(m.get[String]("name").getOrElse("unnamed"), bad)
    }
    dontCareViolations(m) match {
      case Nil => ()
      case bad => throw new DontCareMisuse(m.get[String]("name").getOrElse("unnamed"), bad)
    }

    // Version belongs to the envelope, not to the machine. Required and
    // validated there — every corpus file carries it, and loosening that would
    // let a file of the wrong major version load silently. The bare Machine
    // schema does not declare `version`, so it is optional for that shape and
    // validated only when a caller supplies one.
    val versionOpt = c.get[String]("version").toOption.orElse(m.get[String]("version").toOption)
    if (enveloped && versionOpt.isEmpty)
      throw new RuntimeException("Missing version field")
    versionOpt.foreach { version =>
      val major    = version.split('.').headOption.flatMap(_.toIntOption).getOrElse(0)
      val curMajor = MACHINE_JSON_VERSION.split('.').headOption.flatMap(_.toIntOption).getOrElse(0)
      if (major != curMajor)
        throw new RuntimeException(s"Incompatible machine JSON version: $version (current: $MACHINE_JSON_VERSION)")
    }

    // Name the field the caller actually has to add. Saying "machine.name" for a
    // body that IS the machine sends them to a path that does not exist in what
    // they sent.
    val name = m.get[String]("name").getOrElse(
      throw new RuntimeException(if (enveloped) "Missing machine.name" else "Missing name"))
    val description  = m.get[String]("description").getOrElse("")
    val arbiterStr   = m.get[String]("arbiterRule").getOrElse("PASSTHROUGH")
    val arbiterRule  = parseArbiterRule(arbiterStr)
    val algoStr      = m.get[String]("matchAlgorithm").toOption
    val matchAlgo    = algoStr.map(ComparatorType.fromDeclared).getOrElse(ComparatorType.GTE)
    ComparatorType.warnings(name, m).foreach(w => System.err.println(w))

    val mapping = m.downField("perceptualMapping").as[Json].toOption.flatMap { mj =>
      if (mj.isNull) None
      else {
        val mc = mj.hcursor
        for {
          iOff <- mc.downField("input").get[Int]("offset").toOption
          iLen <- mc.downField("input").get[Int]("length").toOption
          oOff <- mc.downField("output").get[Int]("offset").toOption
          oLen <- mc.downField("output").get[Int]("length").toOption
        } yield {
          val bpe = mc.get[Int]("bitsPerElement").toOption
            .filter(Set(1, 2, 4, 8).contains)
            .getOrElse(8)
          // k for the chain fold. Filtered at >= 1 because a top below that is
          // not a chain; the fold applies the same filter, so a malformed
          // declaration reads as undeclared in both places rather than in one.
          val top = mc.get[Int]("outputAlphabetTop").toOption.filter(_ >= 1)
          PerceptualMapping(RegionMapping(iOff, iLen), RegionMapping(oOff, oLen), bpe, top,
            PerceptualMapping.cellRead(mc, name))
        }
      }
    }

    val metadataBase = m.downField("metadata").as[Map[String, Json]].getOrElse(Map.empty)
    // Carried into metadata only when the machine declares it. Defaulting it to
    // [] invented a key C++ and LSP do not, on every machine imported without
    // one (localAI's topology machines): `GET /api/machines` and
    // `/api/machine-graph` then differed by `"inputSequences":[]` per machine,
    // and a value the machine carried inside its own metadata was overwritten.
    // Every reader already defaults an absent key.
    val metadata = m.downField("inputSequences").as[Json].toOption match {
      case Some(inputSeqs) => metadataBase + ("inputSequences" -> inputSeqs)
      case None            => metadataBase
    }

    val machine = new Machine(name, description, metadata, arbiterRule, mapping,
      id.getOrElse(MintedIds.mint("machine")))
    machine.matchAlgorithm = matchAlgo
    // Read at intern time so the machine carries it from the moment it loads.
    // Absent means "or", which is what every runtime already does, so no corpus
    // file needs to declare it for behaviour to stay as it is.
    machine.outputMergeTransformation =
      OutputMergeTransformation.normalise(m.get[String]("outputMergeTransformation").toOption)

    // mutation-bus interconnections (SURFACE_SPEC "Re-deployment", #972).
    metadataBase.get("interconnections").flatMap(_.asArray).getOrElse(Vector.empty).foreach { ic =>
      val c = ic.hcursor
      if (c.get[String]("type").toOption.contains("mutation-bus")) {
        val busId = c.get[String]("id").getOrElse("")
        def region(k: String) = for {
          o <- c.downField(k).get[Int]("offset").toOption
          l <- c.downField(k).get[Int]("length").toOption
        } yield RegionMapping(o, l)
        (region("busInputRegion"), region("busOutputRegion")) match {
          case (Some(in), Some(out)) if busId.nonEmpty =>
            machine.buses = machine.buses + (busId -> (in, out))
            if (c.get[String]("role").toOption.contains("notification")) machine.notificationBus = Some(busId)
          case _ =>
            throw new IllegalArgumentException("mutation-bus interconnection needs id, busInputRegion and busOutputRegion")
        }
      }
    }
    m.downField("sequences").as[Vector[Json]].getOrElse(Vector.empty).foreach { sj =>
      val seq = loadSequenceFromJson(sj, matchAlgo)
      seq.bus.foreach { b =>
        if (!machine.buses.contains(b)) throw new IllegalArgumentException(s"sequence ${seq.id} binds unknown bus $b")
      }
      machine.addSequence(seq)
    }
    // The declared form, for the corpus fingerprint (#603).
    machine.declared = m.focus.map(_.mapObject(_.remove("id"))).getOrElse(Json.Null)

    machine
  }

  private[realityengine] def loadSequenceFromJson(sj: Json, matchAlgo: ComparatorType): CriticalEventSequence = {
    val sc   = sj.hcursor
    val seqId = sc.get[String]("id").getOrElse(UUID.randomUUID().toString)
    val name  = sc.get[String]("name").getOrElse("unnamed")
    val seq   = new CriticalEventSequence(name, seqId)
    seq.metadata      = sc.downField("metadata").as[Map[String, Json]].getOrElse(Map.empty)
    seq.schemaVersion = sc.get[String]("schemaVersion").toOption
    seq.deprecatedAt  = sc.get[String]("deprecatedAt").toOption
    seq.replacedBy    = sc.get[String]("replacedBy").toOption
    seq.bus           = sc.get[String]("bus").toOption

    val vectorsJson = sc.downField("events").as[Vector[Json]].getOrElse(Vector.empty)

    // First pass — create all vectors
    val vectorOrder = scala.collection.mutable.ListBuffer.empty[String]
    val vectorMap   = scala.collection.mutable.Map.empty[String, RealityEvent]

    for (vj <- vectorsJson) {
      val vc        = vj.hcursor
      val vectorId  = vc.get[String]("id").getOrElse(UUID.randomUUID().toString)
      val isInitial = vc.get[Boolean]("isInitial").getOrElse(false)
      val elements  = vc.downField("elements").as[Vector[Json]].getOrElse(Vector.empty).map { ej =>
        val ec = ej.hcursor
        VectorElement(
          value          = ec.get[Double]("value").getOrElse(0.0),
          comparatorType = ec.get[String]("comparatorType").toOption.map(ComparatorType.fromDeclared),
          threshold      = ec.get[Double]("threshold").toOption
        )
      }

      val vector = new RealityEvent(elements, isInitial, vectorId)
      vector.matchAlgorithm = matchAlgo
      vector.metadata = vc.downField("metadata").as[Map[String, Json]].getOrElse(Map.empty)

      vc.downField("outputEvents").as[Vector[Json]].getOrElse(Vector.empty).foreach { oj =>
        val oc = oj.hcursor
        vector.addOutputVector(OutputVector(
          id        = oc.get[String]("id").getOrElse(UUID.randomUUID().toString),
          vector    = oc.downField("vector").as[Vector[Double]].getOrElse(Vector.empty),
          metadata  = oc.downField("metadata").as[Map[String, Json]].getOrElse(Map.empty),
          timestamp = System.currentTimeMillis()
        ))
      }

      vectorMap(vectorId) = vector
      vectorOrder += vectorId
      seq.addVector(vector)
    }

    // Second pass — wire up nextVectorIds
    vectorsJson.zip(vectorOrder.toList).foreach { case (vj, vectorId) =>
      val vc = vj.hcursor
      vc.downField("nextEventIds").as[Vector[String]].getOrElse(Vector.empty).foreach { nextId =>
        vectorMap.get(vectorId).foreach(_.addNextVector(nextId))
      }
    }

    seq
  }

  def saveToJson(machine: Machine, pretty: Boolean = true): String = {
    val seqs = machine.getAllSequences.map { seq =>
      val lifecycleFields: Seq[(String, Json)] = Seq(
        seq.schemaVersion.map("schemaVersion" -> Json.fromString(_)),
        seq.deprecatedAt.map("deprecatedAt"   -> Json.fromString(_)),
        seq.replacedBy.map("replacedBy"       -> Json.fromString(_)),
        // The mutation-bus edge a sequence is bound to (#972): the engine-added
        // notification clearer's `mutation/<name>`, or a declared one. C++ and
        // LSP export it; without it this export read as a 1-path split on every
        // machine once B1's allocation was in the corpus.
        seq.bus.map("bus"                     -> Json.fromString(_))
      ).flatten
      Json.fromFields(Seq(
        "id"       -> Json.fromString(seq.id),
        "name"     -> Json.fromString(seq.name),
        // Derived index fields C++ and LSP both emit: which events start the
        // sequence and which assert an output. Both accessors already return
        // them sorted, for the same cross-runtime reason as everything else
        // here (RealityEngine_CI#436).
        "initialEventIds" -> Json.arr(seq.getInitialVectorIds.map(Json.fromString): _*),
        "outputEventIds"  -> Json.arr(seq.getOutputVectorIds.map(Json.fromString): _*),
        "metadata" -> seq.metadata.asJson
      ) ++ lifecycleFields ++ Seq(
        "events"   -> Json.arr(seq.getAllVectors.map { vec =>
          val elements = vec.getElements.map { elem =>
            val base = Map("value" -> Json.fromDoubleOrNull(elem.value))
            // The comparator the element declared, as declared, as C++ and LSP
            // export it: one equal to the machine's matchAlgorithm was
            // dropped, so an IFRS element's explicit "equals" vanished from
            // the export (RealityEngine_Scala#205). An undeclared one stays
            // absent; the machine's matchAlgorithm covers it.
            val withComp = elem.comparatorType match {
              case Some(ct) => base + ("comparatorType" -> Json.fromString(ComparatorType.serialize(ct)))
              case None     => base
            }
            val withThresh = elem.threshold.map(t => withComp + ("threshold" -> Json.fromDoubleOrNull(t))).getOrElse(withComp)
            Json.fromFields(withThresh.toSeq)
          }
          // The event AS IT IS RUNNING, not only as it was declared.
          //
          // isActive, matchAlgorithm, state and wasJustMatched were omitted, so
          // this runtime exported 6 event fields where C++ and LSP export 10.
          // The Manager's CES tooltip renders its live activation layer from
          // exactly those, and that layer was inert whenever the active engine
          // was Scala (RealityEngine_Scala#104).
          //
          // `state` is the field `isActive` is derived from, and both are
          // exported because both runtimes do: dropping one would trade a
          // missing-field divergence for a value-level one.
          Json.obj(
            "id"           -> Json.fromString(vec.id),
            "elements"     -> Json.arr(elements: _*),
            "isInitial"    -> Json.fromBoolean(vec.isInitial),
            "isActive"     -> Json.fromBoolean(vec.isActive),
            // Derived from isActive because `state` is private — and they are
            // the same fact: RealityEvent defines isActive as
            // `state == VectorState.Active`, and its own toJson renders the
            // string the same way.
            "state"        -> Json.fromString(if (vec.isActive) "active" else "inactive"),
            "matchAlgorithm" -> Json.fromString(ComparatorType.serialize(vec.matchAlgorithm)),
            "wasJustMatched" -> Json.fromBoolean(vec.wasJustMatched),
            "metadata"     -> vec.metadata.asJson,
            "nextEventIds"  -> Json.arr(vec.getNextVectorIds.map(Json.fromString): _*),
            "outputEvents"  -> Json.arr(vec.getOutputVectors.map { ov =>
              // timestamp and provenance were omitted too — not named in #104,
              // which compared event keys and not outputEvent keys. `timestamp`
              // is when the output was asserted and `provenance` the INPUT event
              // ids that caused it, and both are on the C++ and LSP payloads.
              Json.obj(
                "id"         -> Json.fromString(ov.id),
                "vector"     -> ov.vector.asJson,
                "metadata"   -> ov.metadata.asJson,
                "timestamp"  -> Json.fromLong(ov.timestamp),
                "provenance" -> Json.arr(ov.provenance.map(Json.fromString): _*)
              )
            }: _*)
          )
        }: _*)
      ))
    }

    // `sequenceIds` — a derived convenience C++ and LSP both emit and this
    // runtime did not. The corpus schema declares no such field, and
    // `additionalProperties: true` permits it, so neither shape was invalid;
    // converging on the two that carry it is the cheaper direction and the
    // field is genuinely useful to a consumer reading the export
    // (RealityEngine_CI#436).
    //
    // From getSequenceIds, which mirrors getAllSequences' canonical order, so
    // the ids line up positionally with the `sequences` array below.
    val sequenceIds = Json.arr(machine.getSequenceIds.map(Json.fromString): _*)

    val metaWithoutInputSeqs = machine.metadata - "inputSequences"
    val inputSeqs = machine.metadata.getOrElse("inputSequences", Json.arr())

    val mappingJson = machine.perceptualMapping.map { m =>
      Json.obj(
        "input"          -> Json.obj("offset" -> Json.fromInt(m.input.offset), "length" -> Json.fromInt(m.input.length)),
        "output"         -> Json.obj("offset" -> Json.fromInt(m.output.offset), "length" -> Json.fromInt(m.output.length)),
        "bitsPerElement" -> Json.fromInt(m.bitsPerElement)
      ).deepMerge(Machine.chainTopJson(m))
    }

    val machineFields = Seq(
      // The engine-minted id. Carried because C++ and LSP carry it and an
      // export is a snapshot from a particular engine; it is IGNORED on
      // re-ingestion — every loader mints its own — so it informs a reader
      // without becoming an identity anyone can act on (#146, #397).
      "id"            -> Json.fromString(machine.id),
      "name"          -> Json.fromString(machine.name),
      "description"   -> Json.fromString(machine.description),
      "metadata"      -> metaWithoutInputSeqs.asJson,
      "arbiterRule"   -> Json.fromString(ArbiterRule.serialize(machine.getArbiter.getRule).toUpperCase),
      "matchAlgorithm" -> Json.fromString(ComparatorType.serialize(machine.matchAlgorithm)),
      // The fold and its interlock. `outputMergeTransformation` is the one
      // omission here that lost DATA rather than convenience: the schema
      // declares it, and a machine exported with a non-default fold came back
      // as the default `or` on re-ingestion, silently retuning a training
      // variable (#436, #158).
      "outputMergeTransformation" -> Json.fromString(machine.outputMergeTransformation),
      "outputMergeLocked" -> Json.fromBoolean(machine.outputMergeLocked),
      "sequenceCount" -> Json.fromInt(machine.getSequenceCount),
      "totalEvents"   -> Json.fromInt(machine.getTotalVectorCount),
      "sequenceIds"   -> sequenceIds,
      "sequences"     -> Json.arr(seqs: _*),
      "inputSequences" -> inputSeqs
    ) ++ mappingJson.map("perceptualMapping" -> _).toSeq

    val root = Json.obj(
      "version" -> Json.fromString(MACHINE_JSON_VERSION),
      "machine" -> Json.fromFields(machineFields)
    )

    if (pretty) root.spaces2 else root.noSpaces
  }

  def validate(jsonString: String): (Boolean, List[String]) = {
    var errors = List.empty[String]
    try {
      val root = parse(jsonString).getOrElse(throw new RuntimeException("JSON parse error"))
      val c    = root.hcursor
      if (c.get[String]("version").isLeft) errors = errors :+ "Missing required field: version"
      val m = c.downField("machine")
      if (!root.hcursor.downField("machine").succeeded) {
        errors = errors :+ "Missing required field: machine"
        return (false, errors)
      }
      if (m.get[String]("name").isLeft)        errors = errors :+ "Missing required field: machine.name"
      if (m.get[String]("description").isLeft) errors = errors :+ "Missing required field: machine.description"
      if (m.get[String]("arbiterRule").isLeft) errors = errors :+ "Missing required field: machine.arbiterRule"
      m.downField("sequences").as[Vector[Json]].getOrElse(Vector.empty).zipWithIndex.foreach { case (sj, si) =>
        val sc = sj.hcursor
        if (sc.get[String]("name").isLeft) errors = errors :+ s"Sequence $si: Missing required field: name"
        sc.downField("events").as[Vector[Json]].getOrElse(Vector.empty).zipWithIndex.foreach { case (vj, vi) =>
          val vc = vj.hcursor
          if (vc.downField("elements").as[Vector[Json]].isLeft) errors = errors :+ s"Sequence $si, Vector $vi: Missing or invalid field: elements"
          if (vc.get[Boolean]("isInitial").isLeft) errors = errors :+ s"Sequence $si, Vector $vi: Missing required field: isInitial"
        }
      }
    } catch { case e: Exception => errors = errors :+ s"JSON parse error: ${e.getMessage}" }
    (errors.isEmpty, errors)
  }

  private def parseArbiterRule(s: String): ArbiterRule = s.toUpperCase match {
    case "PASSTHROUGH" => ArbiterRule.PASSTHROUGH
    case "AND"         => ArbiterRule.AND
    case "OR"          => ArbiterRule.OR
    case other         => throw new RuntimeException(s"Unknown arbiter rule: $other. Valid: PASSTHROUGH, AND, OR")
  }
}
