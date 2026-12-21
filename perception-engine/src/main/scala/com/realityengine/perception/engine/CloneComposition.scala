package com.realityengine.perception.engine

import io.circe.Json
import io.circe.syntax._

/** Private clone composition: only authored numeric rules are executable. */
object CloneComposition {
  final case class Fault(status: Int, message: String) extends RuntimeException(message)
  final case class Rule(element: Int, op: String, value: Double)
  final case class Allocation(id: String, envelope: String, generation: Long, block: Int,
    inputLength: Int, outputLength: Int, fanoutLength: Int, rules: Vector[Rule] = Vector.empty) {
    def key: String = s"$id/$generation"
    def input: Int = block
    def output: Int = block + 16
    def fanout: Int = block + 32
  }
  private def field(j: Json,k: String): Json = j.hcursor.downField(k).focus.getOrElse(Json.Null)
  private def text(j: Json,k: String): String = field(j,k).asString.getOrElse("")
  private def whole(j: Json,status: Int=502): Long = j.asNumber.flatMap(_.toDouble match {
    case n if n.isFinite && n >= 0 && n <= 9007199254740991d && n == math.floor(n) => Some(n.toLong)
    case _ => None
  }).getOrElse(throw Fault(status,"invalid clone integer"))
  def allocations(body: Json): Vector[Allocation] = {
    val rows = field(body,"clones").asArray.getOrElse(throw Fault(502,"invalid clone allocation response"))
    val seen = scala.collection.mutable.Set.empty[String]
    rows.map { c =>
      val id=text(c,"cloneId");val generation=whole(field(c,"generation"));val b=field(c,"block");val offset=whole(field(b,"offset"))
      if(id.isEmpty || !seen.add(id) || offset < 20480 || offset >= 86016 || (offset-20480)%64 != 0 || whole(field(b,"length")) != 64) throw Fault(502,"invalid clone allocation")
      val lengths = Vector("input","output","fanout").zipWithIndex.map { case (role,i) =>
        val r=field(c,role);val n=whole(field(r,"length"))
        if(n>16 || whole(field(r,"offset")) != offset+16*i) throw Fault(502,"invalid clone region")
        n.toInt
      }
      Allocation(id,text(c,"envelopeId"),generation,offset.toInt,lengths(0),lengths(1),lengths(2))
    }
  }
  def withRules(c: Allocation,m: Json): Allocation = {
    val rules=field(field(m,"metadata"),"interconnections").asArray.getOrElse(Vector.empty)
      .filter(e=>text(e,"type")=="published-domain-bus-producer").flatMap { e =>
        val targets=field(e,"targetInputElements").asArray.getOrElse(throw Fault(422,"missing or invalid fanoutNormalization"))
        val rs=field(e,"fanoutNormalization").asArray.getOrElse(throw Fault(422,"missing or invalid fanoutNormalization"))
        if(rs.length != targets.length) throw Fault(422,"missing or invalid fanoutNormalization")
        rs.map { r =>
          val n=whole(field(r,"outputElement"),422);val op=text(r,"op")
          if(n>=c.outputLength || !Set("copy","eq","ne","lt","lte","gt","gte")(op)) throw Fault(422,"invalid fanout normalization rule")
          val v=if(op=="copy")0d else field(r,"value").asNumber.map(_.toDouble).filter(_.isFinite).getOrElse(throw Fault(422,"invalid fanout normalization rule"))
          Rule(n.toInt,op,v)
        }
      }
    if(rules.length != c.fanoutLength)throw Fault(422,"fanout normalization width mismatch")
    c.copy(rules=rules)
  }
  def generations(cs: Vector[Allocation]): Json = Json.obj(cs.map(c=>c.id->c.generation.asJson):_*)
  def fold(space: Vector[Double],cs: Vector[Allocation]): Vector[Double] = {
    val size=cs.filter(_.fanoutLength>0).map(c=>c.fanout+c.fanoutLength).foldLeft(space.length)(math.max)
    val out=space.padTo(size,0d).toArray
    cs.foreach { c => c.rules.zipWithIndex.foreach { case(r,i) =>
      val x=space.lift(c.output+r.element).getOrElse(0d)
      if(!x.isFinite)throw Fault(422,"non-finite clone output")
      val yes=r.op match {case "eq"=>x==r.value;case "ne"=>x!=r.value;case "lt"=>x<r.value;case "lte"=>x<=r.value;case "gt"=>x>r.value;case _=>x>=r.value}
      out(c.fanout+i)=if(r.op=="copy")x else if(yes)1d else 0d
    }}
    out.toVector
  }
  def completion(body: Json,cs: Vector[Allocation]): Json = {
    if(!body.hcursor.downField("cloneId").succeeded && !body.hcursor.downField("generation").succeeded)return body
    val id=text(body,"cloneId");val g=whole(field(body,"generation"),400)
    if(id.isEmpty)throw Fault(400,"cloneId and generation are required")
    val c=cs.find(_.id==id).getOrElse(throw Fault(404,"no live clone"))
    if(c.generation!=g)throw Fault(409,"stale clone generation")
    if(body.hcursor.downField("envelopeId").succeeded && field(body,"envelopeId")!=c.envelope.asJson)throw Fault(409,"clone envelope mismatch")
    if(body.hcursor.downField("region").succeeded) {
      val r=field(body,"region")
      if(field(r,"offset").asNumber.map(_.toDouble)!=Some(c.input.toDouble) || field(r,"length").asNumber.map(_.toDouble)!=Some(c.inputLength.toDouble))throw Fault(409,"clone input region mismatch")
    }
    val values=field(body,"values").asArray.getOrElse(throw Fault(400,"clone completion width or values invalid"))
    if(values.length!=c.inputLength || !values.forall(_.asNumber.exists(_.toDouble.isFinite)))throw Fault(400,"clone completion width or values invalid")
    body.deepMerge(Json.obj("sensorId"->s"clone-completion:${c.key}".asJson,"region"->Json.obj("offset"->c.input.asJson,"length"->c.inputLength.asJson),"triggerPush"->false.asJson,"active"->true.asJson))
  }
}
