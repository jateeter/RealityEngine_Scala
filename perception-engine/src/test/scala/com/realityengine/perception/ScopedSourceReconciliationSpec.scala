package com.realityengine.perception

import io.circe.Json
import com.realityengine.perception.engine.PerceptionEngine
import com.realityengine.perception.models._
import com.realityengine.perception.models.PerceptionJsonCodecs._
import io.circe.syntax._
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class ScopedSourceReconciliationSpec extends AnyFlatSpec with Matchers {
  "Source retirement" should "fence a late reply while preserving foreign cached cells" in {
    val pe=new PerceptionEngine(8)
    val source=SensorSourceConfig("owned","original",Region(0,1),false,"owned",Vector(.5),Some(System.currentTimeMillis()-1000),10,Some("mqtt"))
    pe.addSource(source)
    pe.globalStep=37
    pe.updateFromPerceptualSpace(Vector(.5,0,.75,.375,0,0,0,0))
    val actual=pe.reported(pe.getSource("owned").get).asJson
    val fields=Vector("id","sensorId","name","type","origin","ttlMs","region","lastUpdated","lastValue")
    val expected=Json.obj(fields.map(k=>k->actual.hcursor.downField(k).focus.get):_*)
    pe.reconcileExpiredSource("owned",expected.deepMerge(Json.obj("name"->Json.fromString("replacement")))) shouldBe None
    pe.reconcileExpiredSource("owned",expected).isDefined shouldBe true
    pe.updateFromPerceptualSpace(Vector(.5,0,.75,.375,0,0,0,0))
    pe.globalStep shouldBe 37
    pe.assembleVector().take(4) shouldBe Vector(0,0,.75,.375)
    pe.updateSensorValue("owned",Vector(.625)) shouldBe true
    pe.assembleVector()(0) shouldBe .625
    pe.reconcileExpiredSource("owned",expected) shouldBe None
  }
}
