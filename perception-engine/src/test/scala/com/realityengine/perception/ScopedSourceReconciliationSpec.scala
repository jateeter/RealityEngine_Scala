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

  private def expected(pe: PerceptionEngine, id: String): Json = {
    val actual=pe.reported(pe.getSource(id).get).asJson
    val fields=Vector("id","sensorId","name","type","origin","ttlMs","region","lastUpdated","lastValue")
    Json.obj(fields.map(k=>k->actual.hcursor.downField(k).focus.get):_*)
  }
  private def owned = SensorSourceConfig("owned","original",Region(2,1),false,"owned",Vector(.5),Some(System.currentTimeMillis()-1000),10,Some("mqtt"))

  it should "refuse paused overlap, sensor alias and current OSRE without mutation" in {
    for (conflict <- Vector("overlap","alias","osre")) {
      val pe=new PerceptionEngine(8);pe.addSource(owned)
      pe.updateFromPerceptualSpace(Vector(0,0,.5,0,0,0,.375,0))
      conflict match {
        case "overlap" => pe.addSource(owned.copy(id="foreign",sensorId="foreign",active=false))
        case "alias" => pe.addSource(owned.copy(id="foreign",region=Region(6,1),active=false))
        case _ => pe.setOsreFoldCells(Map(2 -> ("foreign-machine","sum")))
      }
      val before=pe.getSources.map(_.asJson);val vector=pe.assembleVector()
      pe.reconcileExpiredSource("owned",expected(pe,"owned")) shouldBe None
      pe.getSources.map(_.asJson) shouldBe before
      pe.assembleVector() shouldBe vector
    }
  }

  it should "allow an empty foreign interval but refuse empty attribution" in {
    val pe=new PerceptionEngine(8)
    pe.addSource(owned.copy(region=Region(2,3)))
    pe.addSource(owned.copy(id="foreign",sensorId="foreign",region=Region(3,0)))
    pe.reconcileExpiredSource("owned",expected(pe,"owned")).isDefined shouldBe true
    for (origin <- Vector(None,Some(""))) {
      val other=new PerceptionEngine(8);other.addSource(owned.copy(origin=origin))
      // Missing origin must still fail closed; supply the required ninth key.
      val actual=other.reported(other.getSource("owned").get).asJson
      val fields=Vector("id","sensorId","name","type","origin","ttlMs","region","lastUpdated","lastValue")
      val snapshot=Json.obj(fields.map(k=>k->actual.hcursor.downField(k).focus.getOrElse(Json.Null)):_*)
      other.reconcileExpiredSource("owned",snapshot) shouldBe None
    }
  }

  it should "publish a reply vector and ownership atomically against retirement" in {
    import java.util.concurrent.{CountDownLatch,TimeUnit}
    import java.util.concurrent.atomic.AtomicReference
    val adopted=new CountDownLatch(1);val release=new CountDownLatch(1)
    val started=new CountDownLatch(1);val finished=new CountDownLatch(1)
    val error=new AtomicReference[Throwable]()
    val pe=new PerceptionEngine(8) {
      override def updateFromPerceptualSpace(ps: Vector[Double]): Unit = {
        super.updateFromPerceptualSpace(ps)
        adopted.countDown()
        if (!release.await(5,TimeUnit.SECONDS)) throw new IllegalStateException("test release timed out")
      }
    }
    pe.addSource(owned)
    val snapshot=expected(pe,"owned")
    val result=new AtomicReference[Option[SourceConfig]]()
    val publish=new Thread(() => try pe.publishReply(Vector(0,0,.75,0,0,0,0,0),Map(2 -> ("foreign-machine","sum"))) catch {case t:Throwable=>error.set(t)})
    val retire=new Thread(() => {started.countDown();try result.set(pe.reconcileExpiredSource("owned",snapshot)) catch {case t:Throwable=>error.set(t)} finally finished.countDown()})
    publish.start()
    try {
      adopted.await(5,TimeUnit.SECONDS) shouldBe true
      retire.start();started.await(5,TimeUnit.SECONDS) shouldBe true
      finished.await(100,TimeUnit.MILLISECONDS) shouldBe false
    } finally {release.countDown();publish.join(5000);retire.join(5000)}
    publish.isAlive shouldBe false;retire.isAlive shouldBe false
    error.get() shouldBe null
    result.get() shouldBe None
    pe.assembleVector()(2) shouldBe .75
  }
}
