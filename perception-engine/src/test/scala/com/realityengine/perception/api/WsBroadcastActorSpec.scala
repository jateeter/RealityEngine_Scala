package com.realityengine.perception.api

import akka.http.scaladsl.model.ws.Message
import akka.http.scaladsl.testkit.ScalatestRouteTest
import akka.stream.KillSwitches
import akka.stream.scaladsl.{Keep, Sink, Source}
import org.scalatest.concurrent.Eventually
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}
import org.scalatest.wordspec.AnyWordSpec

/** The PE builds a broadcast event only while a client is connected
  * (RealityEngine_CI#1167), so the /ws client count must follow connections
  * exactly: counted when a client's stream materializes, released when it ends,
  * and never counted for a flow that is built but never run (a GET on /ws that
  * is not an upgrade builds one).
  */
class WsBroadcastActorSpec extends AnyWordSpec with Matchers with ScalatestRouteTest with Eventually {

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(5, Seconds), interval = Span(20, Millis))

  "WsBroadcastActor.connectedClients" should {
    "count a client from connection to disconnection, and not count an unrun flow" in {
      val actor  = system.actorOf(WsBroadcastActor.props())
      val before = WsBroadcastActor.connectedClients.get()

      WsBroadcastActor.buildWsFlow(actor)
      WsBroadcastActor.connectedClients.get() shouldBe before

      val switch = Source.maybe[Message]
        .via(WsBroadcastActor.buildWsFlow(actor))
        .viaMat(KillSwitches.single)(Keep.right)
        .to(Sink.ignore)
        .run()
      eventually { WsBroadcastActor.connectedClients.get() shouldBe before + 1 }

      switch.shutdown()
      eventually { WsBroadcastActor.connectedClients.get() shouldBe before }
    }
  }
}
