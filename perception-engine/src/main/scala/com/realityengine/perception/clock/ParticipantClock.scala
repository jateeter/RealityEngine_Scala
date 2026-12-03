package com.realityengine.perception.clock

import akka.http.scaladsl.model.StatusCodes
import akka.http.scaladsl.model.headers.RawHeader
import akka.http.scaladsl.server.Directives._
import akka.http.scaladsl.server.{MalformedRequestContentRejection, RejectionHandler, Route}
import de.heikoseeberger.akkahttpcirce.FailFastCirceSupport._
import io.circe.Json
import sttp.client3.{DelegateSttpBackend, Identity, Request, Response, SttpBackend}
import sttp.capabilities.Effect

/**
 * The PE's participant clock on its HTTP boundaries (RealityEngine_CI#600;
 * SURFACE_SPEC.md "The instance clock"), the same rules as the RE's:
 *
 *  - Server: every request is a receive, applied before it is handled --
 *    max(local, received) + 1 with an RE-Clock header, + 1 without -- and a
 *    malformed or repeated header is refused with 400 (still a receive). Every
 *    response, a rejection turned into one included, is a send stamped RE-Clock.
 *  - Client: every call to an internal peer is a send (stamped RE-Clock) and
 *    its response a receive. An external party is never stamped: the clock
 *    crosses the local integration boundaries only.
 *
 * The clock is the PE's own (PE_INSTANCE_UUID), booted once in PerceptionMain;
 * until then a minted, unpersisted one stands in (tests).
 */
object ParticipantClock {
  @volatile private var booted: InstanceClock = InstanceClock.minted()
  @volatile private var lastPush: (Long, Long) = (0L, 0L)

  def use(clock: InstanceClock): Unit = {
    booted = clock
    lastPush = (clock.lamport, clock.commit)
  }
  def clock: InstanceClock = booted

  /** A completed push is the PE's commit. */
  def commitPush(): Unit = { lastPush = booted.commitStep() }

  /** {instance, lamport, commit, step} at the newest completed push. */
  def json(step: Long): Json = Json.obj(
    "instance" -> Json.fromString(booted.instance),
    "lamport"  -> Json.fromLong(lastPush._1),
    "commit"   -> Json.fromLong(lastPush._2),
    "step"     -> Json.fromLong(step),
    "headers"  -> {
      val (received, missing, rejected) = booted.headerCounts
      Json.obj("received" -> Json.fromLong(received), "missing" -> Json.fromLong(missing), "rejected" -> Json.fromLong(rejected))
    })

  /** `clock` on a message the PE stores or forwards: a tick, as {instance, lamport}. */
  def event(): Json = {
    val c = booted
    Json.obj("instance" -> Json.fromString(c.instance), "lamport" -> Json.fromLong(c.send()))
  }

  /** A completion's causedBy: the dispatch's clock when `own` has it (the PE's
    * own record wins), else the sender's well-formed echo, else null. */
  def causedBy(own: Option[Json], echo: Option[Json]): Json =
    own.filter(_.isObject).orElse(echo.flatMap { e =>
      for {
        instance <- e.hcursor.get[String]("instance").toOption if InstanceClock.canonicalUuid(instance) && instance == instance.toLowerCase
        lamport  <- e.hcursor.get[Long]("lamport").toOption if lamport >= 0 && lamport <= InstanceClock.MaxLamport
      } yield Json.obj("instance" -> Json.fromString(instance), "lamport" -> Json.fromLong(lamport))
    }).getOrElse(Json.Null)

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

  /** The server half, around every route. */
  def directive(inner: Route): Route = extractRequest { request =>
    val c      = booted
    val values = request.headers.filter(_.lowercaseName == "re-clock").map(_.value)
    val stamp  = mapResponseHeaders(_ :+ RawHeader("RE-Clock", c.header(c.send())))
    values match {
      case Seq() =>
        c.countHeader(InstanceClock.HeaderMissing); c.receive(None)
        stamp(handleRejections(rejections)(inner))
      case Seq(one) if InstanceClock.parseHeader(one).isDefined =>
        c.countHeader(InstanceClock.HeaderReceived); c.receive(InstanceClock.parseHeader(one))
        stamp(handleRejections(rejections)(inner))
      case _ =>
        c.countHeader(InstanceClock.HeaderRejected); c.receive(None)
        stamp(complete(StatusCodes.BadRequest, Json.obj("error" -> Json.fromString("malformed RE-Clock header"))))
    }
  }

  /** The client half: `delegate` with every call to an internal peer clocked.
    * `internal` decides which hosts are internal peers. */
  def backend[P](delegate: SttpBackend[Identity, P], internal: String => Boolean): SttpBackend[Identity, P] =
    new DelegateSttpBackend[Identity, P](delegate) {
      override def send[T, R >: P with Effect[Identity]](request: Request[T, R]): Identity[Response[T]] = {
        val c = booted
        if (!request.uri.host.exists(internal)) delegate.send(request)
        else {
          val response = delegate.send(request.header("RE-Clock", c.header(c.send()), replaceExisting = true))
          c.receive(response.header("RE-Clock").flatMap(InstanceClock.parseHeader))
          response
        }
      }
    }
}
