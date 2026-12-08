package com.dwolla.redis

import cats.*
import cats.arrow.FunctionK
import cats.effect.*
import cats.effect.testkit.TestControl
import cats.syntax.all.*
import com.dwolla.tracing.otel4s.ToAnyValue
import dev.profunktor.redis4cats.Redis
import dev.profunktor.redis4cats.codecs.Codecs
import dev.profunktor.redis4cats.codecs.splits.SplitEpi
import dev.profunktor.redis4cats.data.RedisCodec
import dev.profunktor.redis4cats.effect.Log.NoOp.*
import dev.profunktor.redis4cats.effects.SetArgs
import dev.profunktor.redis4cats.tx.TransactionDiscarded
import io.opentelemetry.api.trace.{SpanKind, StatusCode}
import io.opentelemetry.sdk.trace.data.SpanData
import munit.{AnyFixture, CatsEffectSuite, ScalaCheckEffectSuite}
import org.scalacheck.Gen
import org.scalacheck.effect.PropF.forAllNoShrinkF
import org.typelevel.otel4s.oteljava.AttributeConverters.*
import org.typelevel.otel4s.oteljava.testkit.trace.TracesTestkit
import org.typelevel.otel4s.semconv.attributes.{DbAttributes, ErrorAttributes}
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.trace.TracerProvider
import org.typelevel.otel4s.{AnyValue, Attributes}

import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** The spans [[RedisCache]] records, against a real Redis 7 in a container. */
class RedisCacheTracingSuite extends CatsEffectSuite with ScalaCheckEffectSuite {
  import RedisCacheTracingSuite.*

  private implicit val meterProvider: MeterProvider[IO] = MeterProvider.noop

  private val redisClient = ResourceSuiteLocalFixture("redis-client", RedisCompareAndSetSuite.redisContainerClient)

  override def munitFixtures: Seq[AnyFixture[?]] = List(redisClient)

  override protected def scalaCheckInitialSeed: String = CompareAndSetSuite.FixedSeed.toBase64

  private def connections[V](codec: RedisCodec[String, V]): Resource[IO, RedisCache.Commands[IO, String, V]] =
    IO(redisClient()).toResource.flatMap(Redis[IO].fromClient(_, codec))

  private def flushAll: IO[Unit] =
    IO(redisClient()).toResource.flatMap(Redis[IO].fromClient(_, RedisCodec.Utf8)).use(_.flushAll)

  /** Runs `f` with a recording `TracerProvider[IO]` and returns the spans it finished, in the order they ended. */
  private def spansFrom(f: TracerProvider[IO] => IO[Any]): IO[List[SpanData]] =
    TracesTestkit.inMemory[IO]().use { testkit =>
      f(testkit.tracerProvider) >> testkit.finishedSpans
    }

  private def stringCache(redactionStrategy: RedactionStrategy)
                         (implicit tracerProvider: TracerProvider[IO]): IO[RedisCache[IO, String, String]] =
    RedisCache(connections(RedisCodec.Utf8), FunctionK.id[IO], redactionStrategy)

  test("each operation emits one client span named for the operation, with db.system.name redis and db.operation.name") {
    val key = "one-span-per-operation"
    for {
      _ <- flushAll
      spans <- spansFrom { implicit tracerProvider =>
        RedisCache(connections(RedisCodec.Utf8), FunctionK.id[IO]).flatMap { cache =>
          cache.set(key, "original", SetArgs(None, None)) >>
            cache.get(key) >>
            cache.updateExisting(key, "original")("updated", 1.minute) >>
            cache.deleteExisting(key, "updated") >>
            cache.del(key)
        }
      }
    } yield {
      val operations = List("set", "get", "updateExisting", "deleteExisting", "del")
      assertEquals(spans.map(_.getName), operations)
      spans.zip(operations).foreach { case (span, operation) =>
        assertEquals(span.getKind, SpanKind.CLIENT, clue(operation))
        assertEquals(span.getInstrumentationScopeInfo.getName, "com.dwolla.redis", clue(operation))
        assertEquals(attributesOf(span).get(DbAttributes.DbSystemName).map(_.value), "redis".some, clue(operation))
        assertEquals(attributesOf(span).get(DbAttributes.DbOperationName).map(_.value), operation.some, clue(operation))
        assertEquals(eventNames(span).headOption, "connection acquired".some, clue(operation))
        assertEquals(anyValueOf(span, "com.dwolla.redis.key"), AnyValue.string(key).some, clue(operation))
      }
    }
  }

  test("a rejected compare-and-set names its operation as its span does") {
    val key = "rejection-names-its-span"
    for {
      _ <- flushAll
      rejections <- Ref.of[IO, List[Throwable]](Nil)
      spans <- spansFrom { implicit tracerProvider =>
        stringCache(RedactionStrategy.OptIn).flatMap { cache =>
          List(
            cache.updateExisting(key, "missing")("new", 1.minute),
            cache.deleteExisting(key, "missing"),
          ).traverse_(_.attempt.flatMap(_.swap.toOption.traverse_(e => rejections.update(_ :+ e))))
        }
      }
      exceptions <- rejections.get
    } yield {
      val operations = exceptions.map {
        case e: RedisCache.UpdateOrDeleteExistingRedisValueException[?, ?] => e.operation
        case other => fail(s"expected a rejection, got $other")
      }
      assertEquals(operations, List(CompareAndSetOperation.updateExisting, CompareAndSetOperation.deleteExisting))
      assertEquals(
        spans.map(span => (span.getName, attributesOf(span).get(DbAttributes.DbOperationName).map(_.value))),
        operations.map(operation => (operation.name, operation.name.some)),
      )
    }
  }

  test("set and updateExisting record values through ToAnyValue under OptIn") {
    val key = "values-through-ToAnyValue"
    val codec = Codecs.derive(RedisCodec.Utf8, SplitEpi[String, PrefixedValue](PrefixedValue(_), _.raw))
    for {
      _ <- flushAll
      spans <- spansFrom { implicit tracerProvider =>
        RedisCache(connections(codec), FunctionK.id[IO]).flatMap { cache =>
          cache.set(key, PrefixedValue("original"), SetArgs(None, None)) >>
            cache.updateExisting(key, PrefixedValue("original"))(PrefixedValue("new"), 1500.millis)
        }
      }
    } yield {
      val (set, updateExisting) = spans match {
        case List(set, updateExisting) => (set, updateExisting)
        case other => fail(s"expected set and updateExisting spans, got ${other.map(_.getName)}")
      }
      assertEquals(anyValueOf(set, "com.dwolla.redis.value"), AnyValue.string("v:original").some)
      assertEquals(anyValueOf(updateExisting, "com.dwolla.redis.expected_value"), AnyValue.string("v:original").some)
      assertEquals(anyValueOf(updateExisting, "com.dwolla.redis.new_value"), AnyValue.string("v:new").some)
      assertEquals(anyValueOf(updateExisting, "com.dwolla.redis.expires_in_ms"), AnyValue.long(1500L).some)
    }
  }

  test("under All, no attribute or event anywhere contains a raw value, and the key is still recorded") {
    val key = "key-under-redaction"
    forAllNoShrinkF(alphanumericValueGen, alphanumericValueGen) { (original, replacement) =>
      for {
        _ <- flushAll
        spans <- spansFrom { implicit tracerProvider =>
          stringCache(RedactionStrategy.All).flatMap { cache =>
            cache.set(key, original, SetArgs(None, None)) >>
              cache.get(key) >>
              cache.updateExisting(key, original)(replacement, 1.minute) >>
              cache.deleteExisting(key, replacement)
          }
        }
      } yield {
        assertEquals(spans.map(_.getName), List("set", "get", "updateExisting", "deleteExisting"))
        spans.foreach { span =>
          recordedText(span).foreach { text =>
            assert(!text.contains(original) && !text.contains(replacement), clue((span.getName, text, original, replacement)))
          }
          assertEquals(anyValueOf(span, "com.dwolla.redis.key"), AnyValue.string(key).some, clue(span.getName))
        }
      }
    }
  }

  test("under All, a rejected updateExisting leaks no raw value into its span, its exception event, or the exception message, and still shows the key") {
    val key = "key-under-redaction-mismatch"
    forAllNoShrinkF(alphanumericValueGen, alphanumericValueGen, alphanumericValueGen) { (stored, expected, replacement) =>
      for {
        _ <- flushAll
        rejection <- Deferred[IO, Throwable]
        spans <- spansFrom { implicit tracerProvider =>
          stringCache(RedactionStrategy.All).flatMap { cache =>
            cache.set(key, stored, SetArgs(None, None)) >>
              cache.updateExisting(key, expected)(replacement, 1.minute).attempt.flatMap {
                case Left(e) => rejection.complete(e).void
                case Right(()) => IO(fail("expected the update to be rejected"))
              }
          }
        }
        exception <- rejection.get
      } yield {
        val rejected = spans.find(_.getName == "updateExisting").getOrElse(fail(s"no updateExisting span in ${spans.map(_.getName)}"))
        assert(eventNames(rejected).contains("exception"), clue(eventNames(rejected)))
        val rawValues = List(stored, expected, replacement).distinct
        (exception.getMessage :: recordedText(rejected)).foreach { text =>
          rawValues.foreach(raw => assert(!text.contains(raw), clue((text, raw))))
        }
        assertEquals(anyValueOf(rejected, "com.dwolla.redis.key"), AnyValue.string(key).some)
        assert(exception.getMessage.contains(key), clue(exception.getMessage))
      }
    }
  }

  test("get records found=false and no value attribute for a missing key") {
    for {
      _ <- flushAll
      spans <- spansFrom { implicit tracerProvider =>
        stringCache(RedactionStrategy.OptIn).flatMap(_.get("missing-key"))
      }
    } yield {
      val span = onlySpan(spans)
      assertEquals(attributesOf(span).get[Boolean]("com.dwolla.redis.found").map(_.value), false.some)
      assertEquals(anyValueOf(span, "com.dwolla.redis.value"), None)
    }
  }

  test("a compare-and-set that loses a race records a value_mismatch attempt event, and a retried discard records transaction_discarded then the final outcome") {
    val key = "compare-and-set-attempts"
    connections(RedisCodec.Utf8).use { otherWriter =>
      connections(RedisCodec.Utf8).use { sharedConnection =>
        // The policy WATCHes the key on the cache's connection and then has another
        // writer touch it, so the first attempt's EXEC is discarded and the retry commits.
        val discardsTheFirstAttempt: IO ~> IO = new (IO ~> IO) {
          override def apply[A](attempt: IO[A]): IO[A] =
            sharedConnection.watch(key) >> otherWriter.set(key, "original") >>
              attempt.recoverWith { case TransactionDiscarded => attempt }
        }

        for {
          _ <- flushAll
          spans <- spansFrom { implicit tracerProvider =>
            for {
              losesTheRace <- RedisCache(sharedConnection.pure[Resource[IO, *]], FunctionK.id[IO])
              retriesTheDiscard <- RedisCache(sharedConnection.pure[Resource[IO, *]], discardsTheFirstAttempt)
              _ <- otherWriter.set(key, "the winner's value")
              lost <- losesTheRace.updateExisting(key, "original")("the loser's value", 1.minute).attempt
              _ <- otherWriter.set(key, "original")
              _ <- retriesTheDiscard.updateExisting(key, "original")("updated", 1.minute)
            } yield assert(lost.isLeft, clue(lost))
          }
        } yield {
          val (lost, retried) = spans match {
            case List(lost, retried) => (lost, retried)
            case other => fail(s"expected two updateExisting spans, got ${other.map(_.getName)}")
          }
          assertEquals(compareAndSetOutcomes(lost), List("value_mismatch"))
          assertEquals(compareAndSetOutcomes(retried), List("transaction_discarded", "committed"))
        }
      }
    }
  }

  test("a failing connection acquisition fails the operation and records the error with error.type") {
    val acquisitionFailure = new ConnectionUnavailable
    for {
      spans <- spansFrom { implicit tracerProvider =>
        RedisCache(acquisitionFailure.raiseError[Resource[IO, *], RedisCache.Commands[IO, String, String]], FunctionK.id[IO])
          .flatMap(_.get("unreachable-key").attempt)
          .map(assertEquals(_, Left(acquisitionFailure)))
      }
    } yield {
      val span = onlySpan(spans)
      assertEquals(span.getStatus.getStatusCode, StatusCode.ERROR)
      assertEquals(attributesOf(span).get(ErrorAttributes.ErrorType).map(_.value), classOf[ConnectionUnavailable].getName.some)
      assertEquals(eventNames(span), List("exception"))
    }
  }

  test("a canceled operation's span records error.type canceled, as its duration metric does") {
    TestControl.executeEmbed {
      spansFrom { implicit tracerProvider =>
        RedisCache(IO.never[RedisCache.Commands[IO, String, String]].toResource, FunctionK.id[IO])
          .flatMap(_.get("never-acquired").timeoutTo(10.millis, IO.unit))
      }
    }.map { spans =>
      val span = onlySpan(spans)
      assertEquals(span.getStatus.getStatusCode, StatusCode.ERROR)
      assertEquals(attributesOf(span).get(ErrorAttributes.ErrorType).map(_.value), RedisCacheInstrumentation.CanceledErrorType.some)
    }
  }

  test("an updateExisting rejected for its expiresIn still records its key and values") {
    val key = "rejected-expires-in"
    for {
      spans <- spansFrom { implicit tracerProvider =>
        stringCache(RedactionStrategy.OptIn)
          .flatMap(_.updateExisting(key, "original")("updated", Duration.Zero).attempt)
          .map(result => assert(result.left.exists(_.isInstanceOf[IllegalArgumentException]), clue(result)))
      }
    } yield {
      val span = onlySpan(spans)
      assertEquals(anyValueOf(span, "com.dwolla.redis.key"), AnyValue.string(key).some)
      assertEquals(anyValueOf(span, "com.dwolla.redis.expected_value"), AnyValue.string("original").some)
      assertEquals(anyValueOf(span, "com.dwolla.redis.new_value"), AnyValue.string("updated").some)
      assertEquals(attributesOf(span).get(ErrorAttributes.ErrorType).map(_.value), classOf[IllegalArgumentException].getName.some)
    }
  }

  private def onlySpan(spans: List[SpanData]): SpanData =
    spans match {
      case List(only) => only
      case other => fail(s"expected exactly one span, got ${other.map(_.getName)}")
    }
}

object RedisCacheTracingSuite {
  /** A value type whose recorded form differs from its stored form, so a test can tell which one a span recorded. */
  final case class PrefixedValue(raw: String)

  object PrefixedValue {
    implicit val prefixedValueEq: Eq[PrefixedValue] = Eq.by(_.raw)

    implicit val prefixedValueToAnyValue: ToAnyValue[PrefixedValue] =
      ToAnyValue.instance[PrefixedValue](v => AnyValue.string("v:" + v.raw))
  }

  final class ConnectionUnavailable extends RuntimeException("no connection available")

  val alphanumericValueGen: Gen[String] =
    Gen.choose(8, 32).flatMap(Gen.stringOfN(_, Gen.alphaNumChar))

  def attributesOf(span: SpanData): Attributes =
    span.getAttributes.toScala

  def eventNames(span: SpanData): List[String] =
    span.getEvents.asScala.toList.map(_.getName)

  /**
   * The attribute named `name`, as an `AnyValue`. The OpenTelemetry Java SDK
   * records an `AnyValue` scalar as an ordinary typed attribute, so the
   * attribute is found by name whatever type it arrived as.
   */
  def anyValueOf(span: SpanData, name: String): Option[AnyValue] = {
    val attributes = attributesOf(span)
    attributes.get[AnyValue](name).map(_.value)
      .orElse(attributes.get[String](name).map(a => AnyValue.string(a.value)))
      .orElse(attributes.get[Long](name).map(a => AnyValue.long(a.value)))
      .orElse(attributes.get[Boolean](name).map(a => AnyValue.boolean(a.value)))
      .orElse(attributes.get[Double](name).map(a => AnyValue.double(a.value)))
  }

  def compareAndSetOutcomes(span: SpanData): List[String] =
    span.getEvents.asScala.toList
      .filter(_.getName == "compare-and-set attempt")
      .flatMap(event => event.getAttributes.toScala.get[String]("com.dwolla.redis.compare_and_set.outcome").map(_.value).toList)

  /** Every string a span records: its name, its attributes, and its events' names and attributes. */
  def recordedText(span: SpanData): List[String] = {
    def renderAll(attributes: io.opentelemetry.api.common.Attributes): List[String] =
      attributes.asMap.asScala.toList.flatMap { case (k, v) => List(k.getKey, String.valueOf(v)) }

    span.getName ::
      renderAll(span.getAttributes) ++
      span.getEvents.asScala.toList.flatMap(event => event.getName :: renderAll(event.getAttributes))
  }
}
