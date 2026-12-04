package com.dwolla.redis

import cats.effect.*
import cats.syntax.all.*
import dev.profunktor.redis4cats.effects.SetArgs
import io.opentelemetry.api.trace.SpanKind
import io.opentelemetry.sdk.trace.data.SpanData
import munit.CatsEffectSuite
import org.typelevel.otel4s.AnyValue
import org.typelevel.otel4s.oteljava.testkit.trace.TracesTestkit
import org.typelevel.otel4s.semconv.attributes.DbAttributes
import org.typelevel.otel4s.trace.TracerProvider

import scala.concurrent.duration.*

/** [[LocalCache]]'s `cache` records the same spans as the Redis-backed [[RedisCache]]. */
class LocalCacheTracingSuite extends CatsEffectSuite {
  import RedisCacheTracingSuite.*

  private def spansFrom(f: RedisCache[IO, String, String] => IO[Any]): IO[List[SpanData]] =
    TracesTestkit.inMemory[IO]().use { testkit =>
      implicit val tracerProvider: TracerProvider[IO] = testkit.tracerProvider
      LocalCacheBuilder[IO, String, String].build().use(pool => f(pool.cache)) >> testkit.finishedSpans
    }

  test("each operation emits one client span named for the operation, with db.system.name redis and db.operation.name") {
    val key = "one-span-per-operation"
    spansFrom { cache =>
      cache.set(key, "original", SetArgs(None, None)) >>
        cache.get(key) >>
        cache.updateExisting(key, "original")("updated", 1.minute) >>
        cache.deleteExisting(key, "updated") >>
        cache.del(key)
    }.map { spans =>
      val operations = List("set", "get", "updateExisting", "deleteExisting", "del")
      assertEquals(spans.map(_.getName), operations)
      spans.zip(operations).foreach { case (span, operation) =>
        assertEquals(span.getKind, SpanKind.CLIENT, clue(operation))
        assertEquals(attributesOf(span).get(DbAttributes.DbSystemName).map(_.value), "redis".some, clue(operation))
        assertEquals(attributesOf(span).get(DbAttributes.DbOperationName).map(_.value), operation.some, clue(operation))
        assertEquals(eventNames(span).headOption, "connection acquired".some, clue(operation))
        assertEquals(anyValueOf(span, "com.dwolla.redis.key"), AnyValue.string(key).some, clue(operation))
      }
    }
  }

  test("each compare-and-set attempt records its outcome") {
    val key = "compare-and-set-attempts"
    spansFrom { cache =>
      cache.set(key, "the winner's value", SetArgs(None, None)) >>
        cache.updateExisting(key, "original")("the loser's value", 1.minute).attempt >>
        cache.deleteExisting(key, "the winner's value")
    }.map { spans =>
      assertEquals(spans.map(span => span.getName -> compareAndSetOutcomes(span)), List(
        "set" -> Nil,
        "updateExisting" -> List("value_mismatch"),
        "deleteExisting" -> List("committed"),
      ))
    }
  }
}
