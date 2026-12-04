package com.dwolla.redis

import cats.*
import cats.arrow.FunctionK
import cats.effect.*
import cats.syntax.all.*
import com.dwolla.redis.RedisCache.UpdateOrDeleteExistingRedisValueException
import com.dwolla.tracing.otel4s.ToAnyValue
import dev.profunktor.redis4cats.Redis
import dev.profunktor.redis4cats.data.RedisCodec
import dev.profunktor.redis4cats.effect.Log.NoOp.*
import dev.profunktor.redis4cats.effects.SetArgs
import munit.{AnyFixture, CatsEffectSuite}
import org.typelevel.otel4s.AnyValue
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.trace.TracerProvider

import java.nio.charset.StandardCharsets.UTF_8
import scala.concurrent.duration.*

/**
 * A compare-and-set compares values with `Eq[V]`, so a value type without
 * structural universal equality, such as `Array[Byte]`, matches when the
 * stored bytes equal the expected bytes, whatever array instance holds them.
 * Runs against a real Redis 7 in a container.
 */
class RedisByteArrayCompareAndSetSuite extends CatsEffectSuite {
  private implicit val tracerProvider: TracerProvider[IO] = TracerProvider.noop
  private implicit val meterProvider: MeterProvider[IO] = MeterProvider.noop

  private implicit val bytesEq: Eq[Array[Byte]] = Eq.instance(java.util.Arrays.equals(_, _))
  private implicit val bytesToAnyValue: ToAnyValue[Array[Byte]] =
    ToAnyValue.instance[Array[Byte]](bytes => AnyValue.string(new String(bytes, UTF_8)))

  private val redisClient = ResourceSuiteLocalFixture("redis-client", RedisCompareAndSetSuite.redisContainerClient)

  override def munitFixtures: Seq[AnyFixture[?]] = List(redisClient)

  private def bytes(s: String): Array[Byte] = s.getBytes(UTF_8)

  private val key = bytes("byte-array-key")

  private val byteCache: Resource[IO, RedisCache[IO, Array[Byte], Array[Byte]]] =
    IO(redisClient()).toResource
      .flatMap(Redis[IO].pooled(_, RedisCodec.Bytes))
      .evalMap(RedisCache.fromPool(_, FunctionK.id[IO]))

  private def withStoredValue[A](stored: String)(f: RedisCache[IO, Array[Byte], Array[Byte]] => IO[A]): IO[A] =
    byteCache.use { cache =>
      cache.del(key) >> cache.set(key, bytes(stored), SetArgs(None, None)) >> f(cache)
    }

  private def assertRejected(outcome: IO[Unit]): IO[Unit] =
    outcome.attempt.map {
      case Left(_: UpdateOrDeleteExistingRedisValueException[?, ?]) => ()
      case other => fail(s"expected a rejected compare-and-set but got $other")
    }

  test("updateExisting succeeds when the stored bytes equal the expected bytes held in a distinct array") {
    withStoredValue("original") { cache =>
      cache.updateExisting(key, bytes("original"))(bytes("updated"), 1.minute) >>
        cache.get(key).map(found => assertEquals(found.map(new String(_, UTF_8)), "updated".some))
    }
  }

  test("deleteExisting succeeds when the stored bytes equal the expected bytes held in a distinct array") {
    withStoredValue("original") { cache =>
      cache.deleteExisting(key, bytes("original")) >>
        cache.get(key).map(found => assertEquals(found.map(new String(_, UTF_8)), None))
    }
  }

  test("updateExisting is rejected, leaving the stored bytes, when they differ from the expected bytes") {
    withStoredValue("original") { cache =>
      assertRejected(cache.updateExisting(key, bytes("other"))(bytes("updated"), 1.minute)) >>
        cache.get(key).map(found => assertEquals(found.map(new String(_, UTF_8)), "original".some))
    }
  }

  test("deleteExisting is rejected, leaving the stored bytes, when they differ from the expected bytes") {
    withStoredValue("original") { cache =>
      assertRejected(cache.deleteExisting(key, bytes("other"))) >>
        cache.get(key).map(found => assertEquals(found.map(new String(_, UTF_8)), "original".some))
    }
  }
}
