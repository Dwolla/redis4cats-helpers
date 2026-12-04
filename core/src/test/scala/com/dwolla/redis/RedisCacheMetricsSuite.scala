package com.dwolla.redis

import cats.*
import cats.arrow.FunctionK
import cats.effect.*
import cats.effect.testkit.TestControl
import cats.syntax.all.*
import dev.profunktor.redis4cats.Redis
import dev.profunktor.redis4cats.data.RedisCodec
import dev.profunktor.redis4cats.effect.Log.NoOp.*
import dev.profunktor.redis4cats.effects.SetArgs
import dev.profunktor.redis4cats.tx.TransactionDiscarded
import io.opentelemetry.sdk.metrics.data.MetricData
import munit.{AnyFixture, CatsEffectSuite}
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.oteljava.AttributeConverters.*
import org.typelevel.otel4s.oteljava.testkit.metrics.MetricsTestkit
import org.typelevel.otel4s.semconv.attributes.{DbAttributes, ErrorAttributes}
import org.typelevel.otel4s.semconv.metrics.DbMetrics
import org.typelevel.otel4s.trace.TracerProvider
import org.typelevel.otel4s.Attributes

import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** The metrics [[RedisCache]] records, against a real Redis 7 in a container. */
class RedisCacheMetricsSuite extends CatsEffectSuite {
  import RedisCacheMetricsSuite.*

  private implicit val tracerProvider: TracerProvider[IO] = TracerProvider.noop

  private val redisClient = ResourceSuiteLocalFixture("redis-client", RedisCompareAndSetSuite.redisContainerClient)

  override def munitFixtures: Seq[AnyFixture[?]] = List(redisClient)

  private def connections: Resource[IO, RedisCache.Commands[IO, String, String]] =
    IO(redisClient()).toResource.flatMap(Redis[IO].fromClient(_, RedisCodec.Utf8))

  private def flushAll: IO[Unit] =
    IO(redisClient()).toResource.flatMap(Redis[IO].fromClient(_, RedisCodec.Utf8)).use(_.flushAll)

  /** Runs `f` with a recording `MeterProvider[IO]` and returns the metrics it recorded. */
  private def metricsFrom(f: MeterProvider[IO] => IO[Any]): IO[List[MetricData]] =
    MetricsTestkit.inMemory[IO]().use { testkit =>
      f(testkit.meterProvider) >> testkit.collectMetrics
    }

  test("each operation records one duration with its operation name") {
    val key = "one-duration-per-operation"
    for {
      _ <- flushAll
      metrics <- metricsFrom { implicit meterProvider =>
        RedisCache(connections, FunctionK.id[IO]).flatMap { cache =>
          cache.set(key, "original", SetArgs(None, None)) >>
            cache.get(key) >>
            cache.updateExisting(key, "original")("updated", 1.minute) >>
            cache.deleteExisting(key, "updated") >>
            cache.del(key)
        }
      }
    } yield {
      val duration = durationOf(metrics)
      assertEquals(duration.getInstrumentationScopeInfo.getName, "com.dwolla.redis")
      assertEquals(duration.getUnit, "s")
      val points = duration.getHistogramData.getPoints.asScala.toList
      points.foreach { point =>
        assertEquals(point.getBoundaries.asScala.toList.map(_.doubleValue), ExpectedBoundaries)
        assertEquals(point.getCount, 1L, clue(point.getAttributes))
        assert(point.getSum >= 0.0, clue(point.getSum))
      }
      assertEquals(
        points.map(_.getAttributes.toScala).toSet,
        List("set", "get", "updateExisting", "deleteExisting", "del").map { operation =>
          Attributes(DbAttributes.DbSystemName("redis"), DbAttributes.DbOperationName(operation))
        }.toSet,
      )
    }
  }

  test("a rejected compare-and-set records error.type on its duration and a value_mismatch attempt") {
    val key = "rejected-compare-and-set"
    for {
      _ <- flushAll
      metrics <- metricsFrom { implicit meterProvider =>
        RedisCache(connections, FunctionK.id[IO]).flatMap { cache =>
          cache.set(key, "stored", SetArgs(None, None)) >>
            cache.updateExisting(key, "expected")("replacement", 1.minute).attempt.flatMap {
              case Left(_: RedisCache.UpdateOrDeleteExistingRedisValueException[?, ?]) => IO.unit
              case other => IO(fail(s"expected the update to be rejected, got $other"))
            }
        }
      }
    } yield {
      val rejected = durationPoints(metrics).find(_.get(DbAttributes.DbOperationName).map(_.value).contains("updateExisting"))
        .getOrElse(fail("no updateExisting duration recorded"))
      assertEquals(
        rejected.get(ErrorAttributes.ErrorType).map(_.value),
        classOf[RedisCache.UpdateOrDeleteExistingRedisValueException[?, ?]].getName.some,
      )
      val successful = durationPoints(metrics).find(_.get(DbAttributes.DbOperationName).map(_.value).contains("set"))
        .getOrElse(fail("no set duration recorded"))
      assertEquals(successful.get(ErrorAttributes.ErrorType), None)
      assertEquals(attempts(metrics), Map(("updateExisting", "value_mismatch") -> 1L))
    }
  }

  test("a retried discard counts each attempt") {
    val key = "retried-discard"
    connections.use { otherWriter =>
      connections.use { sharedConnection =>
        // WATCH the key on the cache's connection, then touch it from another writer,
        // so the first attempt's EXEC is discarded and the retry commits.
        val discardsTheFirstAttempt: IO ~> IO = new (IO ~> IO) {
          override def apply[A](attempt: IO[A]): IO[A] =
            sharedConnection.watch(key) >> otherWriter.set(key, "original") >>
              attempt.recoverWith { case TransactionDiscarded => attempt }
        }

        for {
          _ <- flushAll
          metrics <- metricsFrom { implicit meterProvider =>
            RedisCache(sharedConnection.pure[Resource[IO, *]], discardsTheFirstAttempt)
              .flatMap(_.updateExisting(key, "original")("updated", 1.minute))
          }
        } yield {
          assertEquals(
            attempts(metrics),
            Map(("updateExisting", "transaction_discarded") -> 1L, ("updateExisting", "committed") -> 1L),
          )
          assertEquals(durationCounts(metrics), List(1L))
        }
      }
    }
  }

  test("a failing connection acquisition records error.type on its duration") {
    val acquisitionFailure = new ConnectionUnavailable
    metricsFrom { implicit meterProvider =>
      RedisCache(acquisitionFailure.raiseError[Resource[IO, *], RedisCache.Commands[IO, String, String]], FunctionK.id[IO])
        .flatMap(_.get("unreachable-key").attempt)
        .map(assertEquals(_, Left(acquisitionFailure)))
    }.map { metrics =>
      assertEquals(
        durationPoints(metrics).map(_.get(ErrorAttributes.ErrorType).map(_.value)),
        List(classOf[ConnectionUnavailable].getName.some),
      )
    }
  }

  test("a canceled operation still records its duration, with error.type canceled") {
    TestControl.executeEmbed {
      metricsFrom { implicit meterProvider =>
        RedisCache(IO.never[RedisCache.Commands[IO, String, String]].toResource, FunctionK.id[IO])
          .flatMap(_.get("never-acquired").timeoutTo(10.millis, IO.unit))
      }
    }.map { metrics =>
      assertEquals(
        durationPoints(metrics).map(_.get(ErrorAttributes.ErrorType).map(_.value)),
        List("canceled".some),
      )
    }
  }

  test("the inlined metric name, unit and description equal otel4s-semconv-metrics' DbMetrics.ClientOperationDuration") {
    assertEquals(RedisCacheInstrumentation.OperationDurationName, DbMetrics.ClientOperationDuration.name)
    assertEquals(RedisCacheInstrumentation.OperationDurationUnit, DbMetrics.ClientOperationDuration.unit)
    assertEquals(RedisCacheInstrumentation.OperationDurationDescription, DbMetrics.ClientOperationDuration.description)
  }
}

object RedisCacheMetricsSuite {
  final class ConnectionUnavailable extends RuntimeException("no connection available")

  /** The advisory bucket boundaries OpenTelemetry's database semantic conventions give `db.client.operation.duration`. */
  val ExpectedBoundaries: List[Double] =
    List(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0)

  def durationOf(metrics: List[MetricData]): MetricData =
    metrics.find(_.getName == "db.client.operation.duration")
      .getOrElse(sys.error(s"no duration histogram among ${metrics.map(_.getName)}"))

  def durationPoints(metrics: List[MetricData]): List[Attributes] =
    durationOf(metrics).getHistogramData.getPoints.asScala.toList.map(_.getAttributes.toScala)

  /** How many durations each recorded point of the duration histogram holds. */
  def durationCounts(metrics: List[MetricData]): List[Long] =
    durationOf(metrics).getHistogramData.getPoints.asScala.toList.map(_.getCount)

  /** Compare-and-set attempts by (operation, outcome). */
  def attempts(metrics: List[MetricData]): Map[(String, String), Long] =
    metrics.find(_.getName == "com.dwolla.redis.compare_and_set.attempts").toList.flatMap { metric =>
      assertUnit(metric)
      metric.getLongSumData.getPoints.asScala.toList.map { point =>
        val attributes = point.getAttributes.toScala
        def string(key: String): String = attributes.get[String](key).map(_.value).getOrElse(sys.error(s"missing $key in $attributes"))
        (string("db.operation.name"), string("com.dwolla.redis.compare_and_set.outcome")) -> point.getValue
      }
    }.toMap

  private def assertUnit(metric: MetricData): Unit =
    if (metric.getUnit != "{attempt}") sys.error(s"unexpected unit ${metric.getUnit}")
}
