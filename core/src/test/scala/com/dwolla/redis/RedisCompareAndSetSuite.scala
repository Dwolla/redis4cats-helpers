package com.dwolla.redis

import cats.*
import cats.arrow.FunctionK
import cats.effect.*
import cats.syntax.all.*
import com.dimafeng.testcontainers.GenericContainer
import dev.profunktor.redis4cats.Redis
import dev.profunktor.redis4cats.connection.RedisClient
import dev.profunktor.redis4cats.data.RedisCodec
import dev.profunktor.redis4cats.effect.Log.NoOp.*
import dev.profunktor.redis4cats.effects.SetArgs
import munit.AnyFixture
import org.testcontainers.containers.wait.strategy.Wait
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.trace.TracerProvider

import scala.concurrent.duration.*

/** The compare-and-set contract, against a real Redis 7 in a container. */
class RedisCompareAndSetSuite extends CompareAndSetSuite {
  import CompareAndSetSuite.*
  import RedisCompareAndSetSuite.*

  private implicit val tracerProvider: TracerProvider[IO] = TracerProvider.noop
  private implicit val meterProvider: MeterProvider[IO] = MeterProvider.noop

  private val redisClient = ResourceSuiteLocalFixture("redis-client", redisContainerClient)

  override def munitFixtures: Seq[AnyFixture[?]] = List(redisClient)

  /** A cache over its own connection pool, released with the resource. */
  private def pooledRedisCache(transactionalRetryPolicy: IO ~> IO): Resource[IO, RedisCache[IO, String, String]] =
    IO(redisClient()).toResource
      .flatMap(Redis[IO].pooled(_, RedisCodec.Utf8))
      .evalMap(RedisCache.fromPool(_, transactionalRetryPolicy))

  /**
   * Caches here don't retry discarded transactions, so a losing racer fails
   * with either TransactionDiscarded or the value mismatch, depending on
   * whether it read the key before or after the winner's EXEC.
   */
  override def freshStore: Resource[IO, CompareAndSetStore] =
    for {
      client <- IO(redisClient()).toResource
      observer <- Redis[IO].fromClient(client, RedisCodec.Utf8)
      _ <- observer.flushAll.toResource
      pooledCache <- pooledRedisCache(FunctionK.id[IO])
    } yield new CompareAndSetStore {
      override val cache: RedisCache[IO, String, String] = pooledCache
      override def remainingTtl(key: String): IO[Option[FiniteDuration]] = observer.pttl(key)
    }

  test(s"with a retry-on-discard policy, every losing updateExisting observes the winner's value, in each of $Rounds rounds") {
    (1 to Rounds).toList.traverse_ { round =>
      (freshStore, pooledRedisCache(retryingOnTransactionDiscarded(maxAttempts = Contenders))).tupled.use { case (store, retryingCache) =>
        for {
          _ <- store.cache.set(ContendedKey, "original", SetArgs(None, None))
          results <- race(Contenders) { contender =>
            retryingCache.updateExisting(ContendedKey, "original")(s"contender-$contender", 1.minute)
          }
        } yield {
          val winner = assertExactlyOneWinner(round, results)
          val losersErrors = results.collect { case (_, Left(e)) => e }
          losersErrors.foreach(e => CompareAndSetSuite.assertRejected(Left(e), CompareAndSetOperation.updateExisting, ContendedKey, "original", s"contender-$winner".some))
        }
      }
    }
  }
}

object RedisCompareAndSetSuite {
  private val RedisPort = 6379

  /** A Redis 7 container and a client for it, both released with the suite. */
  val redisContainerClient: Resource[IO, RedisClient] =
    Resource.make {
      IO.blocking {
        val container = GenericContainer(
          dockerImage = "redis:7",
          exposedPorts = List(RedisPort),
          waitStrategy = Wait.forLogMessage(".*Ready to accept connections.*\\n", 1),
        )
        container.start()
        container
      }
    }(container => IO.blocking(container.stop()))
      .flatMap { container =>
        RedisClient[IO].from(s"redis://${container.host}:${container.mappedPort(RedisPort)}")
      }

  /**
   * Re-runs the compare-and-set when Redis discards the transaction because
   * the watched key changed, as an application would in production.
   */
  def retryingOnTransactionDiscarded(maxAttempts: Int): IO ~> IO = new (IO ~> IO) {
    override def apply[A](fa: IO[A]): IO[A] =
      fa.recoverWith {
        case dev.profunktor.redis4cats.tx.TransactionDiscarded if maxAttempts > 1 =>
          retryingOnTransactionDiscarded(maxAttempts - 1)(fa)
      }
  }
}
