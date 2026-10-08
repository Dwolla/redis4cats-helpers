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

import scala.concurrent.duration.*

/** The compare-and-set contract, against a real Redis 7 in a container. */
class RedisCompareAndSetSuite extends CompareAndSetSuite {
  import CompareAndSetSuite.*
  import RedisCompareAndSetSuite.*

  private implicit val noopTrace: natchez.Trace[IO] = natchez.Trace.Implicits.noop

  private val redisClient = ResourceSuiteLocalFixture("redis-client", redisContainerClient)

  override def munitFixtures: Seq[AnyFixture[?]] = List(redisClient)

  private def redisCache(transactionalRetryPolicy: IO ~> IO): Resource[IO, RedisCache[IO, String, String]] =
    IO(redisClient()).toResource
      .flatMap(Redis[IO].fromClient(_, RedisCodec.Utf8))
      .map(RedisCache(_, transactionalRetryPolicy))

  /**
   * Caches here don't retry discarded transactions, so a losing racer fails
   * with either TransactionDiscarded or the value mismatch, depending on
   * whether it read the key before or after the winner's EXEC.
   */
  override def freshStore: Resource[IO, CompareAndSetStore] =
    for {
      client <- IO(redisClient()).toResource
      commands <- Redis[IO].fromClient(client, RedisCodec.Utf8)
      _ <- commands.flushAll.toResource
    } yield new CompareAndSetStore {
      override val cache: RedisCache[IO, String, String] = RedisCache(commands, FunctionK.id[IO])
      override def anotherClient: Resource[IO, RedisCache[IO, String, String]] = redisCache(FunctionK.id[IO])
      override def remainingTtl(key: String): IO[Option[FiniteDuration]] = commands.pttl(key)
    }

  /*
   * Known failure: updateExisting sends SET key value PX expiresIn.toMillis
   * inside MULTI/EXEC. For an expiresIn under 1ms, Redis rejects that SET
   * with "ERR invalid expire time in 'set' command" when EXEC runs it, but
   * redis4cats's TxRunner joins the queued commands' fibers without
   * inspecting their outcomes, so updateExisting completes successfully
   * while the original value stays in place.
   */
  override protected def knownFailures: Set[String] = Set(
    NonPositiveExpiresInReportedSuccess,
  )

  test(s"with a retry-on-discard policy, every losing updateExisting observes the winner's value, in each of $Rounds rounds") {
    (1 to Rounds).toList.traverse_ { round =>
      freshStore.use { store =>
        val retryingClient = redisCache(retryingOnTransactionDiscarded(maxAttempts = Contenders))
        for {
          _ <- store.cache.set(ContendedKey, "original", SetArgs(None, None))
          results <- List.fill(Contenders)(retryingClient).sequence.use {
            raceThrough(_) { (cache, contender) =>
              cache.updateExisting(ContendedKey, "original")(s"contender-$contender", 1.minute)
            }
          }
        } yield {
          val winner = assertExactlyOneWinner(round, results)
          val losersErrors = results.collect { case (_, Left(e)) => e }
          val expectedRejection: Throwable =
            RedisCache.UpdateOrDeleteExistingRedisValueException(ContendedKey, "original", s"contender-$winner".some)
          losersErrors.foreach(assertEquals(_, expectedRejection, clue(round)))
        }
      }
    }
  }

  /*
   * Known failure: RedisCache.apply takes a single RedisCommands, and WATCH,
   * GET, MULTI, SET, EXEC, and UNWATCH are all issued on that one connection.
   * Concurrent compare-and-sets through one connection interleave on it:
   * Redis replies "ERR MULTI calls can not be nested", one caller's EXEC
   * clears another caller's WATCH, and one caller's queued SET runs inside
   * another's transaction. Observed outcomes: the key is overwritten while
   * every caller reports failure, or the race hangs uncancelably (this test
   * then fails by timing out). Neither RedisCache nor its Scaladoc says a
   * connection must not be shared between concurrent callers.
   */
  test(s"exactly one of $Contenders concurrent updateExisting calls through one shared connection wins".fail) {
    (1 to Rounds).toList.traverse_ { round =>
      freshStore.use { store =>
        for {
          _ <- store.cache.set(ContendedKey, "original", SetArgs(None, None))
          results <- raceThrough(List.fill(Contenders)(store.cache)) { (cache, contender) =>
            cache.updateExisting(ContendedKey, "original")(s"contender-$contender", 1.minute)
          }
          stored <- store.cache.get(ContendedKey)
        } yield {
          val winner = assertExactlyOneWinner(round, results)
          assertEquals(stored, s"contender-$winner".some, clue(round))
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
