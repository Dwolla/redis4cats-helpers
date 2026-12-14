package com.dwolla.redis

import cats.*
import cats.arrow.FunctionK
import cats.effect.*
import cats.effect.std.Random
import cats.syntax.all.*
import dev.profunktor.redis4cats.Redis
import dev.profunktor.redis4cats.algebra.{HighLevelTx, Watcher}
import dev.profunktor.redis4cats.data.RedisCodec
import dev.profunktor.redis4cats.effect.Log.NoOp.*
import dev.profunktor.redis4cats.effects.SetArgs
import dev.profunktor.redis4cats.tx.TxStore
import munit.{AnyFixture, CatsEffectSuite}
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.trace.TracerProvider

import java.util.concurrent.TimeoutException
import scala.concurrent.duration.*

/**
 * How [[RedisCache]] uses its connections, against a real Redis 7 in a
 * container: each operation borrows one connection for exactly as long as it
 * runs, so nothing is held between operations.
 */
class ConnectionPerOperationSuite extends CatsEffectSuite {
  import ConnectionPerOperationSuite.*

  private implicit val tracerProvider: TracerProvider[IO] = TracerProvider.noop
  private implicit val meterProvider: MeterProvider[IO] = MeterProvider.noop

  private val redisClient = ResourceSuiteLocalFixture("redis-client", RedisCompareAndSetSuite.redisContainerClient)

  override def munitFixtures: Seq[AnyFixture[?]] = List(redisClient)

  /** Real Redis connections, each opened and counted when borrowed. */
  private def countedConnections(counts: Ref[IO, ConnectionCounts]): Resource[IO, RedisCache.Commands[IO, String, String]] =
    Resource.make(counts.update(_.opened))(_ => counts.update(_.closed)) >>
      IO(redisClient()).toResource.flatMap(Redis[IO].fromClient(_, RedisCodec.Utf8))

  /** One of each operation, all succeeding except a compare-and-set whose expectation doesn't match. */
  private def everyOperation(cache: RedisCache[IO, String, String], key: String): List[IO[Unit]] =
    List(
      cache.set(key, "original", SetArgs(None, None)).void,
      cache.get(key).void,
      cache.updateExisting(key, "original")("updated", 1.minute),
      cache.updateExisting(key, "original")("rejected", 1.minute).attempt.void,
      cache.deleteExisting(key, "updated"),
      cache.del(key).void,
    )

  test("no connection is open between operations") {
    for {
      counts <- Ref[IO].of(ConnectionCounts.none)
      cache <- RedisCache(countedConnections(counts), FunctionK.id[IO])
      openAfterEach <- everyOperation(cache, "no-connection-between-operations").traverse(_ >> counts.get.map(_.open))
    } yield assertEquals(openAfterEach, List.fill(openAfterEach.size)(0))
  }

  test("each operation borrows exactly one connection") {
    for {
      counts <- Ref[IO].of(ConnectionCounts.none)
      cache <- RedisCache(countedConnections(counts), FunctionK.id[IO])
      operations = everyOperation(cache, "one-connection-per-operation")
      _ <- operations.sequence_
      acquired <- counts.get.map(_.acquired)
    } yield assertEquals(acquired, operations.size)
  }

  test("a compare-and-set keeps one connection across its retries") {
    val runsEveryAttemptTwice: IO ~> IO = new (IO ~> IO) {
      override def apply[A](fa: IO[A]): IO[A] = fa.attempt >> fa
    }
    val key = "one-connection-across-retries"
    for {
      counts <- Ref[IO].of(ConnectionCounts.none)
      cache <- RedisCache(countedConnections(counts), runsEveryAttemptTwice)
      _ <- cache.set(key, "original", SetArgs(None, None))
      _ <- cache.updateExisting(key, "original")("original", 1.minute)
      _ <- cache.deleteExisting(key, "original").attempt
      acquired <- counts.get.map(_.acquired)
    } yield assertEquals(acquired, 3)
  }

  test("a rejected compare-and-set releases its watch, so a later compare-and-set on another key succeeds") {
    val singleConnection = Redis.Pool.Settings(maxTotal = 1, maxIdle = 1, idleTimeAllowedInPool = 1.minute)
    IO(redisClient()).toResource
      .flatMap(Redis[IO].customPooled(_, RedisCodec.Utf8, singleConnection))
      .evalMap(RedisCache.fromPool(_, FunctionK.id[IO]))
      .use { cache =>
        // A plain SET of the rejected key between the two compare-and-sets makes a WATCH
        // left behind by the rejected one abort the next EXEC with TransactionDiscarded.
        for {
          _ <- cache.set("rejected-key", "original", SetArgs(None, None))
          _ <- cache.set("other-key", "original", SetArgs(None, None))
          rejected <- cache.updateExisting("rejected-key", "not the stored value")("updated", 1.minute).attempt
          _ = assert(rejected.left.exists(_.isInstanceOf[RedisCache.UpdateOrDeleteExistingRedisValueException[?, ?]]), clue(rejected))
          _ <- cache.set("rejected-key", "changed by another writer", SetArgs(None, None))
          next <- cache.updateExisting("other-key", "original")("updated", 1.minute).attempt
          stored <- cache.get("other-key")
        } yield {
          assertEquals(next, Right(()))
          assertEquals(stored, "updated".some)
        }
      }
  }

  test("a WATCH that Redis applies but the client reports as failed is released, so a later compare-and-set on another key succeeds") {
    IO(redisClient()).toResource
      .flatMap(Redis[IO].fromClient(_, RedisCodec.Utf8))
      .use { connection =>
        // Redis applies the WATCH, but its reply never arrives, as when a client-side timeout fires
        val watchReplyLost: HighLevelTx[IO] & Watcher[IO, String] = new HighLevelTx[IO] with Watcher[IO, String] {
          override def watch(keys: String*): IO[Unit] =
            connection.watch(keys*) >> IO.raiseError(new TimeoutException("the WATCH reply did not arrive"))
          override def unwatch: IO[Unit] = connection.unwatch
          override def transact[A](fs: TxStore[IO, String, A] => List[IO[Unit]]): IO[Map[String, A]] = connection.transact(fs)
          override def transact_(fs: List[IO[Unit]]): IO[Unit] = connection.transact_(fs)
        }
        val core = RedisCore(connection)
        val values = new RecordedValues[String, String](RedactionStrategy.OptIn)
        val ignoresOutcomes: CompareAndSetObserver[IO] = (_, _) => IO.unit
        val failedWatch = TransactionalRedisCommandsAlgebra(core, watchReplyLost, FunctionK.id[IO], ignoresOutcomes, values)
        val healthy = TransactionalRedisCommandsAlgebra(core, connection, FunctionK.id[IO], ignoresOutcomes, values)

        // A plain SET of the watched key between the two compare-and-sets makes a WATCH
        // left behind by the failed one abort the next EXEC with TransactionDiscarded.
        for {
          _ <- core.set("watch-reply-lost-key", "original", SetArgs(None, None))
          _ <- core.set("other-key-on-same-connection", "original", SetArgs(None, None))
          failed <- failedWatch.updateExisting("watch-reply-lost-key", "original")("updated", 1.minute).attempt
          _ = assert(failed.left.exists(_.isInstanceOf[TimeoutException]), clue(failed))
          _ <- core.set("watch-reply-lost-key", "changed by another writer", SetArgs(None, None))
          next <- healthy.updateExisting("other-key-on-same-connection", "original")("updated", 1.minute).attempt
          stored <- core.get("other-key-on-same-connection")
        } yield {
          assertEquals(next, Right(()))
          assertEquals(stored, "updated".some)
        }
      }
  }

  test("a compare-and-set canceled mid-flight leaves the pool usable") {
    val key = "canceled-mid-flight"
    val singleConnection = Redis.Pool.Settings(maxTotal = 1, maxIdle = 1, idleTimeAllowedInPool = 1.minute)
    IO(redisClient()).toResource
      .flatMap(Redis[IO].customPooled(_, RedisCodec.Utf8, singleConnection))
      .evalMap(RedisCache.fromPool(_, FunctionK.id[IO]))
      .use { cache =>
        // A plain SET between the canceled compare-and-set and the next one makes a
        // WATCH the canceled one left behind abort the next EXEC with TransactionDiscarded.
        def cancelThenCompareAndSet(random: Random[IO], iteration: Int): IO[Unit] =
          for {
            timeoutMicros <- random.betweenLong(0L, 2.millis.toMicros + 1)
            timed <- cache.updateExisting(key, "original")("original", 1.minute).timeout(timeoutMicros.micros).attempt
            _ = assert(timed.fold(_.isInstanceOf[TimeoutException], _ => true), clue((iteration, timed)))
            _ <- cache.set(key, "original", SetArgs(None, None))
            next <- cache.updateExisting(key, "original")("original", 1.minute).attempt
          } yield assertEquals(next, Right(()), clue(iteration))

        for {
          random <- Random.scalaUtilRandomSeedLong[IO](CancellationSeed)
          _ <- cache.set(key, "original", SetArgs(None, None))
          _ <- (1 to CanceledCompareAndSets).toList.traverse_(cancelThenCompareAndSet(random, _))
          _ <- cache.updateExisting(key, "original")("replacement", 1.minute)
          stored <- cache.get(key)
        } yield assertEquals(stored, "replacement".some)
      }
  }
}

object ConnectionPerOperationSuite {
  /** Fixed so that every run cancels at the same sequence of timeouts. */
  val CancellationSeed: Long = 20261204L
  val CanceledCompareAndSets = 200

  final case class ConnectionCounts(open: Int, acquired: Int) {
    def opened: ConnectionCounts = ConnectionCounts(open + 1, acquired + 1)
    def closed: ConnectionCounts = ConnectionCounts(open - 1, acquired)
  }

  object ConnectionCounts {
    val none: ConnectionCounts = ConnectionCounts(0, 0)
  }
}
