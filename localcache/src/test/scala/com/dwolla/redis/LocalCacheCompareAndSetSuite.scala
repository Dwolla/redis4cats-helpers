package com.dwolla.redis

import cats.effect.*
import cats.syntax.all.*

import scala.concurrent.duration.*

/**
 * The compare-and-set contract, against the in-memory [[LocalCache]], which
 * claims to provide Redis semantics for UpdateExisting and DeleteExisting.
 */
class LocalCacheCompareAndSetSuite extends CompareAndSetSuite {
  import CompareAndSetSuite.*

  private implicit val noopTrace: natchez.Trace[IO] = natchez.Trace.Implicits.noop

  /*
   * Known failures, both from one bug: a successful updateExisting or
   * deleteExisting leaves its WATCH recorded on the LocalCache instance. The
   * UNWATCH runs as a StateT finalizer (the bracket release in
   * TransactionalRedisCommandsAlgebra, and guarantee(unwatch) in
   * LocalRedisTransactions), but cats-effect's MonadCancel[StateT] runs
   * finalizers against the pre-state and discards their state changes. Every
   * later compare-and-set through that instance re-checks the stale watch,
   * and fails with TransactionDiscarded (after the default retries) once the
   * previously watched key has changed or been deleted, whatever key the
   * later operation targets.
   */
  override protected def knownFailures: Set[String] = Set(
    ConsecutiveOperationsOnOneKey,
    DeleteExistingThenOperationOnAnotherKey,
  )

  override def freshStore: Resource[IO, CompareAndSetStore] =
    LocalCacheBuilder[IO, String, String].build().flatMap { localCachePool =>
      val anInstance = localCachePool.pool.take(()).map(_.value)
      anInstance.map { instance =>
        new CompareAndSetStore {
          override val cache: RedisCache[IO, String, String] = instance
          override def anotherClient: Resource[IO, RedisCache[IO, String, String]] = anInstance
          override def remainingTtl(key: String): IO[Option[FiniteDuration]] =
            (localCachePool.cacheState, IO.realTimeInstant).mapN { (state, now) =>
              state.get(key)
                .flatMap { case (_, expiresAt) => expiresAt }
                .map(expiresAt => (expiresAt.toEpochMilli - now.toEpochMilli).millis)
                .filter(_ > Duration.Zero)
            }
        }
      }
    }
}
