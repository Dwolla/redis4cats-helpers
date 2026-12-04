package com.dwolla.redis

import cats.effect.*
import cats.syntax.all.*
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.trace.TracerProvider

import scala.concurrent.duration.*

/**
 * The compare-and-set contract, against the in-memory [[LocalCache]], which
 * claims to provide Redis semantics for UpdateExisting and DeleteExisting.
 */
class LocalCacheCompareAndSetSuite extends CompareAndSetSuite {
  private implicit val tracerProvider: TracerProvider[IO] = TracerProvider.noop
  private implicit val meterProvider: MeterProvider[IO] = MeterProvider.noop

  override def freshStore: Resource[IO, CompareAndSetStore] =
    LocalCacheBuilder[IO, String, String].build().map { localCachePool =>
      new CompareAndSetStore {
        override val cache: RedisCache[IO, String, String] = localCachePool.cache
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
