package com.dwolla.redis

import cats.tagless.Derive
import cats.tagless.aop.{Aspect, Instrument}
import dev.profunktor.redis4cats.effects
import org.typelevel.scalaccompat.annotation.unused

import scala.concurrent.duration.FiniteDuration

private[redis] trait RedisCachePlatform extends RedisCachePlatformLowPriority {
  implicit def derivedAspect[K, V, Dom[_], Cod[_]](implicit @unused DK: Dom[K],
                                                   @unused DV: Dom[V],
                                                   @unused DFD: Dom[FiniteDuration],
                                                   @unused DEA: Dom[effects.SetArgs],
                                                   @unused CV: Cod[V],
                                                   @unused CB: Cod[Boolean],
                                                   @unused CL: Cod[Long],
                                                   @unused CU: Cod[Unit],
                                                   @unused COV: Cod[Option[V]],
                                                  ): Aspect[RedisCache[*[_], K, V], Dom, Cod] = Derive.aspect
}

private sealed trait RedisCachePlatformLowPriority {
  implicit def instrument[K, V]: Instrument[RedisCache[*[_], K, V]] = Derive.instrument
}
