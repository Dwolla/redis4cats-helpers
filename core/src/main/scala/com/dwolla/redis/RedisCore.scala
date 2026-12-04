package com.dwolla.redis

import cats.*
import dev.profunktor.redis4cats.algebra.*
import dev.profunktor.redis4cats.effects.*


private[redis] trait RedisCore[F[_], K, V] { outer =>
  def get(key: K): F[Option[V]]

  def set(key: K, value: V, setArgs: SetArgs): F[Boolean]

  def del(key: K): F[Long]

  final def mapK[G[_]](fk: F ~> G): RedisCore[G, K, V] = new RedisCore[G, K, V] {
    override def get(key: K): G[Option[V]] = fk(outer.get(key))
    override def set(key: K, value: V, setArgs: SetArgs): G[Boolean] = fk(outer.set(key, value, setArgs))
    override def del(key: K): G[Long] = fk(outer.del(key))
  }
}

private[redis] object RedisCore {
  def apply[F[_], K, V](instance: Getter[F, K, V] & Setter[F, K, V] & KeyCommands[F, K]): RedisCore[F, K, V] =
    new DelegatingRedisCacheImpl(instance)

  private class DelegatingRedisCacheImpl[F[_], K, V](instance: Getter[F, K, V] & Setter[F, K, V] & KeyCommands[F, K]) extends RedisCore[F, K, V] {
    override def get(key: K): F[Option[V]] = instance.get(key)

    override def set(key: K, value: V, setArgs: SetArgs): F[Boolean] = instance.set(key, value, setArgs)

    override def del(key: K): F[Long] = instance.del(key)
  }
}
