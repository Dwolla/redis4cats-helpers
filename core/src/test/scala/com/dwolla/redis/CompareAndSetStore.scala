package com.dwolla.redis

import cats.effect.*

import scala.concurrent.duration.FiniteDuration

/**
 * A key-value store whose compare-and-set operations are under test, plus
 * the ways a test observes that store without going through the operations
 * being tested.
 */
trait CompareAndSetStore {

  /** The cache whose `updateExisting` and `deleteExisting` are under test. */
  def cache: RedisCache[IO, String, String]

  /**
   * Another, independent client of the same underlying store. For Redis this
   * is a separate connection, which is how concurrent writers in different
   * processes would reach the same keys.
   */
  def anotherClient: Resource[IO, RedisCache[IO, String, String]]

  /**
   * The time `key` has left to live, or `None` when the key is missing or has
   * no expiry, mirroring Redis's `PTTL`.
   */
  def remainingTtl(key: String): IO[Option[FiniteDuration]]
}
