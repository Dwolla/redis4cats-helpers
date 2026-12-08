package com.dwolla.redis

import cats.*
import cats.effect.*
import cats.syntax.all.*
import com.dwolla.tracing.otel4s.ToAnyValue
import dev.profunktor.redis4cats.RedisCommands
import dev.profunktor.redis4cats.algebra.*
import dev.profunktor.redis4cats.effects.*
import org.typelevel.keypool.KeyPool
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.trace.TracerProvider

import scala.concurrent.duration.*
import scala.util.control.NoStackTrace

/**
 * @tparam F the effect type in which to operate
 * @tparam K the type of Key handled by this instance
 * @tparam V the type of Value handled by this instance
 */
trait RedisCache[F[_], K, V] { outer =>
  def get(key: K): F[Option[V]]

  def set(key: K, value: V, setArgs: SetArgs): F[Boolean]

  def del(key: K): F[Long]

  /**
   * Updates a key's value in the cache if the current value matches the expected value,
   * as `Eq[V]` decides.
   *
   * The key's TTL is replaced by `expiresIn`, not preserved.
   *
   * Fails with [[RedisCache.UpdateOrDeleteExistingRedisValueException]] when the key holds a different
   * value, or when it is missing or expired (`obtained = None`). Redis discarding the transaction
   * because another writer touched the key first surfaces as `TransactionDiscarded`, which escapes
   * unless the retry policy given to the cache retries it.
   *
   * @param key       The key associated with the value to be updated
   * @param existing  The value that the key must currently hold in order to be successfully updated
   * @param newValue  The new value to replace the existing value
   * @param expiresIn The duration after which the new value should expire
   * @return A computation that completes after the specified key's value has been updated, or fails
   *         with an `IllegalArgumentException` (raised in `F`) when `expiresIn` is under 1 millisecond
   */
  def updateExisting(key: K, existing: V)
                    (newValue: V, expiresIn: FiniteDuration): F[Unit]

  /**
   * Deletes an existing key-value pair from the cache if the current value matches the expected value,
   * as `Eq[V]` decides.
   *
   * Not idempotent: once the key is deleted, repeating the call fails because the key is missing.
   *
   * Fails with [[RedisCache.UpdateOrDeleteExistingRedisValueException]] when the key holds a different
   * value, or when it is missing or expired (`obtained = None`). Redis discarding the transaction
   * because another writer touched the key first surfaces as `TransactionDiscarded`, which escapes
   * unless the retry policy given to the cache retries it.
   *
   * @param key      The key associated with the value to be deleted
   * @param existing The value that the key must currently hold for deletion to proceed
   * @return A computation that completes after the specified key has been deleted if the value matches
   */
  def deleteExisting(key: K, existing: V): F[Unit]

  /**
   * Transforms the key type `K2` into the cache's key type `K` using the provided function `g`.
   * This allows using keys of a different type with the same cache.
   *
   * @param g A function mapping from the new key type `K2` to the original key type `K`.
   * @return A new `RedisCache` instance that operates on the transformed key type `K2`. The
   *         [[RedisCache.UpdateOrDeleteExistingRedisValueException]] it raises keeps the original
   *         cache's types: its `key` is a `K`, not a `K2`.
   */
  final def contramapKey[K2](g: K2 => K): RedisCache[F, K2, V] = new RedisCache[F, K2, V] {
    override def get(key: K2): F[Option[V]] =
      outer.get(g(key))

    override def set(key: K2, value: V, setArgs: SetArgs): F[Boolean] =
      outer.set(g(key), value, setArgs)

    override def updateExisting(key: K2, existing: V)(value: V, expiresIn: FiniteDuration): F[Unit] =
      outer.updateExisting(g(key), existing)(value, expiresIn)

    override def del(key: K2): F[Long] =
      outer.del(g(key))

    override def deleteExisting(key: K2, existing: V): F[Unit] =
      outer.deleteExisting(g(key), existing)
  }

  /**
   * Transforms the value type `V` of the cache into another value type `V2` using the provided
   * functions for transformation and reversal.
   *
   * @param f A function that attempts to transform a value of type `V` into a value of type `V2`.
   *          This function returns an `Either[Throwable, V2]`, where `Left` represents a failure
   *          during the transformation, and `Right` represents a successful transformation.
   * @param g A function that transforms a value of type `V2` back into a value of type `V`.
   * @param F An implicit `MonadThrow[F]` instance used for managing computations that may fail.
   * @return A new `RedisCache[F, K, V2]` instance that operates with the transformed value type `V2`.
   *         The [[RedisCache.UpdateOrDeleteExistingRedisValueException]] it raises keeps the original
   *         cache's types: its `expected` and `obtained` values are a `V`, not a `V2`.
   */
  final def imapValue[V2](f: V => Either[Throwable, V2])
                         (g: V2 => V)
                         (implicit F: MonadThrow[F]): RedisCache[F, K, V2] = new RedisCache[F, K, V2] {
    override def get(key: K): F[Option[V2]] =
      outer.get(key)
        .flatMap {
          _
            .traverse(f)
            .liftTo[F]
        }

    override def set(key: K, value: V2, setArgs: SetArgs): F[Boolean] =
      outer.set(key, g(value), setArgs)

    override def updateExisting(key: K, existing: V2)(value: V2, expiresIn: FiniteDuration): F[Unit] =
      outer.updateExisting(key, g(existing))(g(value), expiresIn)

    override def del(key: K): F[Long] =
      outer.del(key)

    override def deleteExisting(key: K, existing: V2): F[Unit] =
      outer.deleteExisting(key, g(existing))
  }

  /**
   * Transforms this `RedisCache` instance into a new `RedisCache` instance by applying the provided natural transformation,
   * which changes the effect type from `F` to `G`.
   *
   * @param fk A natural transformation from `F` to `G`, represented as `F ~> G`.
   * @return A new `RedisCache` instance using the effect type `G`.
   */
  final def mapK[G[_]](fk: F ~> G): RedisCache[G, K, V] = new RedisCache[G, K, V] {
    override def get(key: K): G[Option[V]] =
      fk(outer.get(key))

    override def set(key: K, value: V, setArgs: SetArgs): G[Boolean] =
      fk(outer.set(key, value, setArgs))

    override def del(key: K): G[Long] =
      fk(outer.del(key))

    override def updateExisting(key: K, existing: V)
                               (newValue: V, expiresIn: FiniteDuration): G[Unit] =
      fk(outer.updateExisting(key, existing)(newValue, expiresIn))

    override def deleteExisting(key: K, existing: V): G[Unit] =
      fk(outer.deleteExisting(key, existing))
  }

}

object RedisCache extends RedisCachePlatform {
  /** The redis4cats commands a [[RedisCache]] issues over one connection. */
  type Commands[F[_], K, V] =
    Getter[F, K, V] & Setter[F, K, V] & KeyCommands[F, K] & HighLevelTx[F] & Watcher[F, K]

  /**
   * A cache that borrows a connection from `connections` for each operation
   * and releases it when the operation completes, so no connection is held
   * between operations. A compare-and-set keeps its one connection across
   * every attempt `transactionalRetryPolicy` makes.
   *
   * Each use of `connections` must yield a connection that no other caller
   * is using at the same time, such as a fresh connection from
   * `Redis[F].fromClient` or one taken from a pool (see `fromPool`):
   * compare-and-sets that interleave their WATCH, MULTI, and EXEC on one
   * connection lose their atomicity.
   *
   * `Redis[F].fromClient` opens a new connection every time it is used, so
   * passing it here pays for a connection setup on every operation. Prefer
   * `fromPool`, which reuses pooled connections.
   *
   * Each operation runs inside an OpenTelemetry client span from
   * `TracerProvider[F]`, recording keys and values through their
   * `ToAnyValue` instances under [[RedactionStrategy.OptIn]].
   *
   * It also records each operation's duration as the
   * `com.dwolla.redis.operation.duration` histogram, and counts each
   * compare-and-set attempt by outcome, through `MeterProvider[F]`.
   *
   * A compare-and-set compares the stored value with the expected one using
   * `Eq[V]`, not universal equality, so value types such as `Array[Byte]`
   * compare by content. A newtype over a value-like type can supply
   * `Eq.by(_.value)`, or `Eq.fromUniversalEquals` when its own `==` is right.
   *
   * @param connections              connections to Redis, one acquired per operation
   * @param transactionalRetryPolicy wraps each compare-and-set, for example to retry it when Redis discards its transaction
   */
  def apply[F[_] : MonadCancelThrow : Clock : TracerProvider : MeterProvider, K: ToAnyValue, V: Eq : ToAnyValue](connections: Resource[F, Commands[F, K, V]],
                                                                                                                 transactionalRetryPolicy: F ~> F): F[RedisCache[F, K, V]] =
    apply(connections, transactionalRetryPolicy, RedactionStrategy.OptIn)

  /**
   * A cache that borrows a connection from `connections` for each operation,
   * as the two-argument `apply` does, recording values in its spans as
   * `redactionStrategy` decides.
   *
   * @param connections              connections to Redis, one acquired per operation
   * @param transactionalRetryPolicy wraps each compare-and-set, for example to retry it when Redis discards its transaction
   * @param redactionStrategy        whether spans record values as their `ToAnyValue` renders them or as `?`
   */
  def apply[F[_] : MonadCancelThrow : Clock : TracerProvider : MeterProvider, K: ToAnyValue, V: Eq : ToAnyValue](connections: Resource[F, Commands[F, K, V]],
                                                                                                                 transactionalRetryPolicy: F ~> F,
                                                                                                                 redactionStrategy: RedactionStrategy): F[RedisCache[F, K, V]] =
    RedisCacheInstrumentation[F, K, V](redactionStrategy).map { instrumentation =>
      instrumentation.instrument(connections.map { connection =>
        val core = RedisCore(connection)
        val tx = TransactionalRedisCommandsAlgebra(core, connection, transactionalRetryPolicy, instrumentation.compareAndSetObserver, instrumentation.values)
        new RedisCacheImpl(core, tx)
      })
    }

  /**
   * A cache that takes a connection from `pool` for each operation and
   * returns it when the operation completes. See `apply`.
   *
   * @param pool                     a pool of connections, such as one built by `Redis[F].pooled`
   * @param transactionalRetryPolicy wraps each compare-and-set, for example to retry it when Redis discards its transaction
   */
  def fromPool[F[_] : MonadCancelThrow : Clock : TracerProvider : MeterProvider, K: ToAnyValue, V: Eq : ToAnyValue](pool: KeyPool[F, Unit, RedisCommands[F, K, V]],
                                                                                                                    transactionalRetryPolicy: F ~> F): F[RedisCache[F, K, V]] =
    fromPool(pool, transactionalRetryPolicy, RedactionStrategy.OptIn)

  /**
   * A cache that takes a connection from `pool` for each operation, as the
   * two-argument `fromPool` does, recording values in its spans as
   * `redactionStrategy` decides.
   *
   * @param pool                     a pool of connections, such as one built by `Redis[F].pooled`
   * @param transactionalRetryPolicy wraps each compare-and-set, for example to retry it when Redis discards its transaction
   * @param redactionStrategy        whether spans record values as their `ToAnyValue` renders them or as `?`
   */
  def fromPool[F[_] : MonadCancelThrow : Clock : TracerProvider : MeterProvider, K: ToAnyValue, V: Eq : ToAnyValue](pool: KeyPool[F, Unit, RedisCommands[F, K, V]],
                                                                                                                    transactionalRetryPolicy: F ~> F,
                                                                                                                    redactionStrategy: RedactionStrategy): F[RedisCache[F, K, V]] =
    apply(pool.take(()).map(_.value), transactionalRetryPolicy, redactionStrategy)

  /**
   * Runs each operation on an instance borrowed from `connections`, each of
   * which issues its commands over a single connection, and releases that
   * instance when the operation completes.
   */
  private[redis] class ConnectionPerOperation[F[_] : MonadCancelThrow, K, V](connections: Resource[F, RedisCache[F, K, V]]) extends RedisCache[F, K, V] {
    override def get(key: K): F[Option[V]] =
      connections.use(_.get(key))

    override def set(key: K, value: V, setArgs: SetArgs): F[Boolean] =
      connections.use(_.set(key, value, setArgs))

    override def del(key: K): F[Long] =
      connections.use(_.del(key))

    override def updateExisting(key: K, existing: V)
                               (newValue: V, expiresIn: FiniteDuration): F[Unit] =
      connections.use(_.updateExisting(key, existing)(newValue, expiresIn))

    override def deleteExisting(key: K, existing: V): F[Unit] =
      connections.use(_.deleteExisting(key, existing))
  }

  private[redis] class RedisCacheImpl[F[_], K, V](core: RedisCore[F, K, V],
                                                  tx: TransactionalRedisCommandsAlgebra[F, K, V]) extends RedisCache[F, K, V] {
    override def get(key: K): F[Option[V]] =
      core.get(key)

    override def set(key: K, value: V, setArgs: SetArgs): F[Boolean] =
      core.set(key, value, setArgs)

    override def del(key: K): F[Long] =
      core.del(key)

    override def updateExisting(key: K, existing: V)
                               (newValue: V, expiresIn: FiniteDuration): F[Unit] =
      tx.updateExisting(key, existing)(newValue, expiresIn)

    override def deleteExisting(key: K, existing: V): F[Unit] =
      tx.deleteExisting(key, existing)
  }

  /**
   * Raised by a compare-and-set that found a value other than the one it
   * expected, or no value because the key is missing or expired. Its message
   * is a report in the style of Skunk's errors, with keys and values rendered
   * as the cache records them in its spans, so a [[RedactionStrategy]] that
   * hides values from spans hides them here too.
   *
   * @param operation the compare-and-set that was rejected
   * @param key       the key that was watched
   * @param expected  the value the caller expected the key to hold
   * @param obtained  the value the key held instead, or `None` when it was missing or expired
   */
  final class UpdateOrDeleteExistingRedisValueException[K, V] private[redis] (val operation: CompareAndSetOperation,
                                                                              val key: K,
                                                                              val expected: V,
                                                                              val obtained: Option[V],
                                                                              report: String)
    extends RuntimeException(report)
      with NoStackTrace

  private[redis] object UpdateOrDeleteExistingRedisValueException {
    private val Flame = "🔥"
    private val LabelWidth = 12

    def apply[K, V](operation: CompareAndSetOperation, key: K, expected: V, obtained: Option[V], values: RecordedValues[K, V]): UpdateOrDeleteExistingRedisValueException[K, V] = {
      val problem = s"${operation.name} found a different value than expected"

      def field(label: String, rendered: String): List[String] = {
        val lines = rendered.split("\r?\n", -1).toList
        val first = s"$Flame${" " * (LabelWidth - label.length)}$label ${lines.head}"
        first :: lines.tail.map(line => if (line.isEmpty) Flame else s"$Flame${" " * (LabelWidth + 1)}$line")
      }

      val report = List(
        List(Flame),
        List(s"$Flame  Compare-and-set rejected by redis4cats-helpers"),
        List(Flame),
        field("Problem:", problem),
        field("Key:", values.text(values.key(key))),
        field("Expected:", values.text(values.value(expected))),
        field("Found:", obtained.fold("(no value: missing or expired)")(found => values.text(values.value(found)))),
        field("Hint:", "another writer changed or deleted this key after it was read. Re-read it before deciding to retry."),
        List(Flame),
        List(""),
        List(s"${classOf[UpdateOrDeleteExistingRedisValueException[?, ?]].getName}: $problem"),
      ).flatten.mkString("\n")

      new UpdateOrDeleteExistingRedisValueException(operation, key, expected, obtained, report)
    }
  }
}
