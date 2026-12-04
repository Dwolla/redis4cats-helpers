package com.dwolla.redis

import cats.*
import cats.effect.*
import cats.syntax.all.*
import com.dwolla.redis.RedisCache.UpdateOrDeleteExistingRedisValueException
import com.dwolla.tracing.otel4s.ToAnyValue
import dev.profunktor.redis4cats.effects.SetArgs
import org.typelevel.otel4s.semconv.attributes.{DbAttributes, ErrorAttributes}
import org.typelevel.otel4s.trace.*
import org.typelevel.otel4s.{AnyValue, Attribute, AttributeKey}

import scala.concurrent.duration.FiniteDuration

/** How one attempt of a compare-and-set ended. */
private[redis] final class CompareAndSetOutcome private (val name: String)

private[redis] object CompareAndSetOutcome {
  val Committed = new CompareAndSetOutcome("committed")
  val ValueMismatch = new CompareAndSetOutcome("value_mismatch")
  val TransactionDiscarded = new CompareAndSetOutcome("transaction_discarded")
  val Error = new CompareAndSetOutcome("error")

  def of(attempt: Either[Throwable, Unit]): CompareAndSetOutcome =
    attempt match {
      case Right(()) => Committed
      case Left(_: UpdateOrDeleteExistingRedisValueException[?, ?]) => ValueMismatch
      case Left(dev.profunktor.redis4cats.tx.TransactionDiscarded) => TransactionDiscarded
      case Left(_) => Error
    }
}

/** Told how each attempt of a compare-and-set ended, including the ones its retry policy retries. */
private[redis] trait CompareAndSetObserver[F[_]] { outer =>
  def attempted(operation: String, outcome: CompareAndSetOutcome): F[Unit]

  def mapK[G[_]](fk: F ~> G): CompareAndSetObserver[G] = new CompareAndSetObserver[G] {
    override def attempted(operation: String, outcome: CompareAndSetOutcome): G[Unit] =
      fk(outer.attempted(operation, outcome))
  }
}

/**
 * Records each [[RedisCache]] operation as an OpenTelemetry client span,
 * with its key and values rendered by [[RecordedValues]].
 */
private[redis] final class RedisCacheInstrumentation[F[_] : MonadCancelThrow, K, V](tracer: Tracer[F],
                                                                                     val values: RecordedValues[K, V]) {
  import RedisCacheInstrumentation.*

  /** Adds an event for each compare-and-set attempt to the span of the operation making it. */
  val compareAndSetObserver: CompareAndSetObserver[F] = new CompareAndSetObserver[F] {
    override def attempted(operation: String, outcome: CompareAndSetOutcome): F[Unit] =
      tracer.currentSpanOrNoop.flatMap(_.addEvent(CompareAndSetAttemptEvent, CompareAndSetOutcomeAttribute(outcome.name)))
  }

  /**
   * A cache that borrows one instance from `connections` per operation, as
   * [[RedisCache.ConnectionPerOperation]] does, inside a span for that operation.
   */
  def instrument(connections: Resource[F, RedisCache[F, K, V]]): RedisCache[F, K, V] = {
    val connectionAcquired: F[Unit] = tracer.currentSpanOrNoop.flatMap(_.addEvent(ConnectionAcquiredEvent))
    val cache = new RedisCache.ConnectionPerOperation(connections.evalTap(_ => connectionAcquired))

    new RedisCache[F, K, V] {
      override def get(key: K): F[Option[V]] =
        span("get", KeyAttribute(values.key(key))) { span =>
          cache.get(key).flatTap { found =>
            val foundAttributes = List(FoundAttribute(found.isDefined)) ++ found.map(v => ValueAttribute(values.value(v)))
            span.addAttributes(foundAttributes)
          }
        }

      override def set(key: K, value: V, setArgs: SetArgs): F[Boolean] =
        span("set", KeyAttribute(values.key(key)), ValueAttribute(values.value(value))) { _ =>
          cache.set(key, value, setArgs)
        }

      override def del(key: K): F[Long] =
        span("del", KeyAttribute(values.key(key))) { _ =>
          cache.del(key)
        }

      override def updateExisting(key: K, existing: V)
                                 (newValue: V, expiresIn: FiniteDuration): F[Unit] =
        span("updateExisting",
          KeyAttribute(values.key(key)),
          ExpectedValueAttribute(values.value(existing)),
          NewValueAttribute(values.value(newValue)),
          ExpiresInMillisAttribute(expiresIn.toMillis),
        ) { _ =>
          cache.updateExisting(key, existing)(newValue, expiresIn)
        }

      override def deleteExisting(key: K, existing: V): F[Unit] =
        span("deleteExisting", KeyAttribute(values.key(key)), ExpectedValueAttribute(values.value(existing))) { _ =>
          cache.deleteExisting(key, existing)
        }
    }
  }

  private def span[A](operation: String, attributes: Attribute[?]*)(f: Span[F] => F[A]): F[A] = {
    val allAttributes = List(DbAttributes.DbSystemName(DbSystemNameRedis), DbAttributes.DbOperationName(operation)) ++ attributes
    tracer.spanBuilder(operation)
      .withSpanKind(SpanKind.Client)
      .addAttributes(allAttributes)
      .withFinalizationStrategy(recordsErrorType)
      .build
      .use(f)
  }
}

private[redis] object RedisCacheInstrumentation {
  def apply[F[_] : MonadCancelThrow : TracerProvider, K: ToAnyValue, V: ToAnyValue](redactionStrategy: RedactionStrategy): F[RedisCacheInstrumentation[F, K, V]] =
    TracerProvider[F].tracer(TracerScope).get.map(new RedisCacheInstrumentation(_, new RecordedValues[K, V](redactionStrategy)))

  val TracerScope = "com.dwolla.redis"

  // the stable semconv names db.system.name but its value enum has no case for Redis
  val DbSystemNameRedis = "redis"

  val KeyAttribute: AttributeKey[AnyValue] = AttributeKey.anyValue("com.dwolla.redis.key")
  val ValueAttribute: AttributeKey[AnyValue] = AttributeKey.anyValue("com.dwolla.redis.value")
  val FoundAttribute: AttributeKey[Boolean] = AttributeKey.boolean("com.dwolla.redis.found")
  val ExpectedValueAttribute: AttributeKey[AnyValue] = AttributeKey.anyValue("com.dwolla.redis.expected_value")
  val NewValueAttribute: AttributeKey[AnyValue] = AttributeKey.anyValue("com.dwolla.redis.new_value")
  val ExpiresInMillisAttribute: AttributeKey[Long] = AttributeKey.long("com.dwolla.redis.expires_in_ms")
  val CompareAndSetOutcomeAttribute: AttributeKey[String] = AttributeKey.string("com.dwolla.redis.compare_and_set.outcome")

  val ConnectionAcquiredEvent = "connection acquired"
  val CompareAndSetAttemptEvent = "compare-and-set attempt"

  /** otel4s's default of recording the exception and an error status, plus the exception's class as `error.type`. */
  val recordsErrorType: SpanFinalizer.Strategy = {
    val errorType: SpanFinalizer.Strategy = {
      case errored @ Resource.ExitCase.Errored(e) =>
        SpanFinalizer.Strategy.reportAbnormal(errored) |+| SpanFinalizer.addAttribute(ErrorAttributes.ErrorType(e.getClass.getName))
    }
    errorType.orElse(SpanFinalizer.Strategy.reportAbnormal)
  }
}
