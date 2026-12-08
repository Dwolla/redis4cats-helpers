# redis4cats-helpers

Helpers for [redis4cats](https://redis4cats.profunktor.dev/), published for Scala 3 and 2.13:

- `redis4cats-transactional-updates` provides `RedisCache`, a small cache algebra that adds compare-and-set `updateExisting` and `deleteExisting` operations (using the Redis `WATCH`/`MULTI`/`EXEC` transaction API) and records OpenTelemetry spans and metrics through [otel4s](https://typelevel.org/otel4s/).
- `redis4cats-localcache` provides `LocalCache`, an in-memory fake of the same algebra for tests, built on Cats Effect.

```scala
libraryDependencies += "com.dwolla" %% "redis4cats-transactional-updates" % "0.1.0"
libraryDependencies += "com.dwolla" %% "redis4cats-localcache" % "0.1.0" % Test
```

Depend on the same version of both artifacts. `redis4cats-localcache` calls `private[redis]` internals of `redis4cats-transactional-updates`, which may change between releases, so a mismatched pair can fail at runtime with a `NoSuchMethodError`.

## `RedisCache`

```scala
trait RedisCache[F[_], K, V] {
  def get(key: K): F[Option[V]]
  def set(key: K, value: V, setArgs: SetArgs): F[Boolean]
  def del(key: K): F[Long]
  def updateExisting(key: K, existing: V)(newValue: V, expiresIn: FiniteDuration): F[Unit]
  def deleteExisting(key: K, existing: V): F[Unit]
}
```

`updateExisting` and `deleteExisting` change a key if and only if it currently holds `existing`. `updateExisting` replaces the key's TTL with `expiresIn` rather than preserving it, and fails with an `IllegalArgumentException` (raised in `F`) when `expiresIn` is under one millisecond. `contramapKey`, `imapValue`, and `mapK` adapt a cache to other key, value, and effect types.

### Construction

Build a pool of connections with `Redis[F].pooled`, then hand it to `RedisCache.fromPool`:

```scala
import cats.arrow.FunctionK
import cats.effect.*
import com.dwolla.redis.RedisCache
import dev.profunktor.redis4cats.Redis
import dev.profunktor.redis4cats.connection.RedisClient
import dev.profunktor.redis4cats.data.RedisCodec
import dev.profunktor.redis4cats.effect.Log.NoOp.*
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.trace.TracerProvider

def cache(tracerProvider: TracerProvider[IO],
          meterProvider: MeterProvider[IO]): Resource[IO, RedisCache[IO, String, String]] = {
  implicit val tp: TracerProvider[IO] = tracerProvider
  implicit val mp: MeterProvider[IO] = meterProvider

  RedisClient[IO]
    .from("redis://localhost")
    .flatMap(Redis[IO].pooled(_, RedisCodec.Utf8))
    .evalMap(RedisCache.fromPool(_, FunctionK.id[IO]))
}
```

The second argument is `transactionalRetryPolicy`, a `F ~> F` that wraps each compare-and-set. `FunctionK.id` never retries. Redis discards a transaction when another writer touches a watched key before `EXEC`, and the cache reports that as `TransactionDiscarded`; supply a policy that retries it if you want to ride out contention.

Each operation takes a connection from the pool and returns it when the operation finishes. A compare-and-set keeps its one connection across every attempt the retry policy makes. `fromPool` needs a `TracerProvider[F]` and a `MeterProvider[F]` in implicit scope; pass `TracerProvider.noop` and `MeterProvider.noop` to turn telemetry off.

`RedisCache.apply` takes a `Resource[F, RedisCache.Commands[F, K, V]]` instead of a pool:

- Each use of the `Resource` must hand out a connection that no other caller is using at the same time. Compare-and-sets that interleave their `WATCH`, `MULTI`, and `EXEC` on one shared connection lose their atomicity.
- Prefer `fromPool` over `apply` with `Redis[F].fromClient` per operation. In redis4cats 2.0.5, each `fromClient` opens a TCP connection and its own transaction executor, so a fresh one per operation is expensive.

Both constructors have an overload that takes a `RedactionStrategy` as the last argument.

### Newtypes and redaction

Keys and values appear in spans through their `ToAnyValue` instances (from [otel4s-tagless](https://github.com/Dwolla/natchez-tagless)), so a type decides how it is recorded. Use redis4cats' `Codecs.derive` to store a newtype, and give the newtype a `ToAnyValue` that hides anything sensitive:

```scala
import cats.Eq
import com.dwolla.tracing.otel4s.ToAnyValue
import dev.profunktor.redis4cats.codecs.Codecs
import dev.profunktor.redis4cats.codecs.splits.SplitEpi
import dev.profunktor.redis4cats.data.RedisCodec
import org.typelevel.otel4s.AnyValue

final case class SessionToken(raw: String)

object SessionToken {
  implicit val toAnyValue: ToAnyValue[SessionToken] =
    ToAnyValue.instance[SessionToken](_ => AnyValue.string("<redacted>"))

  implicit val eq: Eq[SessionToken] = Eq.by(_.raw)
}

val codec: RedisCodec[String, SessionToken] =
  Codecs.derive(RedisCodec.Utf8, SplitEpi[String, SessionToken](SessionToken(_), _.raw))
```

### Comparing values

`updateExisting` and `deleteExisting` compare the stored value with `existing` using `Eq[V]`, and every constructor requires one. Strings, numbers, and other types with a cats `Eq` need nothing more. A newtype supplies one over the value it wraps, as `SessionToken` does above with `Eq.by(_.raw)`, or with `Eq.fromUniversalEquals` when the type's own `==` is the right comparison. A type whose `==` compares by reference, such as `Array[Byte]`, needs an `Eq` that compares its contents, for example `Eq.instance(java.util.Arrays.equals(_, _))`.

`RedactionStrategy` decides what happens to values that a `ToAnyValue` doesn't already hide:

- `RedactionStrategy.OptIn` (the default) records each value as its `ToAnyValue` renders it, so redaction is up to the value type.
- `RedactionStrategy.All` records every value as `?`, whatever its `ToAnyValue` renders.

Keys are always recorded through their own `ToAnyValue`, under either strategy, so a key type that must stay hidden has to redact itself.

`RedactionStrategy.All` governs only the values the library renders itself: span attributes, span events, and the report in the compare-and-set mismatch exception. It does not cover exceptions raised by the Redis client, by a codec, or by `LocalCache`'s `explodingWhen`. Those are recorded on the span verbatim, so keep secrets out of their messages.

### Spans

Each operation (`get`, `set`, `del`, `updateExisting`, `deleteExisting`) runs inside one client span, from the tracer named `com.dwolla.redis`, named for the operation. The span carries these attributes:

| Attribute | Type | On |
| --- | --- | --- |
| `db.system.name` | string, always `redis` | every operation |
| `db.operation.name` | string, the operation name | every operation |
| `com.dwolla.redis.key` | the key's `ToAnyValue` | every operation |
| `com.dwolla.redis.value` | the value's `ToAnyValue` | `set`, and `get` when the key was found |
| `com.dwolla.redis.found` | boolean | `get`, added once the result is known |
| `com.dwolla.redis.expected_value` | the value's `ToAnyValue` | `updateExisting`, `deleteExisting` |
| `com.dwolla.redis.new_value` | the value's `ToAnyValue` | `updateExisting` |
| `com.dwolla.redis.expires_in_ms` | long | `updateExisting` |

Values are subject to the `RedactionStrategy`. Spans have these events:

- `connection acquired`, once the operation has its connection.
- `compare-and-set attempt`, for each attempt of a compare-and-set (including attempts a retry policy retries), with a `com.dwolla.redis.compare_and_set.outcome` attribute.
- `exception`, when the operation fails, as otel4s records it. A failed span also gets an error status and an `error.type` attribute holding the exception's class name.

The outcome of a compare-and-set attempt is one of `committed`, `value_mismatch`, `transaction_discarded`, or `error`.

### Metrics

Metrics come from the meter named `com.dwolla.redis`:

| Metric | Type | Unit | Attributes |
| --- | --- | --- | --- |
| `com.dwolla.redis.operation.duration` | histogram of `Double` | `s` | `db.system.name`, `db.operation.name`, and `error.type` when the operation failed or was canceled |
| `com.dwolla.redis.compare_and_set.attempts` | counter of `Long` | `{attempt}` | `db.operation.name`, `com.dwolla.redis.compare_and_set.outcome` |

`com.dwolla.redis.operation.duration` times one cache operation, with all of its Redis commands and any retries. It isn't the OpenTelemetry database semantic convention's `db.client.operation.duration`, which times a single database call. Its bucket boundaries are `0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0` seconds. The duration includes connection acquisition, and is recorded whether the operation succeeds, fails, or is canceled. For a canceled operation, `error.type` is `canceled`; for a failure it is the exception's class name.

The attempts counter counts every attempt of a compare-and-set, so an operation that a retry policy retried three times adds three.

### Failure contract

`updateExisting` and `deleteExisting` fail in `F` in these cases:

- `RedisCache.UpdateOrDeleteExistingRedisValueException` when the key holds a different value than `existing`, or when it is missing or expired (`obtained` is `None`). It exposes `operation`, `key`, `expected`, and `obtained`. A cache adapted with `contramapKey` or `imapValue` raises the exception with the core cache's key and value types: `key`, `expected`, and `obtained` are not the adapted `K2` or `V2`.
- `TransactionDiscarded` (from redis4cats) when Redis discards the transaction because another writer touched the key between the read and `EXEC`. It escapes unless the retry policy retries it.
- `IllegalArgumentException` from `updateExisting` when `expiresIn` is under one millisecond.

`deleteExisting` isn't idempotent: once the key is gone, repeating the call fails because the key is missing.

The mismatch exception's message is a report in the style of Skunk's errors, listing the operation, the key, the value expected, and the value found, rendered the way the cache records them in spans. A `RedactionStrategy` that hides values from spans hides them here too. This is the report for a rejected `updateExisting` under `RedactionStrategy.All`:

```
🔥
🔥  Compare-and-set rejected by redis4cats-helpers
🔥
🔥    Problem: updateExisting found a different value than expected
🔥        Key: session:42
🔥   Expected: ?
🔥      Found: ?
🔥       Hint: another writer changed or deleted this key after it was read. Re-read it before deciding to retry.
🔥

com.dwolla.redis.RedisCache$UpdateOrDeleteExistingRedisValueException: updateExisting found a different value than expected
```

Under `OptIn`, `Expected` and `Found` show each value's `ToAnyValue` rendering, and `Found` reads `(no value: missing or expired)` when the key was missing or expired.

## `LocalCache`

`LocalCacheBuilder` builds a `LocalCachePool`, an in-memory stand-in for a pool of Redis connections, for tests that shouldn't need a Redis server. It needs `Temporal`, `Console`, `TracerProvider`, and `MeterProvider` for `F`, an `Ordering` and `ToAnyValue` for `K`, and an `Eq` and `ToAnyValue` for `V`.

```scala
import cats.effect.*
import cats.syntax.all.*
import com.dwolla.redis.*
import dev.profunktor.redis4cats.effects.SetArgs
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.trace.TracerProvider

import scala.concurrent.duration.*

implicit val tracerProvider: TracerProvider[IO] = TracerProvider.noop
implicit val meterProvider: MeterProvider[IO] = MeterProvider.noop

val program: IO[Unit] =
  LocalCacheBuilder[IO, String, String]
    .build()
    .use { pool =>
      val cache: RedisCache[IO, String, String] = pool.cache

      cache.set("key", "original", SetArgs(None, None)) >>
        cache.updateExisting("key", "original")("updated", 1.minute) >>
        pool.cacheState.flatMap(IO.println(_))
    }
```

`pool.cache` is a `RedisCache` that borrows an instance from the pool for each operation, as `RedisCache.fromPool` does, and it is safe to share between concurrent callers. It records the same spans and metrics as the Redis-backed cache, so a test can assert on them with an otel4s testkit. `pool.cacheState` returns the current contents of the cache.

The builder has these options, each returning a new builder:

- `explodingWhen(pf)` raises the `Throwable` that `pf` returns for each matching `CacheOperation`, in place of running it.
- `sleepingAfter(pf)` sleeps for the `FiniteDuration` that `pf` returns after each matching `CacheOperation`.
- `withTransactionalRetryPolicy(fk)` sets the compare-and-set retry policy. The default retries `TransactionDiscarded` up to three times with jittered backoff.
- `withRedactionStrategy(s)` sets the `RedactionStrategy`, as for `RedisCache`.
- `verbose()` and `withVerbose(b)` print operation details to the console.

Two caveats:

- Verbose mode is test tooling, not telemetry. It prints raw keys and values to the console and ignores the redaction strategy.
- An exception supplied to `explodingWhen` is recorded on the span verbatim, like any other exception raised by something other than the library, so don't put secrets in it.

## Still on natchez?

An application that hasn't moved to otel4s can still use `RedisCache`. Pass `TracerProvider.noop` and `MeterProvider.noop` so the cache emits nothing of its own, then add tracing from outside with [natchez-tagless](https://github.com/Dwolla/natchez-tagless)' `traceWithInputsAndOutputs`:

```scala
import cats.arrow.FunctionK
import cats.effect.*
import cats.syntax.all.*
import com.dwolla.redis.{RedactionStrategy, RedisCache}
import com.dwolla.tracing.syntax.*
import dev.profunktor.redis4cats.RedisCommands
import natchez.Trace
import org.typelevel.keypool.KeyPool
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.trace.TracerProvider

def tracedCache(pool: KeyPool[IO, Unit, RedisCommands[IO, String, String]])
               (implicit trace: Trace[IO]): IO[RedisCache[IO, String, String]] = {
  implicit val tp: TracerProvider[IO] = TracerProvider.noop
  implicit val mp: MeterProvider[IO] = MeterProvider.noop

  RedisCache
    .fromPool(pool, FunctionK.id[IO], RedactionStrategy.All)
    .map(_.traceWithInputsAndOutputs)
}
```

That needs a natchez `Trace[IO]` in scope, and a `TraceableValue` for each type the `RedisCache` aspect records: `K`, `V`, `FiniteDuration`, and `SetArgs` for the inputs, and `V`, `Boolean`, `Long`, `Unit`, and `Option[V]` for the outputs. `RedisCache` supplies the `Aspect` itself. A redacting `TraceableValue[V]` keeps values out of the natchez spans while the key stays.

The no-op providers silence the cache's own telemetry, but not its failure report. `UpdateOrDeleteExistingRedisValueException.getMessage` always renders the key and values through their `ToAnyValue` instances and the `RedactionStrategy`, whatever providers the cache has, and natchez records that message on its span. Under the default `RedactionStrategy.OptIn` the message contains the raw expected and found values. To keep values out of it, pass `RedactionStrategy.All` (the three-argument `fromPool`, as above) or give `V` a redacting `ToAnyValue`.

Once the application moves to otel4s, remove the `traceWithInputsAndOutputs` call and pass real providers. Don't do both: a cache that traces itself and is also wrapped would produce two spans for each operation.
