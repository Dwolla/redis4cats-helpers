package com.dwolla.redis

import cats.*
import cats.effect.syntax.all.*
import cats.effect.*
import cats.syntax.all.*
import com.dwolla.redis.RedisCache.UpdateOrDeleteExistingRedisValueException
import dev.profunktor.redis4cats.algebra.*
import dev.profunktor.redis4cats.effects.*

import scala.concurrent.duration.*

private[redis] trait TransactionalRedisCommandsAlgebra[F[_], K, V] {
  def updateExisting(key: K, existing: V)
                    (newValue: V, expiresIn: FiniteDuration): F[Unit]

  def deleteExisting(key: K, existing: V): F[Unit]
}

private[redis] object TransactionalRedisCommandsAlgebra {
  private[redis] def apply[F[_] : MonadCancelThrow, K, V: Eq](coreCommands: RedisCore[F, K, V],
                                                          txCommands: HighLevelTx[F] & Watcher[F, K],
                                                          transactionalRetryPolicy: F ~> F,
                                                          compareAndSetObserver: CompareAndSetObserver[F],
                                                          values: RecordedValues[K, V],
                                                         ): TransactionalRedisCommandsAlgebra[F, K, V] =
    new TransactionalRedisCommandsAlgebraImpl(coreCommands, txCommands, transactionalRetryPolicy, compareAndSetObserver, values)

  private class TransactionalRedisCommandsAlgebraImpl[F[_] : MonadCancelThrow, K, V: Eq](coreCommands: RedisCore[F, K, V],
                                                                                     txCommands: HighLevelTx[F] & Watcher[F, K],
                                                                                     transactionalRetryPolicy: F ~> F,
                                                                                     compareAndSetObserver: CompareAndSetObserver[F],
                                                                                     values: RecordedValues[K, V],
                                                                                    ) extends TransactionalRedisCommandsAlgebra[F, K, V] {
    private def executeIfValueIsUnchanged(operation: CompareAndSetOperation, key: K, existing: V)
                                         (operations: List[F[Unit]]): F[Unit] = transactionalRetryPolicy {
      // UNWATCH runs inline on both the success and failure paths rather than as a
      // bracket release: a finalizer's effects are discarded by stateful F (such as
      // StateT, where the watch lives in the state). Only cancellation, which yields no
      // state to preserve, relies on a finalizer.
      // WATCH itself is inside ReleaseAfter because Redis may have applied a WATCH whose
      // reply the client never received (a client-side timeout, say); without UNWATCH a
      // pooled connection would carry that watch into another caller's transaction.
      MonadCancel[F].uncancelable { poll =>
        ReleaseAfter {
          txCommands.watch(key) >>
            poll {
              for {
                currentValue <- coreCommands.get(key)
                _ <- UpdateOrDeleteExistingRedisValueException(operation, key, existing, currentValue, values).raiseError.unlessA(currentValue.exists(_ === existing))
                _ <- txCommands.transact_(operations)
              } yield ()
            }.onCancel(txCommands.unwatch)
        }(txCommands.unwatch)
      }
        .attempt
        .flatTap(attempt => compareAndSetObserver.attempted(operation, CompareAndSetOutcome.of(attempt)))
        .rethrow
    }

    def updateExisting(key: K, existing: V)
                      (newValue: V, expiresIn: FiniteDuration): F[Unit] = {
      val setArgs = SetArgs(SetArg.Ttl.Px(expiresIn))
      // Redis rejects SET ... PX 0 when EXEC runs it, and redis4cats does not report that, so validate before WATCH
      new IllegalArgumentException(s"expiresIn must be at least 1 millisecond, but was $expiresIn").raiseError[F, Unit].whenA(expiresIn < 1.millisecond) >>
        executeIfValueIsUnchanged(CompareAndSetOperation.updateExisting, key, existing)(List(coreCommands.set(key, newValue, setArgs).void))
    }

    def deleteExisting(key: K, existing: V): F[Unit] =
      executeIfValueIsUnchanged(CompareAndSetOperation.deleteExisting, key, existing)(List(coreCommands.del(key).void))
  }
}
