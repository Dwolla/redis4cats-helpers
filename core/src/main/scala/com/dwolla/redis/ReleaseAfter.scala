package com.dwolla.redis

import cats.MonadThrow
import cats.syntax.all.*

private[redis] object ReleaseAfter {
  /**
   * Runs `fa`, then `release`, inline rather than as a finalizer, so that a
   * stateful `F` (such as `StateT`) keeps the state `release` produces.
   *
   * If `fa` fails, its error is rethrown even when `release` also fails. If
   * `fa` succeeds, a failure of `release` propagates.
   */
  def apply[F[_] : MonadThrow, A](fa: F[A])(release: F[Unit]): F[A] =
    fa.attempt.flatMap {
      case Right(a) => release.as(a)
      case Left(e) => release.attempt >> e.raiseError[F, A]
    }
}
