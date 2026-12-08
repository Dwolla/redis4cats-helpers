package com.dwolla.redis

import cats.effect.*
import cats.syntax.all.*
import munit.CatsEffectSuite

class ReleaseAfterSuite extends CatsEffectSuite {
  private val bodyError = new RuntimeException("body failed")
  private val releaseError = new RuntimeException("release failed")

  test("the body's error surfaces when both the body and the release fail") {
    ReleaseAfter(bodyError.raiseError[IO, Unit])(releaseError.raiseError[IO, Unit]).attempt
      .map(assertEquals(_, Left(bodyError)))
  }

  test("the release runs when the body fails") {
    Ref.of[IO, Boolean](false).flatMap { released =>
      ReleaseAfter(bodyError.raiseError[IO, Unit])(released.set(true)).attempt >>
        released.get.map(assert(_))
    }
  }

  test("a release failure propagates when the body succeeds") {
    ReleaseAfter(1.pure[IO])(releaseError.raiseError[IO, Unit]).attempt
      .map(assertEquals(_, Left(releaseError)))
  }

  test("the body's result is returned after the release runs") {
    Ref.of[IO, Boolean](false).flatMap { released =>
      ReleaseAfter(1.pure[IO])(released.set(true)).product(released.get)
        .map(assertEquals(_, (1, true)))
    }
  }
}
