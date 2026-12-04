package com.dwolla.redis

import cats.effect.*
import cats.effect.std.CountDownLatch
import cats.syntax.all.*
import com.dwolla.redis.RedisCache.UpdateOrDeleteExistingRedisValueException
import dev.profunktor.redis4cats.effects.{SetArg, SetArgs}
import dev.profunktor.redis4cats.tx.TransactionDiscarded
import munit.{CatsEffectSuite, Location, ScalaCheckEffectSuite, TestOptions}
import org.scalacheck.Gen
import org.scalacheck.effect.PropF.forAllNoShrinkF
import org.scalacheck.rng.Seed

import scala.concurrent.duration.*

/**
 * The compare-and-set contract of [[RedisCache.updateExisting]] and
 * [[RedisCache.deleteExisting]], run against any store that claims it.
 *
 * Every test and every property iteration gets an empty store from
 * [[freshStore]], so arbitrary keys never collide across iterations.
 */
abstract class CompareAndSetSuite extends CatsEffectSuite with ScalaCheckEffectSuite {
  import CompareAndSetSuite.*

  /** An empty store, released when the test or property iteration finishes. */
  def freshStore: Resource[IO, CompareAndSetStore]

  /**
   * Names of contract tests this store is known to fail. They run as munit
   * `.fail` tests, so the suite stays green while documenting the bug, and
   * goes red once the bug is fixed.
   */
  protected def knownFailures: Set[String] = Set.empty

  override protected def scalaCheckInitialSeed: String = FixedSeed.toBase64

  private def contractTest(name: String)(body: => Any)(implicit loc: Location): Unit =
    test(if (knownFailures.contains(name)) name.fail else TestOptions(name))(body)

  private def withFreshStore(f: CompareAndSetStore => IO[Unit]): IO[Unit] =
    freshStore.use(f)

  private def put(store: CompareAndSetStore, entry: Entry): IO[Unit] =
    store.cache.set(entry.key, entry.value, SetArgs(None, entry.ttl.map(SetArg.Ttl.Px(_)))).void

  private def assertTtlUnchanged(store: CompareAndSetStore, entry: Entry): IO[Unit] =
    store.remainingTtl(entry.key).map { remaining =>
      entry.ttl match {
        case None =>
          assertEquals(remaining, None, "a key without an expiry gained one")
        case Some(original) =>
          assert(remaining.exists(r => r > Duration.Zero && r <= original), s"expected a TTL in (0, $original] but found $remaining")
      }
    }

  contractTest("set then get round-trips arbitrary keys and values") {
    forAllNoShrinkF(entryGen) { entry =>
      withFreshStore { store =>
        put(store, entry) >>
          store.cache.get(entry.key).map(assertEquals(_, entry.value.some))
      }
    }
  }

  contractTest("updateExisting replaces the value and sets the TTL to expiresIn when the current value matches") {
    forAllNoShrinkF(entryGen, valueGen, expiresInGen) { (entry, newValue, expiresIn) =>
      withFreshStore { store =>
        for {
          _ <- put(store, entry)
          _ <- store.cache.updateExisting(entry.key, entry.value)(newValue, expiresIn)
          stored <- store.cache.get(entry.key)
          remaining <- store.remainingTtl(entry.key)
        } yield {
          assertEquals(stored, newValue.some)
          assert(remaining.exists(r => r > Duration.Zero && r <= expiresIn), s"expected a TTL in (0, $expiresIn] but found $remaining")
        }
      }
    }
  }

  contractTest("updateExisting fails and leaves the value and TTL untouched when the current value differs") {
    forAllNoShrinkF(entryGen, valueGen, valueGen, expiresInGen) { (entry, expectedValue, newValue, expiresIn) =>
      val mismatchedExpectation = differentFrom(entry.value)(expectedValue)
      withFreshStore { store =>
        for {
          _ <- put(store, entry)
          outcome <- store.cache.updateExisting(entry.key, mismatchedExpectation)(newValue, expiresIn).attempt
          stored <- store.cache.get(entry.key)
          _ <- assertTtlUnchanged(store, entry)
        } yield {
          assertEquals(outcome, Left(UpdateOrDeleteExistingRedisValueException(entry.key, mismatchedExpectation, entry.value.some)))
          assertEquals(stored, entry.value.some)
        }
      }
    }
  }

  contractTest("updateExisting on a missing key fails with obtained = None and does not create the key") {
    forAllNoShrinkF(keyGen, valueGen, valueGen, expiresInGen) { (key, expectedValue, newValue, expiresIn) =>
      withFreshStore { store =>
        for {
          outcome <- store.cache.updateExisting(key, expectedValue)(newValue, expiresIn).attempt
          stored <- store.cache.get(key)
        } yield {
          assertEquals(outcome, Left(UpdateOrDeleteExistingRedisValueException(key, expectedValue, none[String])))
          assertEquals(stored, None)
        }
      }
    }
  }

  contractTest("deleteExisting removes the key when the current value matches") {
    forAllNoShrinkF(entryGen) { entry =>
      withFreshStore { store =>
        put(store, entry) >>
          store.cache.deleteExisting(entry.key, entry.value) >>
          store.cache.get(entry.key).map(assertEquals(_, None))
      }
    }
  }

  contractTest("deleteExisting fails and leaves the value and TTL untouched when the current value differs") {
    forAllNoShrinkF(entryGen, valueGen) { (entry, expectedValue) =>
      val mismatchedExpectation = differentFrom(entry.value)(expectedValue)
      withFreshStore { store =>
        for {
          _ <- put(store, entry)
          outcome <- store.cache.deleteExisting(entry.key, mismatchedExpectation).attempt
          stored <- store.cache.get(entry.key)
          _ <- assertTtlUnchanged(store, entry)
        } yield {
          assertEquals(outcome, Left(UpdateOrDeleteExistingRedisValueException(entry.key, mismatchedExpectation, entry.value.some)))
          assertEquals(stored, entry.value.some)
        }
      }
    }
  }

  contractTest("deleteExisting on a missing key fails with obtained = None") {
    forAllNoShrinkF(keyGen, valueGen) { (key, expectedValue) =>
      withFreshStore { store =>
        store.cache.deleteExisting(key, expectedValue).attempt
          .map(assertEquals(_, Left(UpdateOrDeleteExistingRedisValueException(key, expectedValue, none[String]))))
      }
    }
  }

  contractTest("updateExisting on one key leaves every other key's value and TTL untouched") {
    forAllNoShrinkF(entryGen, entryGen, valueGen, expiresInGen) { (target, bystanderCandidate, newValue, expiresIn) =>
      val bystander = bystanderCandidate.copy(key = differentFrom(target.key)(bystanderCandidate.key))
      withFreshStore { store =>
        for {
          _ <- put(store, target)
          _ <- put(store, bystander)
          _ <- store.cache.updateExisting(target.key, target.value)(newValue, expiresIn)
          stored <- store.cache.get(bystander.key)
          _ <- assertTtlUnchanged(store, bystander)
        } yield assertEquals(stored, bystander.value.some)
      }
    }
  }

  contractTest("deleteExisting on one key leaves every other key's value and TTL untouched") {
    forAllNoShrinkF(entryGen, entryGen) { (target, bystanderCandidate) =>
      val bystander = bystanderCandidate.copy(key = differentFrom(target.key)(bystanderCandidate.key))
      withFreshStore { store =>
        for {
          _ <- put(store, target)
          _ <- put(store, bystander)
          _ <- store.cache.deleteExisting(target.key, target.value)
          stored <- store.cache.get(bystander.key)
          _ <- assertTtlUnchanged(store, bystander)
        } yield assertEquals(stored, bystander.value.some)
      }
    }
  }

  contractTest(ConsecutiveOperationsOnOneKey) {
    forAllNoShrinkF(entryGen, valueGen, expiresInGen) { (entry, secondValueCandidate, expiresIn) =>
      val secondValue = differentFrom(entry.value)(secondValueCandidate)
      withFreshStore { store =>
        for {
          _ <- put(store, entry)
          _ <- store.cache.updateExisting(entry.key, entry.value)(secondValue, expiresIn)
          _ <- store.cache.updateExisting(entry.key, secondValue)(entry.value, expiresIn)
          _ <- store.cache.deleteExisting(entry.key, entry.value)
          stored <- store.cache.get(entry.key)
        } yield assertEquals(stored, None)
      }
    }
  }

  contractTest(DeleteExistingThenOperationOnAnotherKey) {
    forAllNoShrinkF(entryGen, entryGen, valueGen, expiresInGen) { (deleted, otherCandidate, newValue, expiresIn) =>
      val other = otherCandidate.copy(key = differentFrom(deleted.key)(otherCandidate.key))
      withFreshStore { store =>
        for {
          _ <- put(store, deleted)
          _ <- put(store, other)
          _ <- store.cache.deleteExisting(deleted.key, deleted.value)
          _ <- store.cache.updateExisting(other.key, other.value)(newValue, expiresIn)
          stored <- store.cache.get(other.key)
        } yield assertEquals(stored, newValue.some)
      }
    }
  }

  contractTest("set, deleteExisting, set, then updateExisting on the same key through one client all succeed") {
    forAllNoShrinkF(entryGen, valueGen, valueGen, expiresInGen) { (entry, resetValueCandidate, updatedValueCandidate, expiresIn) =>
      val resetValue = differentFrom(entry.value)(resetValueCandidate)
      val updatedValue = differentFrom(resetValue)(updatedValueCandidate)
      withFreshStore { store =>
        for {
          _ <- put(store, entry)
          _ <- store.cache.deleteExisting(entry.key, entry.value)
          _ <- put(store, entry.copy(value = resetValue))
          _ <- store.cache.updateExisting(entry.key, resetValue)(updatedValue, expiresIn)
          stored <- store.cache.get(entry.key)
        } yield assertEquals(stored, updatedValue.some)
      }
    }
  }

  contractTest("updateExisting to the value already held is idempotent") {
    forAllNoShrinkF(entryGen, expiresInGen, Gen.choose(2, 5)) { (entry, expiresIn, repetitions) =>
      withFreshStore { store =>
        put(store, entry) >>
          store.cache.updateExisting(entry.key, entry.value)(entry.value, expiresIn).replicateA_(repetitions) >>
          store.cache.get(entry.key).map(assertEquals(_, entry.value.some))
      }
    }
  }

  contractTest("replaying a successful updateExisting is rejected rather than re-applied") {
    forAllNoShrinkF(entryGen, valueGen, expiresInGen) { (entry, newValueCandidate, expiresIn) =>
      val newValue = differentFrom(entry.value)(newValueCandidate)
      def update(store: CompareAndSetStore): IO[Unit] =
        store.cache.updateExisting(entry.key, entry.value)(newValue, expiresIn)

      withFreshStore { store =>
        for {
          _ <- put(store, entry)
          _ <- update(store)
          replay <- update(store).attempt
          stored <- store.cache.get(entry.key)
        } yield {
          assertEquals(replay, Left(UpdateOrDeleteExistingRedisValueException(entry.key, entry.value, newValue.some)))
          assertEquals(stored, newValue.some)
        }
      }
    }
  }

  contractTest("replaying a successful deleteExisting is rejected because the key is now missing") {
    forAllNoShrinkF(entryGen) { entry =>
      withFreshStore { store =>
        for {
          _ <- put(store, entry)
          _ <- store.cache.deleteExisting(entry.key, entry.value)
          replay <- store.cache.deleteExisting(entry.key, entry.value).attempt
        } yield assertEquals(replay, Left(UpdateOrDeleteExistingRedisValueException(entry.key, entry.value, none[String])))
      }
    }
  }

  contractTest("updateExisting treats an expired key as missing and does not resurrect it") {
    val key = "expiring"
    withFreshStore { store =>
      for {
        _ <- store.cache.set(key, "original", SetArgs(SetArg.Ttl.Px(50.millis)))
        _ <- IO.sleep(250.millis)
        outcome <- store.cache.updateExisting(key, "original")("replacement", 1.minute).attempt
        stored <- store.cache.get(key)
      } yield {
        assertEquals(outcome, Left(UpdateOrDeleteExistingRedisValueException(key, "original", none[String])))
        assertEquals(stored, None)
      }
    }
  }

  contractTest("updateExisting with expiresIn under 1 millisecond raises IllegalArgumentException and leaves value and TTL untouched") {
    forAllNoShrinkF(entryGen, valueGen, subMillisecondExpiresInGen) { (entry, newValue, expiresIn) =>
      withFreshStore { store =>
        for {
          _ <- put(store, entry)
          outcome <- store.cache.updateExisting(entry.key, entry.value)(newValue, expiresIn).attempt
          stored <- store.cache.get(entry.key)
          _ <- assertTtlUnchanged(store, entry)
        } yield {
          assertEquals(outcome.leftMap(_.getClass), Left(classOf[IllegalArgumentException]), clue(expiresIn))
          assertEquals(stored, entry.value.some)
        }
      }
    }
  }

  contractTest(s"exactly one of $Contenders concurrent updateExisting calls with the same expected value wins, in each of $Rounds rounds") {
    (1 to Rounds).toList.traverse_ { round =>
      withFreshStore { store =>
        for {
          _ <- store.cache.set(ContendedKey, "original", SetArgs(None, None))
          results <- race(store, Contenders) { (cache, contender) =>
            cache.updateExisting(ContendedKey, "original")(s"contender-$contender", 1.minute)
          }
          stored <- store.cache.get(ContendedKey)
        } yield {
          val winner = assertExactlyOneWinner(round, results)
          assertEquals(stored, s"contender-$winner".some, clue(round))
        }
      }
    }
  }

  contractTest(s"exactly one of $Contenders concurrent deleteExisting calls with the same expected value wins, in each of $Rounds rounds") {
    (1 to Rounds).toList.traverse_ { round =>
      withFreshStore { store =>
        for {
          _ <- store.cache.set(ContendedKey, "original", SetArgs(None, None))
          results <- race(store, Contenders) { (cache, _) =>
            cache.deleteExisting(ContendedKey, "original")
          }
          stored <- store.cache.get(ContendedKey)
        } yield {
          assertExactlyOneWinner(round, results)
          assertEquals(stored, None, clue(round))
        }
      }
    }
  }

  contractTest(s"exactly one of $Contenders concurrent mixed updateExisting/deleteExisting calls wins, in each of $Rounds rounds") {
    (1 to Rounds).toList.traverse_ { round =>
      withFreshStore { store =>
        for {
          _ <- store.cache.set(ContendedKey, "original", SetArgs(None, None))
          results <- race(store, Contenders) { (cache, contender) =>
            if (isUpdater(contender)) cache.updateExisting(ContendedKey, "original")(s"contender-$contender", 1.minute)
            else cache.deleteExisting(ContendedKey, "original")
          }
          stored <- store.cache.get(ContendedKey)
        } yield {
          val winner = assertExactlyOneWinner(round, results)
          val expectedFinalValue = if (isUpdater(winner)) s"contender-$winner".some else None
          assertEquals(stored, expectedFinalValue, clue(round))
        }
      }
    }
  }

  private def isUpdater(contender: Int): Boolean = contender % 2 == 0

  /**
   * Runs `operation` once per contender, each through its own client of the
   * store, with all contenders released together by a latch.
   *
   * @return each contender's index paired with its outcome
   */
  protected def race(store: CompareAndSetStore, contenders: Int)
                    (operation: (RedisCache[IO, String, String], Int) => IO[Unit]): IO[List[(Int, Either[Throwable, Unit])]] =
    List.fill(contenders)(store.anotherClient).sequence.use { clients =>
      raceThrough(clients)(operation)
    }

  /**
   * Like [[race]], but through the given clients, which may be the same
   * client repeated.
   */
  protected def raceThrough(clients: List[RedisCache[IO, String, String]])
                           (operation: (RedisCache[IO, String, String], Int) => IO[Unit]): IO[List[(Int, Either[Throwable, Unit])]] =
    CountDownLatch[IO](clients.size).flatMap { startingLine =>
      clients.zipWithIndex.parTraverse { case (client, contender) =>
        (startingLine.release >> startingLine.await >> operation(client, contender).attempt).tupleLeft(contender)
      }
    }

  /**
   * Asserts that exactly one contender succeeded and that every other
   * contender was rejected by the compare-and-set check: either the value
   * mismatch, or Redis discarding the transaction because the watched key
   * changed.
   *
   * @return the winning contender
   */
  protected def assertExactlyOneWinner(round: Int, results: List[(Int, Either[Throwable, Unit])]): Int = {
    val winners = results.collect { case (contender, Right(())) => contender }
    val unexpectedFailures = results.collect { case (contender, Left(e)) if !isCompareAndSetRejection(e) => contender -> e }
    assertEquals(unexpectedFailures, Nil, s"round $round: contenders failed for reasons other than a compare-and-set rejection")
    winners match {
      case List(winner) => winner
      case _ => fail(s"round $round: expected exactly one winner but got ${winners.size}: $results")
    }
  }
}

object CompareAndSetSuite {
  /** Fixed so that every run explores the same cases; a failure message still prints it. */
  val FixedSeed: Seed = Seed(20261007L)

  val Contenders = 8
  val Rounds = 25
  val ContendedKey = "contended"

  val ConsecutiveOperationsOnOneKey =
    "consecutive compare-and-set operations on one key through the same client each succeed when their expectation matches"
  val DeleteExistingThenOperationOnAnotherKey =
    "a successful deleteExisting does not block a later compare-and-set on another key through the same client"

  final case class Entry(key: String, value: String, ttl: Option[FiniteDuration])

  /**
   * Strings of Unicode scalar values (no lone surrogates), so they survive
   * the UTF-8 codec unchanged. Mostly printable ASCII to keep failures
   * readable, with occasional code points from the rest of Unicode.
   */
  val unicodeStringGen: Gen[String] =
    Gen.listOf(Gen.frequency(
      8 -> Gen.choose(0x20, 0x7e),
      1 -> Gen.choose(0x0, 0xd7ff),
      1 -> Gen.choose(0xe000, 0x10ffff),
    )).map(codePoints => new String(codePoints.toArray, 0, codePoints.length))

  val keyGen: Gen[String] = unicodeStringGen
  val valueGen: Gen[String] = unicodeStringGen

  /** Long enough that no generated TTL lapses while a property iteration runs. */
  val ttlGen: Gen[Option[FiniteDuration]] =
    Gen.option(Gen.choose(10.minutes.toMillis, 1.day.toMillis).map(_.millis))

  val expiresInGen: Gen[FiniteDuration] =
    Gen.choose(10.minutes.toMillis, 1.day.toMillis).map(_.millis)

  /** Zero, negative, and positive durations that round down to zero milliseconds. */
  val subMillisecondExpiresInGen: Gen[FiniteDuration] =
    Gen.chooseNum(-1000000L, 999999L).map(_.nanos)

  val entryGen: Gen[Entry] =
    for {
      key <- keyGen
      value <- valueGen
      ttl <- ttlGen
    } yield Entry(key, value, ttl)

  /** `candidate`, adjusted if necessary so that it differs from `other`. */
  def differentFrom(other: String)(candidate: String): String =
    if (candidate == other) candidate + "≠" else candidate

  def isCompareAndSetRejection(t: Throwable): Boolean = t match {
    case _: UpdateOrDeleteExistingRedisValueException[?, ?] => true
    case TransactionDiscarded => true
    case _ => false
  }
}
