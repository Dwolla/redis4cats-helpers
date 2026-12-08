package com.dwolla.redis

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import java.time.Instant

class CachedEntrySuite extends ScalaCheckSuite {
  override protected def scalaCheckInitialSeed: String = CompareAndSetSuite.FixedSeed.toBase64

  private val expiry: Gen[Option[Instant]] = Gen.option(Gen.choose(0L, 4000000000L).map(Instant.ofEpochSecond))

  property("entries built from equal parts are equal, and hash alike") {
    forAll(Gen.alphaNumStr, expiry) { (value, expiresAt) =>
      val entry = LocalCache.CachedEntry(value, expiresAt)
      val same = LocalCache.CachedEntry(value, expiresAt)
      assertEquals(entry, same)
      assertEquals(entry.hashCode, same.hashCode)
    }
  }

  property("entries differing in value or expiry are not equal") {
    forAll(Gen.alphaNumStr, expiry) { (value, expiresAt) =>
      val entry = LocalCache.CachedEntry(value, expiresAt)
      assertNotEquals(entry, LocalCache.CachedEntry(value + "!", expiresAt))
      assertNotEquals(entry, LocalCache.CachedEntry(value, expiresAt.fold(Option(Instant.EPOCH))(_ => None)))
    }
  }
}
