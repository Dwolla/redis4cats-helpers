package com.dwolla.redis

import cats.effect.*
import cats.syntax.all.*
import munit.CatsEffectSuite

import scala.collection.immutable.SortedMap

/** The store a [[LocalRedisTransactions]] transaction hands to its commands. */
class LocalRedisTransactionsSuite extends CatsEffectSuite {
  private val transactions = LocalRedisTransactions[IO, String, String](verboseMode = false)
  private val noWatches = LocalCache.InstanceState[String, String](Map.empty, SortedMap.empty)

  test("transact returns what its commands put in the store") {
    transactions
      .transact[Int](store => List(store.set("a")(1), store.set("b")(2), store.set("a")(3)))
      .runA(noWatches)
      .assertEquals(Map("a" -> 3, "b" -> 2))
  }

  test("each transaction starts with an empty store") {
    (transactions.transact[Int](store => List(store.set("a")(1))) >>
      transactions.transact[Int](_ => Nil)).runA(noWatches).assertEquals(Map.empty[String, Int])
  }
}
