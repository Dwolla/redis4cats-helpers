package com.dwolla.redis

import cats.Id
import cats.tagless.Trivial
import cats.tagless.aop.Aspect
import com.dwolla.tracing.otel4s.ToAnyValue
import dev.profunktor.redis4cats.effects.SetArgs
import munit.FunSuite
import org.typelevel.otel4s.AnyValue

import scala.concurrent.duration.*

/**
 * The cats-tagless `Aspect` a caller uses to weave its own tracing around a
 * [[RedisCache]], for whatever `Dom` and `Cod` type classes it records with.
 */
class DerivedAspectSuite extends FunSuite {
  import DerivedAspectSuite.*

  test("derivedAspect summons for ToAnyValue given instances for K, V, FiniteDuration and SetArgs") {
    implicit val finiteDurationToAnyValue: ToAnyValue[FiniteDuration] = ToAnyValue.instance[FiniteDuration](d => AnyValue.long(d.toMillis))
    implicit val setArgsToAnyValue: ToAnyValue[SetArgs] = ToAnyValue.instance[SetArgs](_ => AnyValue.string("set-args"))

    val aspect = implicitly[Aspect[StringCache, ToAnyValue, ToAnyValue]]
    val woven = aspect.weave(constantCache).updateExisting("k", "a")("b", 2.seconds)

    assertEquals(woven.codomain.name, "updateExisting")
    assertEquals(woven.domain.flatten.map(advice => advice.name -> advice.instance.toAnyValue(advice.target.value)),
      List("key" -> AnyValue.string("k"), "existing" -> AnyValue.string("a"), "newValue" -> AnyValue.string("b"), "expiresIn" -> AnyValue.long(2000L)))
  }

  test("derivedAspect summons for Trivial, a type class with an instance for every type") {
    val aspect = implicitly[Aspect[StringCache, Trivial, Trivial]]
    val woven = aspect.weave(constantCache).set("k", "v", SetArgs(None, None))

    assertEquals(woven.codomain.name, "set")
    assertEquals(woven.domain.flatten.map(_.name), List("key", "value", "setArgs"))
  }
}

object DerivedAspectSuite {
  type StringCache[F[_]] = RedisCache[F, String, String]

  /** A cache that answers every operation without doing anything, so the woven advice is all a test sees. */
  val constantCache: RedisCache[Id, String, String] = new RedisCache[Id, String, String] {
    override def get(key: String): Option[String] = None
    override def set(key: String, value: String, setArgs: SetArgs): Boolean = true
    override def del(key: String): Long = 0L
    override def updateExisting(key: String, existing: String)(newValue: String, expiresIn: FiniteDuration): Unit = ()
    override def deleteExisting(key: String, existing: String): Unit = ()
  }
}
