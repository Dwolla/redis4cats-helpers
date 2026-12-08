package com.dwolla.redis

import munit.ScalaCheckSuite
import org.scalacheck.Prop.forAll
import org.typelevel.otel4s.AnyValue

class RecordedValuesSuite extends ScalaCheckSuite {
  override protected def scalaCheckInitialSeed: String = CompareAndSetSuite.FixedSeed.toBase64

  private val optIn = new RecordedValues[String, String](RedactionStrategy.OptIn)
  private val all = new RecordedValues[String, String](RedactionStrategy.All)

  test("under OptIn, keys and values are recorded through their ToAnyValue") {
    assertEquals(optIn.key("k"), AnyValue.string("k"))
    assertEquals(optIn.value("v"), AnyValue.string("v"))
  }

  test("under All, every value is recorded as ? and keys are unaffected") {
    assertEquals(all.key("k"), AnyValue.string("k"))
    assertEquals(all.value("v"), AnyValue.string("?"))
  }

  property("under All, any value is recorded as ? and any key is unaffected") {
    forAll { (key: String, value: String) =>
      assertEquals(all.key(key), AnyValue.string(key))
      assertEquals(all.value(value), AnyValue.string("?"))
    }
  }

  test("text renders a string leaf raw and other leaves with their value's toString") {
    assertEquals(optIn.text(AnyValue.string("line1\nline2")), "line1\nline2")
    assertEquals(optIn.text(AnyValue.long(42L)), "42")
    assertEquals(optIn.text(AnyValue.double(1.5)), "1.5")
    assertEquals(optIn.text(AnyValue.boolean(true)), "true")
  }

  test("text renders sequences and maps as compact JSON") {
    val structured = AnyValue.map(Map(
      "name" -> AnyValue.string("a \"quoted\" name"),
      "tags" -> AnyValue.seq(List(AnyValue.long(1L), AnyValue.boolean(false), AnyValue.empty)),
    ))
    assertEquals(optIn.text(structured), """{"name":"a \"quoted\" name","tags":[1,false,null]}""")
  }

  test("text renders a top-level byte array as a JSON string of otel4s's own rendering and an empty value as null") {
    assertEquals(optIn.text(AnyValue.bytes(Array[Byte](1, 2, 3))), "\"ByteArrayValue(AQID)\"")
    assertEquals(optIn.text(AnyValue.empty), "null")
  }
}
