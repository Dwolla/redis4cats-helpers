package com.dwolla.redis

import com.dwolla.tracing.otel4s.ToAnyValue
import io.circe.Json
import org.typelevel.otel4s.AnyValue

/**
 * How a cache's keys and values appear in its telemetry: through the
 * caller's `ToAnyValue` instances, with values overridden by the
 * [[RedactionStrategy]].
 */
private[redis] final class RecordedValues[K, V](strategy: RedactionStrategy)
                                               (implicit K: ToAnyValue[K], V: ToAnyValue[V]) {
  def key(k: K): AnyValue = K.toAnyValue(k)

  def value(v: V): AnyValue =
    if (strategy.redactsValues) RecordedValues.Redacted
    else V.toAnyValue(v)

  /**
   * Renders a recorded key or value as text: a string as itself, a number or
   * boolean as its `toString`, and anything else as compact JSON.
   */
  def text(a: AnyValue): String =
    a match {
      case s: AnyValue.StringValue => s.value
      case l: AnyValue.LongValue => l.value.toString
      case d: AnyValue.DoubleValue => d.value.toString
      case b: AnyValue.BooleanValue => b.value.toString
      case other => RecordedValues.json(other).noSpaces
    }
}

private[redis] object RecordedValues {
  val Redacted: AnyValue = AnyValue.string("?")

  private def json(a: AnyValue): Json =
    a match {
      case s: AnyValue.StringValue => Json.fromString(s.value)
      case l: AnyValue.LongValue => Json.fromLong(l.value)
      case d: AnyValue.DoubleValue => Json.fromDoubleOrString(d.value)
      case b: AnyValue.BooleanValue => Json.fromBoolean(b.value)
      // otel4s's own rendering, which shows the bytes in Base64
      case bytes: AnyValue.ByteArrayValue => Json.fromString(bytes.toString)
      case seq: AnyValue.SeqValue => Json.fromValues(seq.value.map(json))
      case map: AnyValue.MapValue => Json.fromFields(map.value.map { case (k, v) => k -> json(v) })
      case _: AnyValue.EmptyValue => Json.Null
    }
}
