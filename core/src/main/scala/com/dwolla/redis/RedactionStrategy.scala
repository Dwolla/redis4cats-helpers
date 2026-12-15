package com.dwolla.redis

/**
 * Decides whether a [[RedisCache]] records the values it handles in its
 * telemetry. Keys are always recorded through their own `ToAnyValue`, so a
 * key type that must stay hidden redacts itself.
 */
final class RedactionStrategy private (private[redis] val redactsValues: Boolean)

object RedactionStrategy {
  /** Records each value as its `ToAnyValue` renders it, so a value type opts in to redaction through its own instance. */
  val OptIn: RedactionStrategy = new RedactionStrategy(redactsValues = false)

  /** Records every value as `?`, whatever its `ToAnyValue` renders. */
  val All: RedactionStrategy = new RedactionStrategy(redactsValues = true)
}
