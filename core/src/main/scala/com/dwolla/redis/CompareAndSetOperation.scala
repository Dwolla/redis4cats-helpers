package com.dwolla.redis

/**
 * A compare-and-set operation of a [[RedisCache]]. Its `name` is what the
 * cache's telemetry records as `db.operation.name`, so a rejection and the
 * telemetry about it name the operation identically.
 */
final class CompareAndSetOperation private (val name: String)

object CompareAndSetOperation {
  val updateExisting: CompareAndSetOperation = new CompareAndSetOperation("updateExisting")
  val deleteExisting: CompareAndSetOperation = new CompareAndSetOperation("deleteExisting")
}
