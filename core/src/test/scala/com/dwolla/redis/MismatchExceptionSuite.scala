package com.dwolla.redis

import cats.syntax.all.*
import com.dwolla.redis.RedisCache.UpdateOrDeleteExistingRedisValueException
import munit.FunSuite

class MismatchExceptionSuite extends FunSuite {
  private val optIn = new RecordedValues[String, String](RedactionStrategy.OptIn)
  private val all = new RecordedValues[String, String](RedactionStrategy.All)

  private val className = "com.dwolla.redis.RedisCache$UpdateOrDeleteExistingRedisValueException"

  private def mismatch(values: RecordedValues[String, String], expected: String, found: Option[String]) =
    UpdateOrDeleteExistingRedisValueException(CompareAndSetOperation.updateExisting, "k", expected, found, values)

  test("the message matches the report for a mismatched updateExisting") {
    assertEquals(
      mismatch(optIn, "a", "b".some).getMessage,
      s"""🔥
         |🔥  Compare-and-set rejected by redis4cats-helpers
         |🔥
         |🔥    Problem: updateExisting found a different value than expected
         |🔥        Key: k
         |🔥   Expected: a
         |🔥      Found: b
         |🔥       Hint: another writer changed or deleted this key after it was read. Re-read it before deciding to retry.
         |🔥
         |
         |$className: updateExisting found a different value than expected""".stripMargin,
    )
  }

  test("a missing key reports (no value: missing or expired)") {
    assert(mismatch(optIn, "a", none).getMessage.contains("🔥      Found: (no value: missing or expired)\n"))
  }

  test("under All, the message shows ? for expected and found and still shows the key") {
    val message = mismatch(all, "secret-expected", "secret-found".some).getMessage
    assert(message.contains("🔥        Key: k\n"), clue(message))
    assert(message.contains("🔥   Expected: ?\n"), clue(message))
    assert(message.contains("🔥      Found: ?\n"), clue(message))
    assert(!message.contains("secret"), clue(message))
  }

  test("a multi-line value keeps every line prefixed") {
    val message = mismatch(optIn, "line1\nline2", "b".some).getMessage
    val reportLines = message.linesIterator.takeWhile(!_.startsWith(className)).toList.dropRight(1)
    assert(reportLines.forall(_.startsWith("🔥")), clue(reportLines))
    assert(reportLines.exists(_.endsWith("Expected: line1")), clue(reportLines))
    assert(reportLines.exists(_.endsWith(" line2")), clue(reportLines))
  }

  test("a CRLF-separated value with an empty line renders without carriage returns or trailing spaces on continuation lines") {
    val message = mismatch(optIn, "line1\r\n\r\nline3", "b".some).getMessage
    assert(!message.contains("\r"), clue(message))
    val continuationLines = message.linesIterator.dropWhile(!_.endsWith("Expected: line1")).slice(1, 3).toList
    assertEquals(continuationLines, List("🔥", "🔥" + " " * 13 + "line3"))
  }

  test("the exception keeps its typed fields") {
    val exception = mismatch(all, "a", "b".some)
    assertEquals(exception.operation, CompareAndSetOperation.updateExisting)
    assertEquals(exception.key, "k")
    assertEquals(exception.expected, "a")
    assertEquals(exception.obtained, "b".some)
  }
}
