package somsat.json

import java.nio.charset.StandardCharsets.UTF_8
import org.scalatest.funsuite.AnyFunSuite
import somsat.TestData._
import somsat.domain.Rejection

class ValidationSpec extends AnyFunSuite {

  private def withField(name: String, value: String): Array[Byte] = {
    val json = Validation.toJson(payment()).mapObject(_.remove(name))
    val text = json.noSpaces.dropRight(1) + s""","$name":$value}"""
    text.getBytes(UTF_8)
  }
  private def without(name: String): Array[Byte] =
    Validation.toJson(payment()).mapObject(_.remove(name)).noSpaces.getBytes(UTF_8)

  test("a valid payment parses") {
    assert(Validation.parse("U-1", bytes(payment())) == Right(payment()))
  }

  test("each kind of bad input gets its own reason code") {
    val cases = List[(Array[Byte], String)](
      (null, "EMPTY_VALUE"), // a tombstone (null value)
      "{not json".getBytes(UTF_8)              -> "MALFORMED_JSON",
      "[1,2]".getBytes(UTF_8)                  -> "MALFORMED_JSON",
      without("amount")                        -> "MISSING_FIELD:amount",
      withField("amount", "null")              -> "MISSING_FIELD:amount",
      withField("transaction_id", "\" \"")     -> "MISSING_FIELD:transaction_id",
      withField("amount", "\"ten\"")           -> "INVALID_TYPE:amount",
      withField("amount", "0")                 -> "NON_POSITIVE_AMOUNT",
      withField("lat", "90.01")                -> "LAT_OUT_OF_RANGE",
      withField("lon", "-180.5")               -> "LON_OUT_OF_RANGE",
      withField("device_trust_score", "1.2")   -> "TRUST_OUT_OF_RANGE",
      withField("new_balance", "-1")           -> "NEGATIVE_BALANCE"
    )
    cases.foreach { case (in, reason) =>
      assert(Validation.parse("U-1", in) == Left(Rejection(reason)), s"expected $reason")
    }
  }

  test("record key must equal user_id") {
    assert(Validation.parse("U-2", bytes(payment())) == Left(Rejection("KEY_MISMATCH")))
    assert(Validation.parse(null, bytes(payment())) == Left(Rejection("KEY_MISMATCH")))
  }

  test("range limits are inclusive") {
    assert(Validation.parse("U-1", withField("lat", "90")).isRight)
    assert(Validation.parse("U-1", withField("device_trust_score", "0")).isRight)
  }
}
