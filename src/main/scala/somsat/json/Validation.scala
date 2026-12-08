package somsat.json

import io.circe.{Decoder, HCursor, Json, parser}
import java.nio.charset.StandardCharsets.UTF_8
import somsat.domain.{Payment, Rejection}

/** Turns raw bytes into a Payment, or explains in one reason code why not.
  * The for-comprehension stops at the first Left, so a record gets exactly one reason.
  */
object Validation {

  def parse(key: String, bytes: Array[Byte]): Either[Rejection, Payment] =
    for {
      text   <- Option(bytes).filter(_.nonEmpty).map(new String(_, UTF_8)).toRight(Rejection("EMPTY_VALUE"))
      json   <- parser.parse(text).left.map(_ => Rejection("MALFORMED_JSON"))
      _      <- check(json.isObject, "MALFORMED_JSON")
      c       = json.hcursor
      txnId  <- nonEmpty(c, "transaction_id")
      userId <- nonEmpty(c, "user_id")
      amount <- field[BigDecimal](c, "amount")
      cur    <- nonEmpty(c, "currency")
      cat    <- nonEmpty(c, "merchant_category")
      chan   <- nonEmpty(c, "channel")
      trust  <- field[Double](c, "device_trust_score")
      oldBal <- field[BigDecimal](c, "old_balance")
      newBal <- field[BigDecimal](c, "new_balance")
      evTime <- field[Long](c, "event_time")
      lat    <- field[Double](c, "lat")
      lon    <- field[Double](c, "lon")
      sentAt <- field[Long](c, "sent_at")
      _      <- check(amount > 0, "NON_POSITIVE_AMOUNT")
      _      <- check(lat >= -90 && lat <= 90, "LAT_OUT_OF_RANGE")
      _      <- check(lon >= -180 && lon <= 180, "LON_OUT_OF_RANGE")
      _      <- check(trust >= 0 && trust <= 1, "TRUST_OUT_OF_RANGE")
      _      <- check(oldBal >= 0 && newBal >= 0, "NEGATIVE_BALANCE")
      // Dedup and per-user state live in the partition chosen by the key,
      // so a record whose key is not its user_id would use the wrong state.
      _      <- check(key == userId, "KEY_MISMATCH")
    } yield Payment(txnId, userId, amount, cur, cat, chan, trust, oldBal, newBal, evTime, lat, lon, sentAt)

  private def check(ok: Boolean, reason: String): Either[Rejection, Unit] =
    if (ok) Right(()) else Left(Rejection(reason))

  /** Absent or null is MISSING_FIELD; present but the wrong type is INVALID_TYPE. */
  private def field[A: Decoder](c: HCursor, name: String): Either[Rejection, A] = {
    val f = c.downField(name)
    if (f.focus.forall(_.isNull)) Left(Rejection(s"MISSING_FIELD:$name"))
    else f.as[A].left.map(_ => Rejection(s"INVALID_TYPE:$name"))
  }

  private def nonEmpty(c: HCursor, name: String): Either[Rejection, String] =
    field[String](c, name).flatMap(s => if (s.trim.isEmpty) Left(Rejection(s"MISSING_FIELD:$name")) else Right(s))

  /** Used by tests and the generator to build valid input. */
  def toJson(p: Payment): Json = Json.obj(
    "transaction_id"     -> Json.fromString(p.transactionId),
    "user_id"            -> Json.fromString(p.userId),
    "amount"             -> Json.fromBigDecimal(p.amount),
    "currency"           -> Json.fromString(p.currency),
    "merchant_category"  -> Json.fromString(p.merchantCategory),
    "channel"            -> Json.fromString(p.channel),
    "device_trust_score" -> Json.fromDoubleOrNull(p.deviceTrustScore),
    "old_balance"        -> Json.fromBigDecimal(p.oldBalance),
    "new_balance"        -> Json.fromBigDecimal(p.newBalance),
    "event_time"         -> Json.fromLong(p.eventTime),
    "lat"                -> Json.fromDoubleOrNull(p.lat),
    "lon"                -> Json.fromDoubleOrNull(p.lon),
    "sent_at"            -> Json.fromLong(p.sentAt)
  )
}
