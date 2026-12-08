package somsat.json

import io.circe.{Encoder, Json}
import java.nio.charset.StandardCharsets.UTF_8
import org.apache.kafka.common.serialization.{Deserializer, Serde, Serdes, Serializer}
import somsat.domain.{DeadLetter, Decision}

/** JSON written to the output topics. Field names are snake_case to match the PostgreSQL columns. */
object Codecs {

  implicit val decisionEncoder: Encoder[Decision] = (d: Decision) =>
    Json.obj(
      "transaction_id"    -> Json.fromString(d.transactionId),
      "user_id"           -> Json.fromString(d.userId),
      "amount"            -> Json.fromBigDecimal(d.amount),
      "merchant_category" -> Json.fromString(d.merchantCategory),
      "channel"           -> Json.fromString(d.channel),
      "velocity_1h"       -> Json.fromInt(d.features.velocity1h),
      "distance_km"       -> d.features.distanceKm.fold(Json.Null)(Json.fromDoubleOrNull),
      "speed_kmh"         -> d.features.speedKmh.fold(Json.Null)(Json.fromDoubleOrNull),
      "score"             -> Json.fromInt(d.score),
      "decision"          -> Json.fromString(d.verdict.name),
      "reason_codes"      -> Json.arr(d.reasonCodes.map(Json.fromString): _*),
      "event_time"        -> Json.fromLong(d.eventTime),
      "sent_at"           -> Json.fromLong(d.sentAt),
      "decided_at"        -> Json.fromLong(d.decidedAt)
    )

  implicit val deadLetterEncoder: Encoder[DeadLetter] = (d: DeadLetter) =>
    Json.obj(
      "reason"        -> Json.fromString(d.reason),
      "src_topic"     -> Json.fromString(d.srcTopic),
      "src_partition" -> Json.fromInt(d.srcPartition),
      "src_offset"    -> Json.fromLong(d.srcOffset),
      "payload"       -> Json.fromString(d.payload)
    )

  /** A write-only serde: the Streams app only produces these types. Readers parse the JSON themselves. */
  def writeOnly[A](implicit enc: Encoder[A]): Serde[A] = {
    val ser: Serializer[A] = (_: String, a: A) => if (a == null) null else enc(a).noSpaces.getBytes(UTF_8)
    val de: Deserializer[A] = (_: String, _: Array[Byte]) =>
      throw new UnsupportedOperationException("write-only serde")
    Serdes.serdeFrom(ser, de)
  }
}
