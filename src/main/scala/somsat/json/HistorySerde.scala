package somsat.json

import io.circe.{Decoder, Encoder, parser}
import java.nio.charset.StandardCharsets.UTF_8
import org.apache.kafka.common.serialization.{Deserializer, Serde, Serdes, Serializer}
import somsat.features.{History, Point}

/** Serde for the user-history store. JSON is larger than a binary format, but it can be read
  * directly in the changelog topic, which helps when debugging.
  */
object HistorySerde {
  implicit private val pointEnc: Encoder[Point] = Encoder.forProduct3("t", "lat", "lon")(p => (p.time, p.lat, p.lon))
  implicit private val pointDec: Decoder[Point] = Decoder.forProduct3("t", "lat", "lon")(Point.apply)
  implicit private val histEnc: Encoder[History] = Encoder.forProduct2("points", "max")(h => (h.points, h.maxTime))
  implicit private val histDec: Decoder[History] = Decoder.forProduct2("points", "max")(History.apply)

  val serde: Serde[History] = {
    val ser: Serializer[History] = (_: String, h: History) =>
      if (h == null) null else histEnc(h).noSpaces.getBytes(UTF_8)
    // A corrupt store entry is a bug, not bad input: fail loudly rather than guess.
    val de: Deserializer[History] = (_: String, b: Array[Byte]) =>
      if (b == null) null else parser.decode[History](new String(b, UTF_8)).fold(e => throw e, identity)
    Serdes.serdeFrom(ser, de)
  }
}
