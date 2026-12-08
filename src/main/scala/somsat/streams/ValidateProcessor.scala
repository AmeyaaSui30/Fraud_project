package somsat.streams

import java.nio.charset.StandardCharsets.UTF_8
import org.apache.kafka.streams.processor.api.{FixedKeyProcessor, FixedKeyProcessorContext, FixedKeyRecord}
import somsat.domain.{DeadLetter, Payment}
import somsat.json.Validation

/** Validates each record. A plain mapValues cannot see the source topic, partition and
  * offset; this processor can, so each dead letter records exactly where it came from.
  * "FixedKey" means the key cannot change here, so Kafka Streams never needs to repartition.
  */
final class ValidateProcessor extends FixedKeyProcessor[String, Array[Byte], Either[DeadLetter, Payment]] {

  private var ctx: FixedKeyProcessorContext[String, Either[DeadLetter, Payment]] = _

  override def init(context: FixedKeyProcessorContext[String, Either[DeadLetter, Payment]]): Unit =
    ctx = context

  override def process(record: FixedKeyRecord[String, Array[Byte]]): Unit = {
    val result = Validation.parse(record.key, record.value).left.map { rejection =>
      val md = ctx.recordMetadata() // present for records read from a topic
      DeadLetter(
        reason       = rejection.reason,
        srcTopic     = if (md.isPresent) md.get.topic else "unknown",
        srcPartition = if (md.isPresent) md.get.partition else -1,
        srcOffset    = if (md.isPresent) md.get.offset else -1L,
        payload      = Option(record.value).map(new String(_, UTF_8)).getOrElse("")
      )
    }
    ctx.forward(record.withValue(result))
  }
}
