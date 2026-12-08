package somsat.streams

import org.apache.kafka.streams.processor.api.{FixedKeyProcessor, FixedKeyProcessorContext, FixedKeyRecord}
import org.apache.kafka.streams.state.KeyValueStore
import somsat.domain.{DeadLetter, Features, Payment}
import somsat.features.{FeatureSettings, History, UserHistory}
import somsat.json.Validation

/** Computes velocity and distance from the user's stored history.
  * The input is keyed by user_id, so all of a user's events reach the same task and the
  * same store: no locking or cross-partition lookups are needed.
  */
final class EnrichProcessor(storeName: String, settings: FeatureSettings)
    extends FixedKeyProcessor[String, Payment, Either[DeadLetter, (Payment, Features)]] {

  private var ctx: FixedKeyProcessorContext[String, Either[DeadLetter, (Payment, Features)]] = _
  private var store: KeyValueStore[String, History] = _

  override def init(context: FixedKeyProcessorContext[String, Either[DeadLetter, (Payment, Features)]]): Unit = {
    ctx = context
    store = context.getStateStore[KeyValueStore[String, History]](storeName)
  }

  override def process(record: FixedKeyRecord[String, Payment]): Unit = {
    val p = record.value
    val out = UserHistory.update(Option(store.get(p.userId)), p, settings) match {
      case Right((features, history)) =>
        store.put(p.userId, history)
        Right((p, features))
      case Left(reason) =>
        val md = ctx.recordMetadata()
        Left(DeadLetter(reason,
          if (md.isPresent) md.get.topic else "unknown",
          if (md.isPresent) md.get.partition else -1,
          if (md.isPresent) md.get.offset else -1L,
          Validation.toJson(p).noSpaces))
    }
    ctx.forward(record.withValue(out))
  }
}
