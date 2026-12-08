package somsat.streams

import java.time.Duration
import org.apache.kafka.streams.processor.PunctuationType
import org.apache.kafka.streams.processor.api.{FixedKeyProcessor, FixedKeyProcessorContext, FixedKeyRecord}
import org.apache.kafka.streams.state.KeyValueStore
import org.slf4j.LoggerFactory
import scala.collection.mutable.ListBuffer
import somsat.domain.Payment

/** Drops a payment whose transaction_id was already seen within `ttlMs`.
  *
  * Store: transaction_id -> record timestamp when first seen. The store is persistent
  * (RocksDB on disk) and logged to a changelog topic; under exactly_once_v2 the store
  * update, the output and the offset commit are in the same Kafka transaction.
  *
  * Time is the Kafka record timestamp (when the producer sent it), not event_time:
  * retries happen in send time, and event_time comes from the client and may be wrong.
  */
final class DedupProcessor(storeName: String, ttlMs: Long, purgeEveryMs: Long)
    extends FixedKeyProcessor[String, Payment, Payment] {

  private val log = LoggerFactory.getLogger(getClass)
  private var ctx: FixedKeyProcessorContext[String, Payment] = _
  private var store: KeyValueStore[String, java.lang.Long] = _

  override def init(context: FixedKeyProcessorContext[String, Payment]): Unit = {
    ctx = context
    store = context.getStateStore[KeyValueStore[String, java.lang.Long]](storeName)
    // STREAM_TIME: runs as record timestamps advance, so tests are deterministic.
    // If no data arrives, nothing is purged, but then nothing is added either.
    ctx.schedule(Duration.ofMillis(purgeEveryMs), PunctuationType.STREAM_TIME, (now: Long) => purge(now))
  }

  override def process(record: FixedKeyRecord[String, Payment]): Unit = {
    val id = record.value.transactionId
    val now = record.timestamp
    val firstSeen = Option(store.get(id)).map(_.longValue)
    firstSeen match {
      case Some(seen) if now - seen <= ttlMs =>
        // Duplicate within the TTL: drop it. Nothing goes downstream.
        log.debug(s"duplicate dropped: $id")
      case _ =>
        // New, or seen so long ago that its entry expired: remember it and pass it on.
        store.put(id, now)
        ctx.forward(record)
    }
  }

  /** Deletes entries older than the TTL. Collect first, then delete: do not modify while iterating. */
  private def purge(now: Long): Unit = {
    val expired = ListBuffer.empty[String]
    val it = store.all()
    try while (it.hasNext) {
      val kv = it.next()
      if (now - kv.value.longValue > ttlMs) expired += kv.key
    } finally it.close() // RocksDB iterators hold native resources
    expired.foreach(store.delete)
  }
}
