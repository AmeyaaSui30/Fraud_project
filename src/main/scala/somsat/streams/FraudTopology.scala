package somsat.streams

import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.{StreamsBuilder, Topology}
import org.apache.kafka.streams.kstream.{Consumed, KStream, KeyValueMapper, Named, Produced, ValueMapper}
import org.apache.kafka.streams.processor.api.{FixedKeyProcessor, FixedKeyProcessorSupplier}
import org.apache.kafka.streams.state.Stores
import scala.jdk.CollectionConverters._
import somsat.AppConfig
import somsat.domain.{DeadLetter, Decision, Features, Payment}
import somsat.json.{Codecs, HistorySerde}
import somsat.scoring.Rules

/** The processing graph:
  *   payments.raw -> validate -+-> invalid ---------------------------------> payments.dlq
  *                             +-> valid -> dedup -> enrich -+-> too late ---> payments.dlq
  *                                                           +-> score ------> payments.decisions
  * Dedup runs BEFORE enrich so a duplicate never increases velocity.
  */
object FraudTopology {

  type Validated = Either[DeadLetter, Payment]
  type Enriched  = Either[DeadLetter, (Payment, Features)]

  val DedupStore   = "dedup-store"
  val HistoryStore = "user-history-store"

  /** `clock` is a parameter so tests can control decided_at. */
  def build(cfg: AppConfig, clock: () => Long = () => System.currentTimeMillis()): Topology = {
    val builder = new StreamsBuilder()

    // Persistent (RocksDB) stores. Logging to a changelog topic is on by default:
    // that is what lets a restarted or moved task rebuild the store.
    builder.addStateStore(Stores.keyValueStoreBuilder(
      Stores.persistentKeyValueStore(DedupStore), Serdes.String(), Serdes.Long()))
    builder.addStateStore(Stores.keyValueStoreBuilder(
      Stores.persistentKeyValueStore(HistoryStore), Serdes.String(), HistorySerde.serde))

    // Values are read as raw bytes: a bad record must reach our validation code,
    // not fail inside a deserializer before we can explain why it was rejected.
    val raw: KStream[String, Array[Byte]] =
      builder.stream(cfg.rawTopic, Consumed.`with`(Serdes.String(), Serdes.ByteArray()))

    val validated: KStream[String, Validated] =
      raw.processValues(supplier(new ValidateProcessor), Named.as("validate"))

    val valid: KStream[String, Payment] =
      validated.flatMapValues[Payment](values((v: Validated) => v.toSeq.asJava))

    val deduped: KStream[String, Payment] = valid.processValues(
      supplier(new DedupProcessor(DedupStore, cfg.dedupTtlMs, cfg.dedupPurgeMs)), Named.as("dedup"), DedupStore)

    val enriched: KStream[String, Enriched] = deduped.processValues(
      supplier(new EnrichProcessor(HistoryStore, cfg.features)), Named.as("enrich"), HistoryStore)

    // Both kinds of rejection go to the same DLQ.
    val dlqSerde = Codecs.writeOnly[DeadLetter](Codecs.deadLetterEncoder)
    validated.flatMapValues[DeadLetter](values((v: Validated) => v.left.toSeq.asJava))
      .to(cfg.dlqTopic, Produced.`with`(Serdes.String(), dlqSerde))
    enriched.flatMapValues[DeadLetter](values((v: Enriched) => v.left.toSeq.asJava))
      .to(cfg.dlqTopic, Produced.`with`(Serdes.String(), dlqSerde))

    enriched
      .flatMapValues[(Payment, Features)](values((v: Enriched) => v.toSeq.asJava))
      .mapValues[Decision](values((pf: (Payment, Features)) => decide(pf._1, pf._2, cfg, clock())))
      // Key the output by transaction_id: that is the identity the database deduplicates on.
      // No repartition happens because nothing stateful follows; to() just writes.
      .selectKey[String](keys((_: String, d: Decision) => d.transactionId))
      .to(cfg.decisionsTopic, Produced.`with`(Serdes.String(), Codecs.writeOnly[Decision](Codecs.decisionEncoder)))

    builder.build()
  }

  def decide(p: Payment, f: Features, cfg: AppConfig, now: Long): Decision = {
    val s = Rules.evaluate(p, f, cfg.rules)
    Decision(p.transactionId, p.userId, p.amount, p.merchantCategory, p.channel,
      f, s.score, s.verdict, s.reasonCodes, p.eventTime, p.sentAt, decidedAt = now)
  }

  // Kafka Streams calls get() once per task, so each task gets its own processor instance.
  // The argument is by-name (=> P), so `new ...` runs on every call, not once here.
  private def supplier[KIn, VIn, VOut](make: => FixedKeyProcessor[KIn, VIn, VOut]) =
    new FixedKeyProcessorSupplier[KIn, VIn, VOut] { def get(): FixedKeyProcessor[KIn, VIn, VOut] = make }

  // The Java API overloads mapValues/flatMapValues, and Scala cannot pick an overload
  // from a bare lambda. These helpers build the Java interface explicitly.
  private def values[A, B](f: A => B): ValueMapper[A, B] = new ValueMapper[A, B] { def apply(a: A): B = f(a) }
  private def keys[K, V, R](f: (K, V) => R): KeyValueMapper[K, V, R] =
    new KeyValueMapper[K, V, R] { def apply(k: K, v: V): R = f(k, v) }
}
