package somsat

import com.typesafe.config.{Config, ConfigFactory}
import java.util.Properties
import org.apache.kafka.streams.StreamsConfig
import somsat.features.FeatureSettings
import somsat.scoring.RuleConfig

final case class AppConfig(
    bootstrap: String,
    rawTopic: String,
    dlqTopic: String,
    decisionsTopic: String,
    partitions: Int,
    applicationId: String,
    stateDir: String,
    commitIntervalMs: Int,
    dedupTtlMs: Long,
    dedupPurgeMs: Long,
    features: FeatureSettings,
    rules: RuleConfig
) {

  def streamsProps: Properties = {
    val p = new Properties()
    p.put(StreamsConfig.APPLICATION_ID_CONFIG, applicationId) // also the consumer group id
    p.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
    // Read, state updates, output and offset commit are one Kafka transaction.
    p.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2)
    p.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, Int.box(commitIntervalMs))
    p.put(StreamsConfig.STATE_DIR_CONFIG, stateDir)
    // Changelog and repartition topics: 1 replica because there is one local broker.
    p.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, Int.box(1))
    p
  }
}

object AppConfig {
  def load(): AppConfig = from(ConfigFactory.load())

  def from(root: Config): AppConfig = {
    val c = root.getConfig("somsat")
    AppConfig(
      bootstrap        = c.getString("kafka.bootstrap"),
      rawTopic         = c.getString("topics.raw"),
      dlqTopic         = c.getString("topics.dlq"),
      decisionsTopic   = c.getString("topics.decisions"),
      partitions       = c.getInt("topics.partitions"),
      applicationId    = c.getString("streams.application-id"),
      stateDir         = c.getString("streams.state-dir"),
      commitIntervalMs = c.getInt("streams.commit-interval-ms"),
      dedupTtlMs       = c.getDuration("dedup.ttl").toMillis,
      dedupPurgeMs     = c.getDuration("dedup.purge-interval").toMillis,
      features         = FeatureSettings(
        windowMs          = c.getDuration("features.window").toMillis,
        allowedLatenessMs = c.getDuration("features.allowed-lateness").toMillis,
        maxPoints         = c.getInt("features.max-points")),
      rules            = RuleConfig.from(c.getConfig("rules"))
    )
  }
}
