package somsat.sink

import com.typesafe.config.{Config, ConfigFactory}

final case class SinkConfig(
    pgUrl: String, pgUser: String, pgPassword: String,
    groupId: String, maxPollRecords: Int,
    retryInitialMs: Long, retryMaxMs: Long
)

object SinkConfig {
  def load(): SinkConfig = from(ConfigFactory.load())

  def from(root: Config): SinkConfig = {
    val c = root.getConfig("somsat")
    SinkConfig(
      pgUrl          = c.getString("postgres.url"),
      pgUser         = c.getString("postgres.user"),
      pgPassword     = c.getString("postgres.password"),
      groupId        = c.getString("sink.group-id"),
      maxPollRecords = c.getInt("sink.max-poll-records"),
      retryInitialMs = c.getDuration("sink.retry-initial").toMillis,
      retryMaxMs     = c.getDuration("sink.retry-max").toMillis
    )
  }
}

/** Exponential backoff: initial, 2x, 4x, ... capped at max. Retries never stop:
  * giving up would mean either dropping data or crashing into the same outage.
  */
object Backoff {
  def delays(initialMs: Long, maxMs: Long): Iterator[Long] =
    Iterator.iterate(initialMs)(d => math.min(d * 2, maxMs))
}
