package somsat.streams

import java.time.Duration
import java.util.concurrent.CountDownLatch
import org.apache.kafka.streams.KafkaStreams
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse
import org.slf4j.LoggerFactory
import somsat.{AppConfig, Topics}

object StreamsApp {
  private val log = LoggerFactory.getLogger(getClass)

  def main(args: Array[String]): Unit = {
    val cfg = AppConfig.load()
    // Kafka Streams refuses to start if its input topic is missing, so create topics first.
    Topics.ensure(cfg)

    val streams = new KafkaStreams(FraudTopology.build(cfg), cfg.streamsProps)
    // An unexpected error stops the app instead of silently skipping data.
    // With exactly_once_v2 the open transaction is aborted and redone after restart.
    streams.setUncaughtExceptionHandler { (e: Throwable) =>
      log.error("Stream thread failed; shutting down", e)
      StreamThreadExceptionResponse.SHUTDOWN_CLIENT
    }

    val done = new CountDownLatch(1)
    streams.setStateListener { (newState: KafkaStreams.State, _: KafkaStreams.State) =>
      log.info(s"state -> $newState")
      if (newState == KafkaStreams.State.NOT_RUNNING || newState == KafkaStreams.State.ERROR) done.countDown()
    }
    sys.addShutdownHook { streams.close(Duration.ofSeconds(10)); () }

    streams.start()
    done.await()
  }
}
