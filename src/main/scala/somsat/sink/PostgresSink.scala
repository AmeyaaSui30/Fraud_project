package somsat.sink

import java.sql.{Connection, SQLException}
import java.time.Duration
import java.util.{Collection => JCollection, Properties}
import java.util.concurrent.CountDownLatch
import org.apache.kafka.clients.consumer._
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.WakeupException
import org.apache.kafka.common.serialization.StringDeserializer
import org.slf4j.LoggerFactory
import scala.jdk.CollectionConverters._
import somsat.{AppConfig, Topics}

/** Copies payments.decisions and payments.dlq into PostgreSQL.
  *
  * Delivery is AT-LEAST-ONCE: write the batch, commit the DB transaction, THEN commit Kafka offsets.
  * A crash between the two commits re-delivers the batch; ON CONFLICT DO NOTHING makes that harmless.
  * This is where exactly-once ends: PostgreSQL is not part of the Kafka transaction.
  */
final class PostgresSink(cfg: AppConfig, sc: SinkConfig) {
  private val log = LoggerFactory.getLogger(getClass)

  @volatile private var running = true
  @volatile private var rebalanced = false
  private var conn: Connection = _
  private var inserted, skipped, deadLetters = 0L

  private val consumer: KafkaConsumer[String, String] = {
    val p = new Properties()
    p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, cfg.bootstrap)
    p.put(ConsumerConfig.GROUP_ID_CONFIG, sc.groupId)
    p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false")       // we commit only after the DB commit
    p.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed") // never see aborted Streams output
    p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
    p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, Int.box(sc.maxPollRecords))
    new KafkaConsumer[String, String](p, new StringDeserializer, new StringDeserializer)
  }

  /** Notes any rebalance. If one happens while a batch is being retried, that batch is dropped
    * from memory and re-read from the committed offsets.
    */
  private val listener = new ConsumerRebalanceListener {
    def onPartitionsRevoked(ps: JCollection[TopicPartition]): Unit = rebalanced = true
    def onPartitionsAssigned(ps: JCollection[TopicPartition]): Unit = rebalanced = true
  }

  def stop(): Unit = { running = false; consumer.wakeup() }

  def run(): Unit = {
    withRetry(c => Db.createSchema(c)) // also waits for the DB at startup
    consumer.subscribe(List(cfg.decisionsTopic, cfg.dlqTopic).asJava, listener)
    var lastLog = System.currentTimeMillis()
    try {
      while (running) {
        val records = consumer.poll(Duration.ofMillis(500))
        if (!records.isEmpty) {
          rebalanced = false
          val batch = records.asScala.toSeq
          val result = withRetry(c => Db.writeBatch(c, cfg.decisionsTopic, batch))
          result match {
            case Some(r) if !rebalanced =>
              commitOrRewind()
              inserted += r.decisionsInserted; skipped += r.decisionsSkipped; deadLetters += r.deadLettersInserted
            case _ =>
              // Rebalanced (or stopping) during the retry: positions may no longer match what
              // was written. Go back to the committed offsets; re-writing is harmless.
              rewindToCommitted()
          }
        }
        if (System.currentTimeMillis() - lastLog > 10000) {
          log.info(s"decisions inserted=$inserted duplicates_skipped=$skipped dead_letters=$deadLetters")
          lastLog = System.currentTimeMillis()
        }
      }
    } catch {
      case _: WakeupException if !running => () // normal shutdown
    } finally {
      log.info(s"final: decisions inserted=$inserted duplicates_skipped=$skipped dead_letters=$deadLetters")
      consumer.close()
      closeConn()
    }
  }

  /** Runs `f` until it succeeds. While the DB is down, partitions are paused and poll() keeps
    * being called with nothing returned: this keeps the consumer in its group
    * (max.poll.interval.ms) without reading more data into memory. Kafka buffers instead.
    */
  private def withRetry[A](f: Connection => A): Option[A] = {
    val delays = Backoff.delays(sc.retryInitialMs, sc.retryMaxMs)
    var attempt = 1
    var result: Option[A] = None
    while (result.isEmpty && running) {
      try {
        if (conn == null) conn = Db.connect(sc)
        result = Some(f(conn))
      } catch {
        case e: SQLException =>
          closeConn() // the connection may be broken; open a fresh one next attempt
          val d = delays.next()
          log.warn(s"DB write failed (attempt $attempt): ${e.getMessage.takeWhile(_ != '\n')}; retry in $d ms")
          pausedWait(d)
          attempt += 1
      }
    }
    if (attempt > 1 && result.isDefined) log.info(s"DB write succeeded after $attempt attempts")
    result
  }

  private def pausedWait(ms: Long): Unit =
    // At startup (schema creation) we are not subscribed yet, and poll() would throw.
    if (consumer.subscription().isEmpty) Thread.sleep(ms) else pausedPoll(ms)

  private def pausedPoll(ms: Long): Unit = {
    val assigned = consumer.assignment()
    consumer.pause(assigned)
    val deadline = System.currentTimeMillis() + ms
    while (running && System.currentTimeMillis() < deadline) {
      try {
        // Paused partitions return nothing. Records here can only come from partitions newly
        // assigned by a rebalance; they are discarded and re-read after rewindToCommitted().
        if (!consumer.poll(Duration.ofMillis(math.min(100, deadline - System.currentTimeMillis()))).isEmpty)
          rebalanced = true
      } catch { case _: WakeupException => () }
    }
    consumer.resume(consumer.assignment())
  }

  private def commitOrRewind(): Unit =
    try consumer.commitSync()
    catch {
      case e: CommitFailedException =>
        // We lost the partitions before committing; another member will redo them. Idempotent.
        log.warn(s"offset commit failed, will re-read: ${e.getMessage}")
        rewindToCommitted()
    }

  private def rewindToCommitted(): Unit = {
    val parts = consumer.assignment()
    if (!parts.isEmpty) {
      val committed = consumer.committed(parts)
      parts.asScala.foreach { tp =>
        Option(committed.get(tp)) match {
          case Some(o) => consumer.seek(tp, o.offset)
          case None    => consumer.seekToBeginning(List(tp).asJava)
        }
      }
    }
  }

  private def closeConn(): Unit = {
    if (conn != null) try conn.close() catch { case _: SQLException => () }
    conn = null
  }
}

object PostgresSink {
  def main(args: Array[String]): Unit = {
    val cfg = AppConfig.load()
    Topics.ensure(cfg)
    val sink = new PostgresSink(cfg, SinkConfig.load())
    val finished = new CountDownLatch(1)
    sys.addShutdownHook { sink.stop(); finished.await() } // wait so offsets/DB are closed cleanly
    try sink.run() finally finished.countDown()
  }
}
