package somsat.it

import com.typesafe.config.ConfigFactory
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.sql.DriverManager
import java.time.Duration
import java.util.Properties
import org.apache.kafka.clients.consumer.{ConsumerConfig, KafkaConsumer}
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.kafka.common.serialization._
import org.apache.kafka.common.utils.Utils
import org.apache.kafka.streams.KafkaStreams
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.Eventually
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.time.{Millis, Seconds, Span}
import org.testcontainers.containers.PostgreSQLContainer
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.utility.DockerImageName
import scala.jdk.CollectionConverters._
import somsat.{AppConfig, Topics}
import somsat.TestData.{bytes, payment}
import somsat.sink.{PostgresSink, SinkConfig}
import somsat.streams.FraudTopology

/** Real Kafka + real PostgreSQL in Docker, real Streams app and sink in this JVM.
  * Each test uses its own topics, app id, consumer group and ID prefix, so tests do not interfere.
  */
class PipelineIntegrationSpec extends AnyFunSuite with BeforeAndAfterAll with Eventually {

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(120, Seconds), interval = Span(500, Millis))

  private val kafka = new KafkaContainer(DockerImageName.parse("apache/kafka:3.7.2"))
  private val pg = new PostgreSQLContainer(DockerImageName.parse("postgres:16"))

  override def beforeAll(): Unit = { kafka.start(); pg.start() }
  override def afterAll(): Unit = { kafka.stop(); pg.stop() }

  // ---------- helpers ----------

  private def configs(name: String, stateDir: Path): (AppConfig, SinkConfig) = {
    val c = ConfigFactory.parseString(
      s"""somsat.kafka.bootstrap = "${kafka.getBootstrapServers}"
         |somsat.topics.raw = "$name.raw"
         |somsat.topics.dlq = "$name.dlq"
         |somsat.topics.decisions = "$name.decisions"
         |somsat.streams.application-id = "$name-app"
         |somsat.streams.state-dir = "$stateDir"
         |# short timeouts so the outage test does not wait 15 s per failed call
         |somsat.postgres.url = "${pg.getJdbcUrl}&connectTimeout=2&socketTimeout=3"
         |somsat.postgres.user = "${pg.getUsername}"
         |somsat.postgres.password = "${pg.getPassword}"
         |somsat.sink.group-id = "$name-sink"
         |somsat.sink.retry-max = 1s
         |""".stripMargin).withFallback(ConfigFactory.load()).resolve()
    (AppConfig.from(c), SinkConfig.from(c))
  }

  /** The Streams app and the sink, as two separately stoppable parts. */
  private final class Pipeline(cfg: AppConfig, sc: SinkConfig) {
    Topics.ensure(cfg)
    val streams = new KafkaStreams(FraudTopology.build(cfg), cfg.streamsProps)
    streams.start()
    private val sink = new PostgresSink(cfg, sc)
    private val sinkThread = new Thread(() => sink.run())
    sinkThread.start()
    def sinkAlive: Boolean = sinkThread.isAlive
    def stop(): Unit = { sink.stop(); sinkThread.join(30000); streams.close(Duration.ofSeconds(30)) }
  }

  private def send(cfg: AppConfig, records: Seq[(String, Array[Byte])]): Unit = {
    val p = new Properties()
    p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, cfg.bootstrap)
    p.put(ProducerConfig.ACKS_CONFIG, "all")
    val producer = new KafkaProducer[String, Array[Byte]](p, new StringSerializer, new ByteArraySerializer)
    try records.foreach { case (k, v) => producer.send(new ProducerRecord(cfg.rawTopic, k, v)) }
    finally producer.close()
  }

  /** (rows, distinct transaction_ids) in PostgreSQL for IDs with this prefix. */
  private def dbCount(prefix: String): (Int, Int) = {
    val c = DriverManager.getConnection(pg.getJdbcUrl, pg.getUsername, pg.getPassword)
    try {
      val rs = c.createStatement().executeQuery(
        s"select count(*), count(distinct transaction_id) from decisions where transaction_id like '$prefix%'")
      rs.next(); (rs.getInt(1), rs.getInt(2))
    } finally c.close()
  }

  private def deadLetters(payloadPrefix: String): Int = {
    val c = DriverManager.getConnection(pg.getJdbcUrl, pg.getUsername, pg.getPassword)
    try {
      val rs = c.createStatement().executeQuery(
        s"select count(*) from dead_letters where payload like '$payloadPrefix%'")
      rs.next(); rs.getInt(1)
    } finally c.close()
  }

  /** How many committed messages each key has on a topic (read_committed, from the beginning). */
  private def topicKeyCounts(cfg: AppConfig, topic: String): Map[String, Int] = {
    val p = new Properties()
    p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, cfg.bootstrap)
    p.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed")
    val c = new KafkaConsumer[String, String](p, new StringDeserializer, new StringDeserializer)
    try {
      val parts = c.partitionsFor(topic).asScala.map(i => new org.apache.kafka.common.TopicPartition(topic, i.partition)).asJava
      c.assign(parts); c.seekToBeginning(parts)
      val end = c.endOffsets(parts).asScala // for read_committed: the last stable offset
      val keys = scala.collection.mutable.ListBuffer.empty[String]
      while (parts.asScala.exists(tp => c.position(tp) < end(tp)))
        c.poll(Duration.ofMillis(200)).asScala.foreach(r => keys += r.key)
      keys.groupBy(identity).view.mapValues(_.size).toMap
    } finally c.close()
  }

  private def payments(prefix: String, n: Int, users: Int) = {
    val now = System.currentTimeMillis()
    (0 until n).map { i =>
      val p = payment(id = s"$prefix-$i", user = s"$prefix-U-${i % users}", time = now + i * 1000L)
      (p.userId, bytes(p))
    }
  }

  private def withPipeline[A](name: String)(f: (AppConfig, Pipeline) => A): A = {
    val (cfg, sc) = configs(name, Files.createTempDirectory(name))
    val pipe = new Pipeline(cfg, sc)
    try f(cfg, pipe) finally pipe.stop()
  }

  // ---------- tests ----------

  test("end-to-end: duplicates and bad input over 3 partitions -> every payment stored once") {
    withPipeline("e2e") { (cfg, _) =>
      val good = payments("e2e", 200, users = 20)
      val dups = good.take(40) // client retries: identical key and bytes
      val bad = (0 until 10).map(i => ("e2e-U-0", s"{e2e-bad-$i".getBytes(UTF_8)))
      send(cfg, good ++ dups ++ bad)

      eventually { assert(dbCount("e2e-") == ((200, 200))) }
      eventually { assert(deadLetters("{e2e-bad") == 10) }
      // Dedup in Kafka Streams worked by itself, before the database key:
      val perId = topicKeyCounts(cfg, cfg.decisionsTopic)
      assert(perId.size == 200 && perId.values.forall(_ == 1))
    }
  }

  test("same transaction_id under two users on different partitions: Streams misses it, the DB key catches it") {
    withPipeline("xp") { (cfg, _) =>
      def partition(user: String) = Utils.toPositive(Utils.murmur2(user.getBytes(UTF_8))) % cfg.partitions
      val userA = "xp-U-a"
      val userB = Iterator.from(0).map(i => s"xp-U-$i").find(u => partition(u) != partition(userA)).get
      val now = System.currentTimeMillis()
      send(cfg, Seq(
        userA -> bytes(payment(id = "xp-1", user = userA, time = now)),
        userB -> bytes(payment(id = "xp-1", user = userB, time = now))))

      eventually { assert(topicKeyCounts(cfg, cfg.decisionsTopic).get("xp-1").contains(2)) } // known gap
      eventually { assert(dbCount("xp-") == ((1, 1))) }                                       // caught here
    }
  }

  test("database outage: stream keeps deciding, sink retries, nothing lost or duplicated") {
    withPipeline("out") { (cfg, pipe) =>
      val docker = pg.getDockerClient
      docker.pauseContainerCmd(pg.getContainerId).exec()
      try {
        send(cfg, payments("out", 100, users = 10))
        // Streams is not affected by the DB: all 100 decisions reach Kafka while the DB is down.
        eventually { assert(topicKeyCounts(cfg, cfg.decisionsTopic).size == 100) }
        Thread.sleep(5000) // let the sink fail and retry a few times
        assert(pipe.sinkAlive)
      } finally docker.unpauseContainerCmd(pg.getContainerId).exec()

      eventually { assert(dbCount("out-") == ((100, 100))) }
    }
  }

  test("restart recovery: local state deleted, dedup store rebuilt from changelog, retries still dropped") {
    val stateDir = Files.createTempDirectory("rr")
    val (cfg, sc) = configs("rr", stateDir)
    val batchA = payments("rr-a", 50, users = 5)

    val first = new Pipeline(cfg, sc)
    try {
      send(cfg, batchA)
      eventually { assert(dbCount("rr-a-") == ((50, 50))) }
    } finally first.stop()

    // Simulate losing the machine's disk: the RocksDB stores are gone.
    // Only the changelog topics in Kafka can bring the dedup store back.
    deleteRecursively(stateDir)

    val second = new Pipeline(cfg, sc)
    try {
      val now = System.currentTimeMillis() + 3600L * 1000 // later than batch A for every user
      val batchB = (0 until 50).map { i =>
        val p = payment(id = s"rr-b-$i", user = s"rr-a-U-${i % 5}", time = now + i * 1000L)
        (p.userId, bytes(p))
      }
      send(cfg, batchA ++ batchB) // batch A again = retries after the restart
      eventually { assert(dbCount("rr-b-") == ((50, 50))) }
      eventually { assert(dbCount("rr-a-") == ((50, 50))) }
      // The decisive check is in Kafka, not the DB: batch A was NOT decided a second time.
      val perId = topicKeyCounts(cfg, cfg.decisionsTopic)
      assert(perId.count(_._1.startsWith("rr-a-")) == 50 && perId.filter(_._1.startsWith("rr-a-")).values.forall(_ == 1))
      assert(perId.count(_._1.startsWith("rr-b-")) == 50)
    } finally second.stop()
  }

  private def deleteRecursively(p: Path): Unit =
    Files.walk(p).sorted(java.util.Comparator.reverseOrder()).forEach(f => Files.delete(f))
}
