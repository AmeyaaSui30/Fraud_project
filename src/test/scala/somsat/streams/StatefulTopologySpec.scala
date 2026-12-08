package somsat.streams

import io.circe.{HCursor, parser}
import java.nio.file.Files
import org.apache.kafka.common.serialization.{ByteArraySerializer, StringDeserializer, StringSerializer}
import org.apache.kafka.streams.{StreamsConfig, TopologyTestDriver}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import scala.jdk.CollectionConverters._
import somsat.TestData._

/** Dedup and features through the real topology, in memory. */
class StatefulTopologySpec extends AnyFunSuite with BeforeAndAfterEach {
  private var driver: TopologyTestDriver = _
  private val min = 60000L
  private val hour = 60 * min

  override def beforeEach(): Unit = {
    val props = config.streamsProps
    props.put(StreamsConfig.STATE_DIR_CONFIG, Files.createTempDirectory("kstreams-test").toString)
    driver = new TopologyTestDriver(FraudTopology.build(config, () => 0L), props)
  }
  override def afterEach(): Unit = driver.close()

  private def input = driver.createInputTopic(config.rawTopic, new StringSerializer, new ByteArraySerializer)
  /** `sendTime` is the Kafka record timestamp, which dedup uses for its TTL. */
  private def send(p: somsat.domain.Payment, sendTime: Long): Unit =
    input.pipeInput(p.userId, bytes(p), sendTime)
  private def read(topic: String): List[(String, HCursor)] =
    driver.createOutputTopic(topic, new StringDeserializer, new StringDeserializer).readKeyValuesToList()
      .asScala.map(kv => kv.key -> parser.parse(kv.value).toOption.get.hcursor).toList

  test("the same transaction sent 5 times produces exactly one decision") {
    (1 to 5).foreach(i => send(payment(), T0 + i * 1000L))
    assert(read(config.decisionsTopic).map(_._1) == List("T-1"))
  }

  test("duplicates do not inflate velocity") {
    send(payment(id = "T-1"), T0)
    send(payment(id = "T-1"), T0 + 1000)
    send(payment(id = "T-2", time = T0 + min), T0 + 2000)
    val v = read(config.decisionsTopic).map(_._2.get[Int]("velocity_1h").toOption.get)
    assert(v == List(1, 2))
  }

  test("a retry after the TTL is NOT caught here (the database key catches it)") {
    send(payment(), T0)
    send(payment(), T0 + 25 * hour)
    assert(read(config.decisionsTopic).size == 2)
  }

  test("expired entries are purged; recent ones are kept") {
    send(payment(id = "T-old"), T0)
    send(payment(id = "T-new", time = T0 + 23 * hour), T0 + 23 * hour)
    send(payment(id = "T-x", time = T0 + 25 * hour), T0 + 25 * hour) // advances stream time -> purge runs
    val store = driver.getKeyValueStore[String, java.lang.Long](FraudTopology.DedupStore)
    assert(store.get("T-old") == null)
    assert(store.get("T-new") != null)
  }

  // "Same transaction_id under two users" is not tested here: TopologyTestDriver puts every key
  // in one partition, so it cannot show the cross-partition gap. The Testcontainers suite covers it.

  test("impossible travel is detected from computed distance and speed") {
    send(payment(id = "T-1", lat = 19.076, lon = 72.877), T0)
    send(payment(id = "T-2", time = T0 + 30 * min, lat = 28.614, lon = 77.209), T0 + 1000)
    val last = read(config.decisionsTopic).last._2
    assert(last.get[List[String]]("reason_codes") == Right(List("IMPOSSIBLE_TRAVEL")))
  }

  test("out of order: late event decided correctly, earlier decision not revised, too-late to DLQ") {
    send(payment(id = "T-0", time = T0), T0)
    send(payment(id = "T-a", time = T0 + 50 * min), T0 + 1000)
    send(payment(id = "T-b", time = T0 + 10 * min), T0 + 2000)   // late, within lateness
    send(payment(id = "T-c", time = T0 - 11 * min), T0 + 3000)   // 61 min older than T-a: too late
    val decisions = read(config.decisionsTopic).map(kv => kv._1 -> kv._2.get[Int]("velocity_1h").toOption.get)
    // T-b counts T-0 and itself, not T-a (T-a is in its future).
    // T-a stays 2 although T-b arrived later and is inside T-a's hour: decisions are final.
    assert(decisions == List("T-0" -> 1, "T-a" -> 2, "T-b" -> 2))
    val dlq = read(config.dlqTopic)
    assert(dlq.map(_._2.get[String]("reason").toOption.get) == List("TOO_LATE"))
    assert(dlq.head._2.get[Long]("src_offset") == Right(3L))
  }
}
