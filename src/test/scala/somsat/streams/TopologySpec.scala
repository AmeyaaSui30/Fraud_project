package somsat.streams

import io.circe.parser
import java.nio.charset.StandardCharsets.UTF_8
import org.apache.kafka.common.serialization.{ByteArraySerializer, StringDeserializer, StringSerializer}
import java.nio.file.Files
import org.apache.kafka.streams.{StreamsConfig, TopologyTestDriver}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import scala.jdk.CollectionConverters._
import somsat.TestData._

/** Runs the real topology in memory: no broker needed. */
class TopologySpec extends AnyFunSuite with BeforeAndAfterEach {
  private var driver: TopologyTestDriver = _

  override def beforeEach(): Unit = {
    val props = config.streamsProps
    // Own temp dir: the real app may be running and holding a lock on the configured one.
    props.put(StreamsConfig.STATE_DIR_CONFIG, Files.createTempDirectory("kstreams-test").toString)
    driver = new TopologyTestDriver(FraudTopology.build(config, () => 42L), props)
  }
  override def afterEach(): Unit = driver.close()

  private def input = driver.createInputTopic(config.rawTopic, new StringSerializer, new ByteArraySerializer)
  private def read(topic: String) =
    driver.createOutputTopic(topic, new StringDeserializer, new StringDeserializer).readKeyValuesToList()
      .asScala.map(kv => kv.key -> parser.parse(kv.value).toOption.get.hcursor).toList

  test("a valid payment becomes a decision keyed by transaction_id") {
    input.pipeInput("U-1", bytes(payment(trust = 0.1)))
    val out = read(config.decisionsTopic)
    assert(out.map(_._1) == List("T-1"))
    val d = out.head._2
    assert(d.get[String]("decision") == Right("APPROVE"))
    assert(d.get[List[String]]("reason_codes") == Right(List("UNTRUSTED_DEVICE")))
    assert(d.get[Long]("decided_at") == Right(42L))
    assert(read(config.dlqTopic).isEmpty)
  }

  test("an invalid record goes to the DLQ with reason, source offset and payload") {
    input.pipeInput("U-1", "{oops".getBytes(UTF_8))
    input.pipeInput("U-1", bytes(payment()))
    val dlq = read(config.dlqTopic)
    assert(dlq.size == 1)
    val d = dlq.head._2
    assert(d.get[String]("reason") == Right("MALFORMED_JSON"))
    assert(d.get[String]("src_topic") == Right(config.rawTopic))
    assert(d.get[Long]("src_offset") == Right(0L))
    assert(d.get[String]("payload") == Right("{oops"))
    // the bad record does not block the good one behind it
    assert(read(config.decisionsTopic).map(_._1) == List("T-1"))
  }
}
