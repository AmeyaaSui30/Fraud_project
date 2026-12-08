package somsat.gen

import java.nio.charset.StandardCharsets.UTF_8
import java.util.Properties
import java.util.concurrent.atomic.AtomicLong
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.kafka.common.serialization.{ByteArraySerializer, StringSerializer}
import scala.collection.mutable.ArrayBuffer
import scala.util.Random
import somsat.{AppConfig, Topics}
import somsat.domain.Payment
import somsat.json.Validation

/** Sends synthetic payments to payments.raw, with duplicates and bad records mixed in on purpose.
  * Same seed gives the same sequence of payments (only sent_at, the wall-clock send time, differs).
  *
  * Usage: sbt "runMain somsat.gen.LoadGenerator --events 10000 --dup-rate 0.05 --bad-rate 0.02"
  */
object LoadGenerator {

  final case class Args(events: Int = 10000, dupRate: Double = 0.05, badRate: Double = 0.02,
                        users: Int = 500, seed: Long = 42L, fraudRate: Double = 0.03,
                        rate: Int = 0, manifest: Option[String] = None)

  // Home locations for synthetic users (Indian cities, lat/lon).
  private val Cities = Vector(
    (19.076, 72.877), (28.614, 77.209), (12.972, 77.595), (13.083, 80.271),
    (22.573, 88.364), (17.385, 78.487), (18.520, 73.857), (23.023, 72.571))
  private val Categories = Vector("grocery", "restaurant", "utilities", "fashion", "travel_airline",
    "atm_cash", "electronics", "crypto_exchange", "luxury_retail", "gaming_gambling")
  private val Channels = Vector("UPI", "POS", "NET_BANKING", "ATM")

  def main(argv: Array[String]): Unit = {
    val a = parseArgs(argv.toList, Args())
    val cfg = AppConfig.load()
    Topics.ensure(cfg)
    val rnd = new Random(a.seed)

    val props = new Properties()
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, cfg.bootstrap)
    props.put(ProducerConfig.ACKS_CONFIG, "all")
    // Idempotent producer: the broker drops duplicates caused by the producer's OWN retries.
    // It does not help when the application sends the same payment twice; that is what dedup is for.
    props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
    props.put(ProducerConfig.LINGER_MS_CONFIG, "5")
    val producer = new KafkaProducer[String, Array[Byte]](props, new StringSerializer, new ByteArraySerializer)

    val home = Vector.fill(a.users)(Cities(rnd.nextInt(Cities.size)))
    // Simulated event clock: about 3 s between payments, ending close to now.
    val startTime = System.currentTimeMillis() - a.events * 3000L
    val sentValid = ArrayBuffer.empty[(String, Array[Byte])] // for re-sending as duplicates
    var valid, dups, bad = 0
    val errors = new AtomicLong()

    def send(key: String, value: Array[Byte]): Unit =
      producer.send(new ProducerRecord(cfg.rawTopic, key, value),
        (_, e: Exception) => if (e != null) errors.incrementAndGet())

    val validIds = ArrayBuffer.empty[String]
    val t0 = System.nanoTime()
    for (i <- 0 until a.events) {
      // --rate N: send at most N events per second (0 = as fast as possible).
      if (a.rate > 0) {
        val aheadNs = t0 + i * 1000000000L / a.rate - System.nanoTime()
        if (aheadNs > 0) Thread.sleep(aheadNs / 1000000, (aheadNs % 1000000).toInt)
      }
      val roll = rnd.nextDouble()
      if (roll < a.dupRate && sentValid.nonEmpty) {
        // A client retry: identical key and bytes as a recent payment.
        val (k, v) = sentValid(sentValid.size - 1 - rnd.nextInt(math.min(sentValid.size, 1000)))
        send(k, v); dups += 1
      } else if (roll < a.dupRate + a.badRate) {
        val (k, v) = badRecord(i, rnd)
        send(k, v); bad += 1
      } else {
        val u = rnd.nextInt(a.users)
        val p = payment(s"T-${a.seed}-$i", s"U-$u", home(u), startTime + i * 3000L, a.fraudRate, rnd)
        val bytes = Validation.toJson(p).noSpaces.getBytes(UTF_8)
        send(p.userId, bytes); valid += 1
        validIds += p.transactionId
        sentValid += ((p.userId, bytes))
      }
    }
    producer.flush()
    producer.close()
    val sendSeconds = (System.nanoTime() - t0) / 1e9
    val summary = s"""{"sent_total":${a.events},"valid_unique":$valid,"duplicates_injected":$dups,""" +
      s""""bad_injected":$bad,"send_errors":${errors.get},"send_seconds":$sendSeconds,""" +
      s""""rate_limit":${a.rate},"seed":${a.seed}}"""
    println(summary)
    // The manifest tells the benchmark exactly which transaction IDs must end up in the database.
    a.manifest.foreach { path =>
      java.nio.file.Files.writeString(java.nio.file.Path.of(path), summary)
      java.nio.file.Files.writeString(java.nio.file.Path.of(path + ".ids"), validIds.mkString("\n"))
    }
  }

  private def payment(id: String, user: String, home: (Double, Double), eventTime: Long,
                      fraudRate: Double, rnd: Random): Payment = {
    val fraud = rnd.nextDouble() < fraudRate
    // Normal: within ~5 km of home. Fraud: another city (far away => impossible travel).
    val (lat, lon) =
      if (fraud && rnd.nextBoolean()) Cities(rnd.nextInt(Cities.size))
      else (home._1 + (rnd.nextDouble() - 0.5) * 0.1, home._2 + (rnd.nextDouble() - 0.5) * 0.1)
    val amountD = if (fraud) 20000 + rnd.nextDouble() * 80000 else 50 + rnd.nextDouble() * 3000
    // Fraud drains almost the whole balance; normal payments use a small part of it.
    val amount = round2(amountD)
    val oldBal = round2(if (fraud) amountD * (1.02 + rnd.nextDouble() * 0.1) else amountD * (2 + rnd.nextDouble() * 8))
    Payment(
      transactionId = id, // "T-<seed>-<n>": same seed => same IDs (a deliberate full replay)
      userId = user,
      amount = amount,
      currency = "INR",
      merchantCategory = Categories(if (fraud) 6 + rnd.nextInt(4) else rnd.nextInt(6)),
      channel = Channels(rnd.nextInt(Channels.size)),
      deviceTrustScore = round2(if (fraud) rnd.nextDouble() * 0.4 else 0.7 + rnd.nextDouble() * 0.3).toDouble,
      oldBalance = oldBal,
      newBalance = oldBal - amount,
      eventTime = eventTime,
      lat = lat, lon = lon,
      sentAt = System.currentTimeMillis()
    )
  }

  /** One of several kinds of bad input, each mapping to a DLQ reason code. */
  private def badRecord(i: Int, rnd: Random): (String, Array[Byte]) = {
    val k = s"U-bad"
    val base = s""""transaction_id":"B-$i","user_id":"$k","currency":"INR","merchant_category":"grocery",""" +
      s""""channel":"UPI","device_trust_score":0.9,"old_balance":100,"new_balance":50,""" +
      s""""event_time":${System.currentTimeMillis()},"sent_at":${System.currentTimeMillis()}"""
    val text = rnd.nextInt(5) match {
      case 0 => "{not json"
      case 1 => s"{$base,\"lat\":19.0,\"lon\":72.8}"                     // MISSING_FIELD:amount
      case 2 => s"{$base,\"amount\":-5,\"lat\":19.0,\"lon\":72.8}"       // NON_POSITIVE_AMOUNT
      case 3 => s"{$base,\"amount\":10,\"lat\":200.0,\"lon\":72.8}"      // LAT_OUT_OF_RANGE
      case _ => s"{$base,\"amount\":\"ten\",\"lat\":19.0,\"lon\":72.8}"  // INVALID_TYPE:amount
    }
    (k, text.getBytes(UTF_8))
  }

  private def round2(d: Double): BigDecimal = BigDecimal(d).setScale(2, BigDecimal.RoundingMode.HALF_UP)

  @annotation.tailrec
  private def parseArgs(l: List[String], a: Args): Args = l match {
    case "--events" :: v :: t     => parseArgs(t, a.copy(events = v.toInt))
    case "--dup-rate" :: v :: t   => parseArgs(t, a.copy(dupRate = v.toDouble))
    case "--bad-rate" :: v :: t   => parseArgs(t, a.copy(badRate = v.toDouble))
    case "--users" :: v :: t      => parseArgs(t, a.copy(users = v.toInt))
    case "--seed" :: v :: t       => parseArgs(t, a.copy(seed = v.toLong))
    case "--fraud-rate" :: v :: t => parseArgs(t, a.copy(fraudRate = v.toDouble))
    case "--rate" :: v :: t       => parseArgs(t, a.copy(rate = v.toInt))
    case "--manifest" :: v :: t   => parseArgs(t, a.copy(manifest = Some(v)))
    case Nil                      => a
    case other                    => sys.error(s"unknown arguments: $other")
  }
}
