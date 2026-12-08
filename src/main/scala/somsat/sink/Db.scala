package somsat.sink

import io.circe.{HCursor, parser}
import java.sql.{Connection, DriverManager, PreparedStatement, Timestamp, Types}
import org.apache.kafka.clients.consumer.ConsumerRecord
import scala.io.Source

/** The SQL side of the sink. Plain JDBC: every statement is visible, nothing is generated. */
object Db {

  def connect(sc: SinkConfig): Connection = {
    val c = DriverManager.getConnection(sc.pgUrl, sc.pgUser, sc.pgPassword)
    c.setAutoCommit(false) // one DB transaction per Kafka batch
    c
  }

  def createSchema(c: Connection): Unit = {
    val sql = Source.fromResource("schema.sql").mkString
    val st = c.createStatement()
    try st.execute(sql) finally st.close()
    c.commit()
  }

  // ON CONFLICT DO NOTHING: if this transaction_id is already stored, the insert does nothing
  // and returns update count 0. That is the whole idempotence mechanism.
  val InsertDecision: String =
    """INSERT INTO decisions (transaction_id, user_id, amount, merchant_category, channel,
      |  velocity_1h, distance_km, speed_kmh, score, decision, reason_codes,
      |  event_time, sent_at, decided_at)
      |VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      |ON CONFLICT (transaction_id) DO NOTHING""".stripMargin

  val InsertDeadLetter: String =
    """INSERT INTO dead_letters (src_topic, src_partition, src_offset, reason, payload)
      |VALUES (?, ?, ?, ?, ?)
      |ON CONFLICT (src_topic, src_partition, src_offset) DO NOTHING""".stripMargin

  final case class BatchResult(decisionsInserted: Int, decisionsSkipped: Int, deadLettersInserted: Int)

  /** Writes one batch in one DB transaction. Throws on any SQL error; the caller retries the whole batch. */
  def writeBatch(c: Connection, decisionsTopic: String,
                 records: Seq[ConsumerRecord[String, String]]): BatchResult = {
    val dec = c.prepareStatement(InsertDecision)
    val dl  = c.prepareStatement(InsertDeadLetter)
    try {
      var nDec, nDl = 0
      records.foreach { r =>
        if (r.topic == decisionsTopic) {
          parser.parse(r.value).map(_.hcursor) match {
            case Right(j) if bindDecision(dec, c, j) => dec.addBatch(); nDec += 1
            case _ =>
              // Our own output should always parse. If it does not, keep it instead of
              // dropping it or crashing in a loop: store it as a dead letter.
              bindDeadLetter(dl, r.topic, r.partition, r.offset, "SINK_PARSE_ERROR", r.value)
              dl.addBatch(); nDl += 1
          }
        } else {
          val j = parser.parse(r.value).toOption.map(_.hcursor)
          // Store the ORIGINAL source position from the DLQ record, so replays map back to payments.raw.
          bindDeadLetter(dl,
            j.flatMap(_.get[String]("src_topic").toOption).getOrElse(r.topic),
            j.flatMap(_.get[Int]("src_partition").toOption).getOrElse(r.partition),
            j.flatMap(_.get[Long]("src_offset").toOption).getOrElse(r.offset),
            j.flatMap(_.get[String]("reason").toOption).getOrElse("UNKNOWN"),
            j.flatMap(_.get[String]("payload").toOption).getOrElse(r.value))
          dl.addBatch(); nDl += 1
        }
      }
      val decCounts = if (nDec > 0) dec.executeBatch().toSeq else Seq.empty
      val dlCounts  = if (nDl > 0) dl.executeBatch().toSeq else Seq.empty
      c.commit()
      val inserted = decCounts.count(_ == 1)
      BatchResult(inserted, decCounts.size - inserted, dlCounts.count(_ == 1))
    } finally { dec.close(); dl.close() }
  }

  /** Returns false if a required field is missing. */
  private def bindDecision(st: PreparedStatement, c: Connection, j: HCursor): Boolean = {
    val ok = for {
      id    <- j.get[String]("transaction_id")
      user  <- j.get[String]("user_id")
      amt   <- j.get[BigDecimal]("amount")
      cat   <- j.get[String]("merchant_category")
      chan  <- j.get[String]("channel")
      vel   <- j.get[Int]("velocity_1h")
      dist  <- j.get[Option[Double]]("distance_km")
      speed <- j.get[Option[Double]]("speed_kmh")
      score <- j.get[Int]("score")
      verd  <- j.get[String]("decision")
      codes <- j.get[List[String]]("reason_codes")
      ev    <- j.get[Long]("event_time")
      sent  <- j.get[Long]("sent_at")
      dec   <- j.get[Long]("decided_at")
    } yield {
      st.setString(1, id); st.setString(2, user); st.setBigDecimal(3, amt.bigDecimal)
      st.setString(4, cat); st.setString(5, chan); st.setInt(6, vel)
      dist.fold(st.setNull(7, Types.DOUBLE))(st.setDouble(7, _))
      speed.fold(st.setNull(8, Types.DOUBLE))(st.setDouble(8, _))
      st.setInt(9, score); st.setString(10, verd)
      st.setArray(11, c.createArrayOf("text", codes.toArray[AnyRef]))
      st.setTimestamp(12, new Timestamp(ev)); st.setTimestamp(13, new Timestamp(sent))
      st.setTimestamp(14, new Timestamp(dec))
    }
    ok.isRight
  }

  private def bindDeadLetter(st: PreparedStatement, topic: String, part: Int, off: Long,
                             reason: String, payload: String): Unit = {
    st.setString(1, topic); st.setInt(2, part); st.setLong(3, off)
    st.setString(4, reason); st.setString(5, payload)
  }
}
