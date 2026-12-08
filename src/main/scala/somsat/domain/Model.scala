package somsat.domain

/** A payment that passed validation. Money is BigDecimal so amounts are exact. */
final case class Payment(
    transactionId: String,
    userId: String,
    amount: BigDecimal,
    currency: String,
    merchantCategory: String,
    channel: String,
    deviceTrustScore: Double,
    oldBalance: BigDecimal,
    newBalance: BigDecimal,
    eventTime: Long, // when the payment happened, epoch millis
    lat: Double,
    lon: Double,
    sentAt: Long // when the generator sent it, epoch millis (latency only)
)

/** Why an input record was rejected, e.g. "MISSING_FIELD:amount". */
final case class Rejection(reason: String)

/** What goes to the dead-letter topic: the reason plus where the record came from. */
final case class DeadLetter(
    reason: String,
    srcTopic: String,
    srcPartition: Int,
    srcOffset: Long,
    payload: String
)

/** Features computed by the app from per-user history. */
final case class Features(
    velocity1h: Int, // events in (t - 1h, t], including this one
    distanceKm: Option[Double], // to the previous event; None if there is none
    speedKmh: Option[Double]
)

object Features {
  /** A user's first event: only itself in the last hour, no previous location. */
  val FirstEvent: Features = Features(velocity1h = 1, distanceKm = None, speedKmh = None)
}

sealed abstract class Verdict(val name: String)
object Verdict {
  case object Approve extends Verdict("APPROVE")
  case object Review  extends Verdict("REVIEW")
  case object Decline extends Verdict("DECLINE")
}

final case class Decision(
    transactionId: String,
    userId: String,
    amount: BigDecimal,
    merchantCategory: String,
    channel: String,
    features: Features,
    score: Int,
    verdict: Verdict,
    reasonCodes: List[String],
    eventTime: Long,
    sentAt: Long,
    decidedAt: Long
)
