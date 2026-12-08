package somsat.scoring

import com.typesafe.config.Config
import scala.jdk.CollectionConverters._
import somsat.domain.{Features, Payment, Verdict}

final case class RuleConfig(
    velocityMinCount: Int, velocityWeight: Int,
    travelMinSpeedKmh: Double, travelMinDistanceKm: Double, travelWeight: Int,
    untrustedMaxTrust: Double, untrustedWeight: Int,
    drainMinRatio: Double, drainMinAmount: BigDecimal, drainWeight: Int,
    riskyCategories: Set[String], riskyMinAmount: BigDecimal, riskyWeight: Int,
    declineAt: Int, reviewAt: Int
)

object RuleConfig {
  /** Reads the `somsat.rules` block of application.conf. */
  def from(c: Config): RuleConfig = RuleConfig(
    velocityMinCount    = c.getInt("high-velocity.min-count"),
    velocityWeight      = c.getInt("high-velocity.weight"),
    travelMinSpeedKmh   = c.getDouble("impossible-travel.min-speed-kmh"),
    travelMinDistanceKm = c.getDouble("impossible-travel.min-distance-km"),
    travelWeight        = c.getInt("impossible-travel.weight"),
    untrustedMaxTrust   = c.getDouble("untrusted-device.max-trust"),
    untrustedWeight     = c.getInt("untrusted-device.weight"),
    drainMinRatio       = c.getDouble("account-drain.min-drain-ratio"),
    drainMinAmount      = BigDecimal(c.getString("account-drain.min-amount")),
    drainWeight         = c.getInt("account-drain.weight"),
    riskyCategories     = c.getStringList("high-risk-merchant.categories").asScala.toSet,
    riskyMinAmount      = BigDecimal(c.getString("high-risk-merchant.min-amount")),
    riskyWeight         = c.getInt("high-risk-merchant.weight"),
    declineAt           = c.getInt("decline-at"),
    reviewAt            = c.getInt("review-at")
  )
}

final case class Scored(score: Int, verdict: Verdict, reasonCodes: List[String])

/** Pure function: same input, same output. No clock, no I/O, so it is easy to test. */
object Rules {

  def evaluate(p: Payment, f: Features, rc: RuleConfig): Scored = {
    val drainRatio =
      if (p.oldBalance > 0) ((p.oldBalance - p.newBalance) / p.oldBalance).toDouble else 0.0

    // Each rule: (did it fire?, reason code, weight)
    val rules = List(
      (f.velocity1h >= rc.velocityMinCount, "HIGH_VELOCITY", rc.velocityWeight),
      (f.speedKmh.exists(_ > rc.travelMinSpeedKmh) && f.distanceKm.exists(_ > rc.travelMinDistanceKm),
        "IMPOSSIBLE_TRAVEL", rc.travelWeight),
      (p.deviceTrustScore < rc.untrustedMaxTrust, "UNTRUSTED_DEVICE", rc.untrustedWeight),
      (drainRatio > rc.drainMinRatio && p.amount > rc.drainMinAmount, "ACCOUNT_DRAIN", rc.drainWeight),
      (rc.riskyCategories.contains(p.merchantCategory) && p.amount > rc.riskyMinAmount,
        "HIGH_RISK_MERCHANT", rc.riskyWeight)
    )
    val fired = rules.collect { case (true, code, weight) => (code, weight) }
    val score = fired.map(_._2).sum
    val verdict =
      if (score >= rc.declineAt) Verdict.Decline
      else if (score >= rc.reviewAt) Verdict.Review
      else Verdict.Approve
    Scored(score, verdict, fired.map(_._1))
  }
}
