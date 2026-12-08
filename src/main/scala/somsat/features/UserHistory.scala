package somsat.features

import somsat.domain.{Features, Payment}

/** One past payment of a user: when and where. */
final case class Point(time: Long, lat: Double, lon: Double)

/** What the app remembers per user. `points` is sorted by event time.
  * `maxTime` is the newest event time seen for the user; it decides what counts as "too late".
  */
final case class History(points: Vector[Point], maxTime: Long)

final case class FeatureSettings(windowMs: Long, allowedLatenessMs: Long, maxPoints: Int)

/** Pure feature logic, separate from Kafka so it can be tested directly. */
object UserHistory {

  /** Minimum time gap used for speed, so two events in the same millisecond do not divide by zero. */
  val MinGapMs = 1000L

  /** Returns Left("TOO_LATE") or the features for `p` plus the updated history. */
  def update(prev: Option[History], p: Payment, s: FeatureSettings): Either[String, (Features, History)] = {
    val t = p.eventTime
    val h = prev.getOrElse(History(Vector.empty, t))

    // Points older than (maxTime - lateness - window) have been deleted, so an event
    // older than (maxTime - lateness) would get a wrong velocity. Reject it instead.
    if (prev.isDefined && t < h.maxTime - s.allowedLatenessMs) Left("TOO_LATE")
    else {
      // Velocity: stored events in (t - window, t], plus this one.
      // For a late event this counts only events up to t, not the newer ones.
      val velocity = h.points.count(pt => pt.time > t - s.windowMs && pt.time <= t) + 1

      // Previous transaction = the latest one by EVENT time at or before t (not by arrival order).
      val before = h.points.filter(_.time <= t).lastOption
      val distance = before.map(b => Geo.haversineKm(b.lat, b.lon, p.lat, p.lon))
      val speed = for (b <- before; d <- distance)
        yield d / (math.max(t - b.time, MinGapMs).toDouble / 3600000.0)

      val newMax = math.max(h.maxTime, t)
      val keepAfter = newMax - s.allowedLatenessMs - s.windowMs
      val points = (h.points :+ Point(t, p.lat, p.lon))
        .sortBy(_.time)
        // The newest point always survives (newMax > keepAfter), so an in-order event
        // always has a "previous" even after hours of inactivity.
        .filter(_.time > keepAfter)
        .takeRight(s.maxPoints) // memory bound for very busy users

      Right((Features(velocity, distance, speed), History(points, newMax)))
    }
  }
}
