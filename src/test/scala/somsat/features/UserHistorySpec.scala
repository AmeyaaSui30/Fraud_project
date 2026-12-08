package somsat.features

import org.scalatest.funsuite.AnyFunSuite
import somsat.TestData._

class UserHistorySpec extends AnyFunSuite {
  private val min = 60000L
  private val s = FeatureSettings(windowMs = 60 * min, allowedLatenessMs = 60 * min, maxPoints = 500)
  private val Mumbai = (19.076, 72.877)
  private val Delhi  = (28.614, 77.209)

  /** Feeds events in the given (arrival) order and returns each event's features. */
  private def run(events: (Long, (Double, Double))*) =
    events.foldLeft((Option.empty[History], Vector.empty[Either[String, somsat.domain.Features]])) {
      case ((h, acc), (t, (lat, lon))) =>
        UserHistory.update(h, payment(time = T0 + t, lat = lat, lon = lon), s) match {
          case Right((f, nh)) => (Some(nh), acc :+ Right(f))
          case Left(r)        => (h, acc :+ Left(r))
        }
    }._2

  test("first event: velocity 1, no distance") {
    val f = run((0L, Mumbai)).head.toOption.get
    assert(f.velocity1h == 1 && f.distanceKm.isEmpty && f.speedKmh.isEmpty)
  }

  test("velocity counts the last hour only; the boundary event exactly 1h ago is excluded") {
    val out = run((0L, Mumbai), (10 * min, Mumbai), (60 * min, Mumbai), (61 * min, Mumbai))
    assert(out.map(_.toOption.get.velocity1h) == Vector(1, 2, 2, 3))
  }

  test("Mumbai -> Delhi in 30 minutes gives ~1150 km and ~2300 km/h") {
    val f = run((0L, Mumbai), (30 * min, Delhi))(1).toOption.get
    assert(math.abs(f.distanceKm.get - 1150) < 15) // known Mumbai-Delhi great-circle distance ~1150 km
    assert(math.abs(f.speedKmh.get - f.distanceKm.get * 2) < 1e-6)
  }

  test("out of order: a late event uses history up to its own event time") {
    // Arrival order: t=0 Mumbai, t=40m Delhi, then t=10m Mumbai arrives late.
    val out = run((0L, Mumbai), (40 * min, Delhi), (10 * min, Mumbai))
    val late = out(2).toOption.get
    assert(late.velocity1h == 2)            // t=0 and itself; the t=40m event is in its future
    assert(late.distanceKm.get < 1.0)       // previous by EVENT time is t=0 Mumbai, not the Delhi one
  }

  test("an event older than allowed lateness goes to TOO_LATE; at the limit it is accepted") {
    val out = run((120 * min, Mumbai), (60 * min, Mumbai), (59 * min, Mumbai))
    assert(out(1).isRight)
    assert(out(2) == Left("TOO_LATE"))
  }

  test("after a long gap the previous location is still known") {
    val f = run((0L, Mumbai), (5 * 60 * min, Delhi))(1).toOption.get
    assert(f.velocity1h == 1 && f.distanceKm.isDefined)
  }

  test("same millisecond: speed uses a 1 s minimum gap, no division by zero") {
    val f = run((0L, Mumbai), (0L, Mumbai))(1).toOption.get
    assert(f.speedKmh.exists(v => !v.isInfinite && !v.isNaN))
  }

  test("history is bounded by maxPoints") {
    val small = s.copy(maxPoints = 3)
    val h = (0 until 10).foldLeft(Option.empty[History]) { (h, i) =>
      UserHistory.update(h, payment(time = T0 + i * 1000L), small).toOption.map(_._2)
    }
    assert(h.get.points.size == 3)
  }
}
