package somsat.scoring

import org.scalatest.funsuite.AnyFunSuite
import somsat.TestData._
import somsat.domain.{Features, Verdict}

class RulesSpec extends AnyFunSuite {
  private val rc = config.rules
  private val none = Features.FirstEvent

  test("an ordinary payment is approved with no reasons") {
    assert(Rules.evaluate(payment(), none, rc) == Scored(0, Verdict.Approve, Nil))
  }

  test("HIGH_VELOCITY fires at exactly the minimum count, not below") {
    assert(Rules.evaluate(payment(), none.copy(velocity1h = 6), rc).reasonCodes == List("HIGH_VELOCITY"))
    assert(Rules.evaluate(payment(), none.copy(velocity1h = 5), rc).reasonCodes == Nil)
  }

  test("IMPOSSIBLE_TRAVEL needs both high speed and real distance") {
    val far = Features(2, Some(1000.0), Some(2000.0))
    assert(Rules.evaluate(payment(), far, rc).reasonCodes == List("IMPOSSIBLE_TRAVEL"))
    // GPS noise: very fast but only 1 km apart (e.g. two events 1 second apart) must not fire
    assert(Rules.evaluate(payment(), Features(2, Some(1.0), Some(3600.0)), rc).reasonCodes == Nil)
    assert(Rules.evaluate(payment(), Features(2, Some(1000.0), Some(900.0)), rc).reasonCodes == Nil)
  }

  test("UNTRUSTED_DEVICE is strictly below the threshold") {
    assert(Rules.evaluate(payment(trust = 0.34), none, rc).reasonCodes == List("UNTRUSTED_DEVICE"))
    assert(Rules.evaluate(payment(trust = 0.35), none, rc).reasonCodes == Nil)
  }

  test("ACCOUNT_DRAIN needs a large share of the balance and a large amount") {
    assert(Rules.evaluate(payment(amount = 20000, oldBal = 21000, newBal = 1000), none, rc)
      .reasonCodes == List("ACCOUNT_DRAIN"))
    assert(Rules.evaluate(payment(amount = 900, oldBal = 1000, newBal = 100), none, rc).reasonCodes == Nil)
    assert(Rules.evaluate(payment(amount = 20000, oldBal = 0, newBal = 0), none, rc).reasonCodes == Nil)
  }

  test("HIGH_RISK_MERCHANT needs a listed category and a large amount") {
    assert(Rules.evaluate(payment(amount = 30000, oldBal = 100000, newBal = 70000, category = "crypto_exchange"),
      none, rc).reasonCodes == List("HIGH_RISK_MERCHANT"))
    assert(Rules.evaluate(payment(amount = 30000, oldBal = 100000, newBal = 70000), none, rc).reasonCodes == Nil)
  }

  test("weights add up; thresholds pick REVIEW and DECLINE") {
    assert(Rules.evaluate(payment(trust = 0.1), none, rc).verdict == Verdict.Approve) // 25
    assert(Rules.evaluate(payment(), none.copy(velocity1h = 9), rc).verdict == Verdict.Review) // 30
    val both = Rules.evaluate(payment(trust = 0.1), Features(9, Some(1000.0), Some(2000.0)), rc)
    assert(both == Scored(95, Verdict.Decline, List("HIGH_VELOCITY", "IMPOSSIBLE_TRAVEL", "UNTRUSTED_DEVICE")))
  }
}
