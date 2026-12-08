package somsat

import java.nio.charset.StandardCharsets.UTF_8
import somsat.domain.Payment
import somsat.json.Validation

object TestData {
  val T0: Long = 1765180800000L // fixed epoch millis so tests are repeatable

  def payment(id: String = "T-1", user: String = "U-1", amount: BigDecimal = 100,
              trust: Double = 0.9, oldBal: BigDecimal = 1000, newBal: BigDecimal = 900,
              category: String = "grocery", time: Long = T0,
              lat: Double = 19.076, lon: Double = 72.877): Payment =
    Payment(id, user, amount, "INR", category, "UPI", trust, oldBal, newBal, time, lat, lon, sentAt = time)

  def bytes(p: Payment): Array[Byte] = Validation.toJson(p).noSpaces.getBytes(UTF_8)

  lazy val config: AppConfig = AppConfig.load()
}
