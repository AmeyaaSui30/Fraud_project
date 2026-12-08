package somsat.sink

import org.scalatest.funsuite.AnyFunSuite

class BackoffSpec extends AnyFunSuite {
  test("delays double and stop growing at the cap") {
    assert(Backoff.delays(200, 10000).take(9).toList ==
      List(200, 400, 800, 1600, 3200, 6400, 10000, 10000, 10000))
  }
}
