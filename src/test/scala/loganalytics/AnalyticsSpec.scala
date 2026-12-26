package loganalytics

import loganalytics.analytics.{DetectionConfig, ErrorAnalytics, SecurityAnalytics, TrafficAnalytics}
import loganalytics.parser.AccessLogParser
import loganalytics.transform.LogTransformer
import org.scalatest.funsuite.AnyFunSuite

class AnalyticsSpec extends AnyFunSuite with SparkSpecSupport {
  test("computes exact traffic and HTTP error totals for a tiny log set") {
    val lines = Seq(
      "client-a - - [10/Dec/2026:10:00:01 +0000] \"GET /a HTTP/1.1\" 200 100",
      "client-b - - [10/Dec/2026:10:00:20 +0000] \"GET /missing HTTP/1.1\" 404 0",
      "client-a - - [10/Dec/2026:10:01:01 +0000] \"GET /b HTTP/1.1\" 500 40",
      "client-a - - [10/Dec/2026:10:01:40 +0000] \"GET /a HTTP/1.1\" 200 -"
    )
    val activeSpark = spark
    import activeSpark.implicits._
    val raw = lines.toDS().toDF("value")
    val clean = LogTransformer.transform(AccessLogParser.parse(raw)).cleanLogs

    val traffic = TrafficAnalytics.analyze(clean)(spark)
    val trafficRow = traffic.summary.first()
    assert(trafficRow.getAs[Long]("total_requests") == 4L)
    assert(trafficRow.getAs[Long]("distinct_clients") == 2L)
    assert(trafficRow.getAs[Long]("total_bytes_served") == 140L)
    assert(traffic.peakTrafficMinute.first().getAs[Long]("requests") == 2L)

    val errorSummary = ErrorAnalytics.analyze(clean)(spark).summary.first()
    assert(errorSummary.getAs[Long]("errors") == 2L)
    assert(errorSummary.getAs[Long]("total_404") == 1L)
    assert(errorSummary.getAs[Long]("total_500") == 1L)
    assert(errorSummary.getAs[java.math.BigDecimal]("error_rate_percent").doubleValue() == 50.0)
    assert(errorSummary.getAs[java.math.BigDecimal]("client_error_rate_percent").doubleValue() == 25.0)
    assert(errorSummary.getAs[java.math.BigDecimal]("server_error_rate_percent").doubleValue() == 25.0)
  }

  test("routes out of range HTTP status codes to review") {
    val activeSpark = spark
    import activeSpark.implicits._
    val raw = Seq(
      "client-a - - [10/Dec/2026:10:00:01 +0000] \"GET /bad-status HTTP/1.1\" 099 10"
    ).toDS().toDF("value")
    val result = LogTransformer.transform(AccessLogParser.parse(raw))

    assert(result.cleanLogs.count() == 0L)
    val reviewed = result.reviewLogs.select("review_reason").first()
    assert(reviewed.getAs[String]("review_reason") == "invalid_status_code")
  }

  test("applies configurable suspicious activity thresholds") {
    val activeSpark = spark
    import activeSpark.implicits._
    val raw = Seq(
      "192.0.2.44 - - [10/Dec/2026:10:00:01 +0000] \"GET /a HTTP/1.1\" 404 0",
      "192.0.2.44 - - [10/Dec/2026:10:00:20 +0000] \"GET /b HTTP/1.1\" 404 0",
      "192.0.2.44 - - [10/Dec/2026:10:00:40 +0000] \"GET /c HTTP/1.1\" 200 10"
    ).toDS().toDF("value")
    val clean = LogTransformer.transform(AccessLogParser.parse(raw)).cleanLogs
    val config = DetectionConfig(
      requestsPerMinute = 2,
      notFoundThreshold = 1,
      minRequestsForErrorRate = 3,
      errorRateThreshold = 0.5,
      distinctEndpointsPerMinute = 1
    )

    val detections = SecurityAnalytics.analyze(clean, config)(spark).detections
    val matchedRules = detections.select("rule_name").as[String].collect().toSet
    assert(matchedRules == Set(
      "high_request_frequency",
      "excessive_404_responses",
      "high_4xx_error_ratio",
      "many_distinct_endpoints"
    ))
  }
}
