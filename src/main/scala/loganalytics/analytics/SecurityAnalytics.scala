package loganalytics.analytics

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

final case class DetectionConfig(
    requestsPerMinute: Int = 300,
    notFoundThreshold: Int = 100,
    minRequestsForErrorRate: Int = 50,
    errorRateThreshold: Double = 0.7,
    distinctEndpointsPerMinute: Int = 100
) {
  require(requestsPerMinute > 0, "requestsPerMinute must be positive")
  require(notFoundThreshold >= 0, "notFoundThreshold cannot be negative")
  require(minRequestsForErrorRate > 0, "minRequestsForErrorRate must be positive")
  require(errorRateThreshold > 0.0 && errorRateThreshold <= 1.0,
    "errorRateThreshold must be in the range (0, 1]")
  require(distinctEndpointsPerMinute > 0, "distinctEndpointsPerMinute must be positive")
}

final case class SecurityReports(detections: DataFrame)

object SecurityAnalytics {
  def analyze(
      logs: DataFrame,
      config: DetectionConfig = DetectionConfig()
  )(implicit spark: SparkSession): SecurityReports = {
    logs.createOrReplaceTempView("access_logs")

    val highRequestRate = spark.sql(s"""
      SELECT
        client_host,
        date_trunc('minute', timestamp) AS minute,
        COUNT(*) AS requests
      FROM access_logs
      GROUP BY client_host, date_trunc('minute', timestamp)
      HAVING COUNT(*) > ${config.requestsPerMinute}
    """)

    val excessiveNotFound = spark.sql(s"""
      SELECT
        client_host,
        CAST(NULL AS TIMESTAMP) AS minute,
        COUNT(*) AS not_found_count
      FROM access_logs
      WHERE status_code = 404
      GROUP BY client_host
      HAVING COUNT(*) > ${config.notFoundThreshold}
    """)

    val highClientErrorRatio = spark.sql(s"""
      SELECT
        client_host,
        date_trunc('minute', timestamp) AS minute,
        COUNT(*) AS total_requests,
        SUM(CASE WHEN status_code BETWEEN 400 AND 499 THEN 1 ELSE 0 END) AS client_errors,
        100.0 * SUM(CASE WHEN status_code BETWEEN 400 AND 499 THEN 1 ELSE 0 END) / COUNT(*) AS error_rate_percent
      FROM access_logs
      GROUP BY client_host, date_trunc('minute', timestamp)
      HAVING COUNT(*) >= ${config.minRequestsForErrorRate}
        AND SUM(CASE WHEN status_code BETWEEN 400 AND 499 THEN 1 ELSE 0 END) * 1.0 / COUNT(*) > ${config.errorRateThreshold}
    """)

    val manyDistinctEndpoints = spark.sql(s"""
      SELECT
        client_host,
        date_trunc('minute', timestamp) AS minute,
        COUNT(DISTINCT endpoint) AS unique_endpoints
      FROM access_logs
      GROUP BY client_host, date_trunc('minute', timestamp)
      HAVING COUNT(DISTINCT endpoint) > ${config.distinctEndpointsPerMinute}
    """)

    val detections = normalize(
      highRequestRate,
      "high_request_frequency",
      "requests",
      config.requestsPerMinute.toDouble,
      "High"
    ).unionByName(normalize(
      excessiveNotFound,
      "excessive_404_responses",
      "not_found_count",
      config.notFoundThreshold.toDouble,
      "Medium"
    )).unionByName(normalize(
      highClientErrorRatio,
      "high_4xx_error_ratio",
      "error_rate_percent",
      config.errorRateThreshold * 100.0,
      "High"
    )).unionByName(normalize(
      manyDistinctEndpoints,
      "many_distinct_endpoints",
      "unique_endpoints",
      config.distinctEndpointsPerMinute.toDouble,
      "Medium"
    )).orderBy(col("severity"), col("rule_name"), desc("observed_value"))

    SecurityReports(detections)
  }

  private def normalize(
      frame: DataFrame,
      ruleName: String,
      observedColumn: String,
      threshold: Double,
      severity: String
  ): DataFrame = {
    frame.select(
      col("client_host"),
      col("minute"),
      lit(ruleName).as("rule_name"),
      col(observedColumn).cast("double").as("observed_value"),
      lit(threshold).as("threshold"),
      lit(severity).as("severity")
    )
  }
}
