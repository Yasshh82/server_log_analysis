package loganalytics.analytics

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.SparkSession

final case class ErrorReports(
    summary: DataFrame,
    statusCodeCounts: DataFrame,
    endpointFailures: DataFrame,
    serverErrorRatePerMinute: DataFrame
)

object ErrorAnalytics {
  def analyze(logs: DataFrame)(implicit spark: SparkSession): ErrorReports = {
    logs.createOrReplaceTempView("access_logs")

    val summary = spark.sql("""
      SELECT
        COUNT(*) AS total_requests,
        COALESCE(SUM(CASE WHEN status_code BETWEEN 400 AND 599 THEN 1 ELSE 0 END), 0) AS errors,
        COALESCE(SUM(CASE WHEN status_code BETWEEN 400 AND 499 THEN 1 ELSE 0 END), 0) AS client_errors,
        COALESCE(SUM(CASE WHEN status_code BETWEEN 500 AND 599 THEN 1 ELSE 0 END), 0) AS server_errors,
        COALESCE(SUM(CASE WHEN status_code = 404 THEN 1 ELSE 0 END), 0) AS total_404,
        COALESCE(SUM(CASE WHEN status_code = 500 THEN 1 ELSE 0 END), 0) AS total_500,
        CASE WHEN COUNT(*) = 0 THEN 0.0 ELSE ROUND(
          100.0 * SUM(CASE WHEN status_code BETWEEN 400 AND 599 THEN 1 ELSE 0 END) / COUNT(*), 2
        ) END AS error_rate_percent,
        CASE WHEN COUNT(*) = 0 THEN 0.0 ELSE ROUND(
          100.0 * SUM(CASE WHEN status_code BETWEEN 400 AND 499 THEN 1 ELSE 0 END) / COUNT(*), 2
        ) END AS client_error_rate_percent,
        CASE WHEN COUNT(*) = 0 THEN 0.0 ELSE ROUND(
          100.0 * SUM(CASE WHEN status_code BETWEEN 500 AND 599 THEN 1 ELSE 0 END) / COUNT(*), 2
        ) END AS server_error_rate_percent
      FROM access_logs
    """)

    val statusCodeCounts = spark.sql("""
      SELECT status_code, COUNT(*) AS error_count
      FROM access_logs
      WHERE status_code BETWEEN 400 AND 599
      GROUP BY status_code
      ORDER BY status_code
    """)

    val endpointFailures = spark.sql("""
      SELECT endpoint, status_code, COUNT(*) AS error_count
      FROM access_logs
      WHERE status_code IN (404, 500)
      GROUP BY endpoint, status_code
      ORDER BY error_count DESC, endpoint ASC, status_code ASC
      LIMIT 20
    """)

    val serverErrorRatePerMinute = spark.sql("""
      SELECT
        date_trunc('minute', timestamp) AS minute,
        COUNT(*) AS total_requests,
        SUM(CASE WHEN status_code BETWEEN 500 AND 599 THEN 1 ELSE 0 END) AS server_errors,
        ROUND(
          100.0 * SUM(CASE WHEN status_code BETWEEN 500 AND 599 THEN 1 ELSE 0 END) / COUNT(*),
          2
        ) AS server_error_rate_percent
      FROM access_logs
      GROUP BY date_trunc('minute', timestamp)
      ORDER BY minute
    """)

    ErrorReports(summary, statusCodeCounts, endpointFailures, serverErrorRatePerMinute)
  }
}
