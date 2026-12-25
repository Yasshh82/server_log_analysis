package loganalytics.analytics

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.SparkSession

final case class TrafficReports(
    summary: DataFrame,
    requestsPerMinute: DataFrame,
    peakTrafficMinute: DataFrame,
    topEndpoints: DataFrame,
    hourlyTraffic: DataFrame,
    methodDistribution: DataFrame,
    statusCategoryDistribution: DataFrame,
    bytesByEndpoint: DataFrame
)

object TrafficAnalytics {
  def analyze(logs: DataFrame)(implicit spark: SparkSession): TrafficReports = {
    logs.createOrReplaceTempView("access_logs")

    val summary = spark.sql("""
      SELECT
        COUNT(*) AS total_requests,
        COUNT(DISTINCT client_host) AS distinct_clients,
        COALESCE(SUM(response_bytes), 0) AS total_bytes_served
      FROM access_logs
    """)

    val requestsPerMinute = spark.sql("""
      SELECT
        date_trunc('minute', timestamp) AS minute,
        COUNT(*) AS requests
      FROM access_logs
      GROUP BY date_trunc('minute', timestamp)
      ORDER BY minute
    """)

    val peakTrafficMinute = spark.sql("""
      SELECT
        date_trunc('minute', timestamp) AS minute,
        COUNT(*) AS requests
      FROM access_logs
      GROUP BY date_trunc('minute', timestamp)
      ORDER BY requests DESC, minute ASC
      LIMIT 1
    """)

    val topEndpoints = spark.sql("""
      SELECT endpoint, COUNT(*) AS requests
      FROM access_logs
      GROUP BY endpoint
      ORDER BY requests DESC, endpoint ASC
      LIMIT 10
    """)

    val hourlyTraffic = spark.sql("""
      SELECT hour AS hour_of_day, COUNT(*) AS requests
      FROM access_logs
      GROUP BY hour
      ORDER BY hour_of_day
    """)

    val methodDistribution = spark.sql("""
      SELECT method, COUNT(*) AS requests
      FROM access_logs
      GROUP BY method
      ORDER BY requests DESC, method ASC
    """)

    val statusCategoryDistribution = spark.sql("""
      SELECT status_category, COUNT(*) AS requests
      FROM access_logs
      GROUP BY status_category
      ORDER BY status_category
    """)

    val bytesByEndpoint = spark.sql("""
      SELECT endpoint, COALESCE(SUM(response_bytes), 0) AS total_bytes
      FROM access_logs
      GROUP BY endpoint
      ORDER BY total_bytes DESC, endpoint ASC
      LIMIT 10
    """)

    TrafficReports(
      summary,
      requestsPerMinute,
      peakTrafficMinute,
      topEndpoints,
      hourlyTraffic,
      methodDistribution,
      statusCategoryDistribution,
      bytesByEndpoint
    )
  }
}
