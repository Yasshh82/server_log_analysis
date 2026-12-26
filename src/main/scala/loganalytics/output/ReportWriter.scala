package loganalytics.output

import org.apache.spark.sql.DataFrame
import loganalytics.analytics.{ErrorReports, SecurityReports, TrafficReports}

object ReportWriter {
  def write(
      cleanLogs: DataFrame,
      reviewLogs: DataFrame,
      traffic: TrafficReports,
      errors: ErrorReports,
      security: SecurityReports,
      outputRoot: String
  ): Unit = {
    val parquetPath = s"$outputRoot/parquet/access_logs"
    cleanLogs.write
      .mode("overwrite")
      .partitionBy("date")
      .parquet(parquetPath)

    val reportsPath = s"$outputRoot/reports"
    writeCsv(traffic.summary, s"$reportsPath/traffic_summary", singleFile = true)
    writeCsv(traffic.requestsPerMinute, s"$reportsPath/traffic_per_minute", singleFile = false)
    writeCsv(traffic.peakTrafficMinute, s"$reportsPath/peak_traffic_minute", singleFile = true)
    writeCsv(traffic.topEndpoints, s"$reportsPath/top_endpoints", singleFile = true)
    writeCsv(traffic.hourlyTraffic, s"$reportsPath/hourly_traffic", singleFile = true)
    writeCsv(traffic.methodDistribution, s"$reportsPath/method_distribution", singleFile = true)
    writeCsv(traffic.statusCategoryDistribution, s"$reportsPath/status_distribution", singleFile = true)
    writeCsv(traffic.bytesByEndpoint, s"$reportsPath/bytes_by_endpoint", singleFile = true)
    writeCsv(errors.summary, s"$reportsPath/error_summary", singleFile = true)
    writeCsv(errors.statusCodeCounts, s"$reportsPath/error_status_codes", singleFile = true)
    writeCsv(errors.endpointFailures, s"$reportsPath/endpoint_errors", singleFile = true)
    writeCsv(errors.serverErrorRatePerMinute, s"$reportsPath/server_error_rate_per_minute", singleFile = false)
    writeCsv(security.detections, s"$reportsPath/suspicious_activity", singleFile = true)
    writeCsv(reviewLogs.select("value", "review_reason"), s"$reportsPath/review_records", singleFile = true)
  }

  private def writeCsv(data: DataFrame, path: String, singleFile: Boolean): Unit = {
    val output = if (singleFile) data.coalesce(1) else data
    output.write
      .mode("overwrite")
      .option("header", "true")
      .csv(path)
  }
}
