package loganalytics

import org.apache.spark.sql.SparkSession
import loganalytics.analytics.ErrorAnalytics
import loganalytics.analytics.SecurityAnalytics
import loganalytics.analytics.TrafficAnalytics
import loganalytics.output.ReportWriter
import loganalytics.parser.AccessLogParser
import loganalytics.transform.LogTransformer

object Main {
  def main(args: Array[String]): Unit = {
    val inputPath = args.headOption.getOrElse("data/sample/sample.log")
    val outputRoot = args.lift(1).getOrElse("output")

    val builder = SparkSession.builder()
      .appName("Web Server Log Analytics")
      .master("local[*]")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", "8")

    if (System.getProperty("os.name", "").toLowerCase(java.util.Locale.ROOT).contains("win")) {
      builder
        .config("spark.hadoop.fs.file.impl", "loganalytics.io.WindowsLocalFileSystem")
        .config("spark.hadoop.fs.file.impl.disable.cache", "true")
    }

    val spark = builder.getOrCreate()

    try {
      spark.sparkContext.setLogLevel("WARN")
      val rawLogs = spark.read.text(inputPath)
      val parsedLogs = AccessLogParser.parse(rawLogs)
      val result = LogTransformer.transform(parsedLogs)
      val traffic = TrafficAnalytics.analyze(result.cleanLogs)(spark)
      val errors = ErrorAnalytics.analyze(result.cleanLogs)(spark)
      val security = SecurityAnalytics.analyze(result.cleanLogs)(spark)
      ReportWriter.write(
        result.cleanLogs,
        result.reviewLogs,
        traffic,
        errors,
        security,
        outputRoot
      )

      result.cleanLogs.show(10, truncate = false)

      println(s"Total records: ${parsedLogs.count()}")
      println(s"Clean records: ${result.cleanLogs.count()}")
      println(s"Records needing review: ${result.reviewLogs.count()}")

      println("Traffic summary:")
      traffic.summary.show(truncate = false)
      println("Requests per minute (first 20):")
      traffic.requestsPerMinute.show(20, truncate = false)
      println("Peak traffic minute:")
      traffic.peakTrafficMinute.show(truncate = false)
      println("Top endpoints:")
      traffic.topEndpoints.show(truncate = false)
      println("Hourly traffic:")
      traffic.hourlyTraffic.show(truncate = false)
      println("Requests by method:")
      traffic.methodDistribution.show(truncate = false)
      println("Requests by status category:")
      traffic.statusCategoryDistribution.show(truncate = false)
      println("Top endpoints by response bytes:")
      traffic.bytesByEndpoint.show(truncate = false)

      println("HTTP error summary:")
      errors.summary.show(truncate = false)
      println("Counts by error status code:")
      errors.statusCodeCounts.show(truncate = false)
      println("Endpoints with 404 or 500 errors:")
      errors.endpointFailures.show(truncate = false)
      println("Server error rate per minute (first 20):")
      errors.serverErrorRatePerMinute.show(20, truncate = false)

      println("Suspicious activity rule matches:")
      security.detections.show(100, truncate = false)
      println(s"Parquet and CSV reports written under: $outputRoot")

      if (result.reviewLogs.limit(1).count() > 0) {
        println("Records needing review:")
        result.reviewLogs.select("value", "review_reason").show(10, truncate = false)
      }
    } finally {
      spark.stop()
    }
  }
}
