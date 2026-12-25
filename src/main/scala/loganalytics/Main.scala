package loganalytics

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.col
import loganalytics.parser.AccessLogParser

object Main {
  def main(args: Array[String]): Unit = {
    val inputPath = args.headOption.getOrElse("data/sample/sample.log")

    val spark = SparkSession.builder()
      .appName("Web Server Log Analytics")
      .master("local[*]")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", "8")
      .getOrCreate()

    try {
      spark.sparkContext.setLogLevel("WARN")
      val rawLogs = spark.read.text(inputPath)
      val parsedLogs = AccessLogParser.parse(rawLogs)
      val validLogs = parsedLogs.filter(col("valid_record"))
      val rejectedLogs = parsedLogs.filter(!col("valid_record"))

      validLogs
        .select(
          "client_host",
          "timestamp",
          "method",
          "endpoint",
          "protocol",
          "status_code",
          "response_bytes"
        )
        .show(10, truncate = false)

      println(s"Total records: ${parsedLogs.count()}")
      println(s"Valid records: ${validLogs.count()}")
      println(s"Rejected records: ${rejectedLogs.count()}")

      if (rejectedLogs.limit(1).count() > 0) {
        println("Rejected record examples:")
        rejectedLogs.select("value").show(10, truncate = false)
      }
    } finally {
      spark.stop()
    }
  }
}
