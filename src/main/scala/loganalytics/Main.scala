package loganalytics

import org.apache.spark.sql.SparkSession
import loganalytics.parser.AccessLogParser
import loganalytics.transform.LogTransformer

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
      val result = LogTransformer.transform(parsedLogs)

      result.cleanLogs.show(10, truncate = false)

      println(s"Total records: ${parsedLogs.count()}")
      println(s"Clean records: ${result.cleanLogs.count()}")
      println(s"Records needing review: ${result.reviewLogs.count()}")

      if (result.reviewLogs.limit(1).count() > 0) {
        println("Records needing review:")
        result.reviewLogs.select("value", "review_reason").show(10, truncate = false)
      }
    } finally {
      spark.stop()
    }
  }
}
