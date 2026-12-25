package loganalytics.transform

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

final case class TransformationResult(cleanLogs: DataFrame, reviewLogs: DataFrame)

object LogTransformer {
  def transform(parsed: DataFrame): TransformationResult = {
    val classified = parsed.withColumn(
      "valid_status_code",
      col("status_code").between(100, 599)
    )

    val reviewLogs = classified
      .filter(!col("valid_record") || !col("valid_status_code"))
      .withColumn(
        "review_reason",
        when(!col("valid_format"), lit("malformed_format"))
          .when(col("timestamp").isNull, lit("invalid_timestamp"))
          .otherwise(lit("invalid_status_code"))
      )

    val cleanLogs = classified
      .filter(col("valid_record") && col("valid_status_code"))
      .withColumn("method", upper(trim(col("method"))))
      .withColumn(
        "status_category",
        when(col("status_code").between(200, 299), lit("2xx"))
          .when(col("status_code").between(300, 399), lit("3xx"))
          .when(col("status_code").between(400, 499), lit("4xx"))
          .when(col("status_code").between(500, 599), lit("5xx"))
          .otherwise(lit("other"))
      )
      .withColumn("date", to_date(col("timestamp")))
      .withColumn("hour", hour(col("timestamp")))
      .withColumn("is_error", col("status_code").between(400, 599))
      .select(
        "client_host",
        "timestamp",
        "method",
        "endpoint",
        "protocol",
        "status_code",
        "response_bytes",
        "status_category",
        "date",
        "hour",
        "is_error"
      )

    TransformationResult(cleanLogs, reviewLogs)
  }
}
