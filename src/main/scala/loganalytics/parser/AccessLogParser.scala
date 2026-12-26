package loganalytics.parser

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object AccessLogParser {
  // Common/Combined Log Format request with an optional protocol and optional suffix.
  private val pattern =
    """^(\S+)\s+\S+\s+\S+\s+\[([^\]]+)\]\s+"(\S+)\s+(\S+)(?:\s+([^"\s]+))?"\s+(\d{3})\s+(\d+|-)(?:\s+.*)?$"""

  def parse(raw: DataFrame): DataFrame = {
    val extracted = raw
      .withColumn("valid_format", col("value").rlike(pattern))
      .withColumn("client_host", regexp_extract(col("value"), pattern, 1))
      .withColumn("timestamp_raw", regexp_extract(col("value"), pattern, 2))
      .withColumn("method", regexp_extract(col("value"), pattern, 3))
      .withColumn("endpoint_raw", regexp_extract(col("value"), pattern, 4))
      .withColumn("protocol_raw", regexp_extract(col("value"), pattern, 5))
      .withColumn(
        "status_code",
        when(col("valid_format"), regexp_extract(col("value"), pattern, 6).cast("int"))
          .otherwise(lit(null).cast("int"))
      )
      .withColumn("response_bytes_raw", regexp_extract(col("value"), pattern, 7))

    extracted
      .withColumn(
        "protocol",
        when(col("protocol_raw") === "", lit(null).cast("string"))
          .otherwise(col("protocol_raw"))
      )
      .withColumn(
        "response_bytes",
        when(
          col("response_bytes_raw") === "" || col("response_bytes_raw") === "-",
          lit(null).cast("long")
        ).otherwise(col("response_bytes_raw").cast("long"))
      )
      .withColumn(
        "timestamp",
        try_to_timestamp(col("timestamp_raw"), lit("dd/MMM/yyyy:HH:mm:ss Z"))
      )
      .withColumn("endpoint", split(col("endpoint_raw"), "\\?", 2).getItem(0))
      .withColumn("valid_record", col("valid_format") && col("timestamp").isNotNull)
      .drop("protocol_raw", "response_bytes_raw")
  }
}
