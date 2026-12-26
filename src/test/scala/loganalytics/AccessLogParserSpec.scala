package loganalytics

import loganalytics.parser.AccessLogParser
import org.apache.spark.sql.Row
import org.apache.spark.sql.functions.date_format
import org.scalatest.funsuite.AnyFunSuite

class AccessLogParserSpec extends AnyFunSuite with SparkSpecSupport {
  private def parseLine(line: String): Row = {
    val activeSpark = spark
    import activeSpark.implicits._
    AccessLogParser.parse(Seq(line).toDS().toDF("value"))
      .withColumn("timestamp_utc", date_format(org.apache.spark.sql.functions.col("timestamp"), "yyyy-MM-dd HH:mm:ss"))
      .first()
  }

  test("parses a valid GET request, timestamp offset, and query-free endpoint") {
    val row = parseLine(
      "199.72.81.55 - - [01/Jul/1995:00:00:01 -0400] \"GET /history/apollo/?ref=home HTTP/1.0\" 200 6245"
    )

    assert(row.getAs[Boolean]("valid_record"))
    assert(row.getAs[String]("client_host") == "199.72.81.55")
    assert(row.getAs[String]("method") == "GET")
    assert(row.getAs[String]("endpoint") == "/history/apollo/")
    assert(row.getAs[String]("protocol") == "HTTP/1.0")
    assert(row.getAs[Int]("status_code") == 200)
    assert(row.getAs[Long]("response_bytes") == 6245L)
    assert(row.getAs[String]("timestamp_utc") == "1995-07-01 04:00:01")
  }

  test("parses POST, 404, and 500 responses") {
    val post = parseLine(
      "192.0.2.1 - - [10/Dec/2026:10:30:15 +0000] \"POST /api/users HTTP/1.1\" 201 512"
    )
    val notFound = parseLine(
      "192.0.2.2 - - [10/Dec/2026:10:30:16 +0000] \"GET /missing HTTP/1.1\" 404 0"
    )
    val serverError = parseLine(
      "192.0.2.3 - - [10/Dec/2026:10:30:17 +0000] \"GET /broken HTTP/1.1\" 500 32"
    )

    assert(post.getAs[String]("method") == "POST")
    assert(post.getAs[Int]("status_code") == 201)
    assert(notFound.getAs[Int]("status_code") == 404)
    assert(serverError.getAs[Int]("status_code") == 500)
  }

  test("treats missing bytes and missing protocol as null") {
    val row = parseLine(
      "192.0.2.4 - - [10/Dec/2026:10:30:18 +0000] \"GET /no-size\" 200 -"
    )

    assert(row.getAs[Boolean]("valid_record"))
    assert(row.isNullAt(row.fieldIndex("protocol")))
    assert(row.isNullAt(row.fieldIndex("response_bytes")))
  }

  test("rejects invalid timestamps and malformed lines") {
    val invalidTimestamp = parseLine(
      "192.0.2.5 - - [31/Feb/2026:10:30:18 +0000] \"GET /bad-date HTTP/1.1\" 200 5"
    )
    val malformed = parseLine("not an access log line")

    assert(invalidTimestamp.getAs[Boolean]("valid_format"))
    assert(!invalidTimestamp.getAs[Boolean]("valid_record"))
    assert(!malformed.getAs[Boolean]("valid_format"))
    assert(!malformed.getAs[Boolean]("valid_record"))
  }
}
