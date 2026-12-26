# Web Server Log Analytics

A local Scala and Apache Spark project for exploring and analyzing NASA's July 1995 HTTP access logs.

## Current phase: suspicious activity detection

Requirements: Java 17 or 21 and SBT. The project pins Scala 2.13.16 and Spark 4.0.1.

Run the 10,000-line development sample:

```powershell
sbt "runMain loganalytics.Main"
```

Pass a different input path to load another text file:

```powershell
sbt "runMain loganalytics.Main data/raw/nasa_access.log"
```

The full source file is stored at `data/raw/nasa_access.log`; the sample is at `data/sample/sample.log`.

`AccessLogParser` parses Common/Combined Log Format request lines into structured columns. It accepts an optional HTTP protocol and an optional trailing Combined Log Format suffix. Query strings are removed from the normalized endpoint, missing response sizes (`-`) become null, and timestamps are parsed using the original offset with Spark's session timezone set to UTC.

`LogTransformer` uppercases methods, adds status category, UTC date, UTC hour, and an error flag. Malformed records, invalid timestamps, and status codes outside 100–599 are retained in a review DataFrame with a reason. Duplicate requests are preserved; identical log lines can represent separate real requests.

`TrafficAnalytics` reports total requests, distinct client identifiers, total recorded response bytes, requests per minute and the peak minute, top endpoints, hourly traffic, method and status-category distributions, and top endpoints by response bytes. Byte totals ignore missing sizes because those are null in the cleaned data.

`ErrorAnalytics` reports overall, 4xx, and 5xx counts and percentages; individual error status counts; endpoints with the most 404/500 responses; and server error rates by minute.

`SecurityAnalytics` applies configurable rules for high per-minute request volume, excessive 404 responses, high per-minute 4xx ratio, and many distinct endpoints in a minute. Matches are investigation signals and can also come from legitimate shared clients or automation.

Run the included synthetic scenario to see known rule matches:

```powershell
sbt "runMain loganalytics.Main data/sample/synthetic_access.log"
```

The synthetic sample uses documentation-only IP addresses and deliberately includes high-volume requests, more than 100 404 responses from one client, a 75% 4xx rate, and many distinct endpoints. The historical NASA sample is not used as suspicious-activity ground truth.
