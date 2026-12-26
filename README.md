# Web Server Log Analytics

A local big data project that parses NASA's July 1995 HTTP access logs with Scala and Apache Spark, then produces traffic, HTTP error, and rule based security reports.

## Architecture

```mermaid
flowchart LR
    A[Raw access logs] --> B[Spark text ingestion]
    B --> C[Regex parser]
    C --> D[Structured records]
    D --> E[Validation and cleaning]
    E --> F[Traffic analytics]
    E --> G[HTTP error analytics]
    E --> H[Rule based activity detection]
    F --> I[CSV reports]
    G --> I
    H --> I
    E --> J[Date partitioned Parquet]
```

## Technology

- Java 17 or 21
- Scala 2.13.16
- Apache Spark SQL 4.0.1
- SBT 1.10.7
- ScalaTest 3.2.19
- Parquet and CSV output
- Streamlit and pandas dashboard

## Dataset and attribution

The project uses the NASA HTTP logs for July 1995. The source archive is available from the [NASA-HTTP dataset mirror](https://github.com/greymd/NASA-HTTP/raw/main/NASA_access_log_Jul95.gz). The original dataset description says the traces may be freely redistributed. The full input is kept locally at `data/raw/nasa_access.log` and excluded from Git. A 10,000-line sample and a small synthetic security sample are kept under `data/sample/`.

The access records contain client host, timestamp, request method and target, HTTP protocol, status code, and response size. Host values can be IP addresses or domain names.

## Supported format

The parser supports Apache Common Log Format request records and the standard Combined Log Format suffix. The request protocol and the trailing combined fields are optional. Query parameters are removed from the normalized endpoint. A response size of `-` becomes null. Invalid timestamps and malformed lines are retained in a review DataFrame.

This parser does not claim support for every custom Apache or Nginx log format. The NASA logs do not contain request latency or user-agent fields.

## Setup and run

Install Java 17 or 21 and SBT. From the project root, run the default 10,000-line sample:

```powershell
sbt "runMain loganalytics.Main"
```

Run the full NASA log or another log file by passing its path:

```powershell
sbt "runMain loganalytics.Main data/raw/nasa_access.log"
```

Run the synthetic scenario that demonstrates suspicious-activity rules:

```powershell
sbt "runMain loganalytics.Main data/sample/synthetic_access.log"
```

The optional second argument selects the output root. For example:

```powershell
sbt "runMain loganalytics.Main data/sample/sample.log output"
```

Run automated tests:

```powershell
sbt test
```

## Dashboard

Install the Python dashboard dependencies and launch the Streamlit app:

```powershell
python -m pip install -r requirements.txt
streamlit run dashboard/app.py
```

Choose an analysis from the sidebar. Each page visualizes its corresponding Spark report, shows the report rows, and provides a CSV download for that page. The reports directory defaults to `output/reports`; change it in the sidebar when using a different output root. Run the Scala pipeline first if the report folders are missing.

## Analytics

- Total requests, distinct client hosts, and total recorded response bytes
- Requests per minute, peak traffic minute, hourly traffic, and top endpoints
- Requests by method and status category
- Endpoints ranked by response bytes
- Overall, 4xx, and 5xx error counts and percentages
- Error counts by status, endpoints with 404/500 errors, and server error rate per minute
- Configurable rules for high per-minute request volume, excessive 404s, high per-minute 4xx ratio, and many distinct endpoints
- Review counts for malformed records, invalid timestamps, and invalid status codes

Security matches are signals for investigation. Shared clients, monitors, and legitimate automation can also match these rules. The historical NASA sample is not security ground truth; suspicious-activity examples use synthetic traffic and documentation-only IP addresses.

## Outputs

Each run overwrites the generated output for its target paths:

- `output/parquet/access_logs/` contains cleaned records partitioned by date.
- `output/reports/` contains Spark CSV directories for traffic, errors, suspicious activity, and records needing review.

Each CSV directory contains a header and one or more `part-*.csv` files. Minute-level reports may have multiple part files. The small summary reports are coalesced to one file.

## Sample run results

The 10,000-line sample produced 10,000 clean records and no records needing review. It contained 936 distinct client hosts, 246,479,803 recorded response bytes, 48 404 responses, and no 5xx responses. Its busiest minute had 87 requests.

The included synthetic sample contains 462 records and deliberately triggers the request-volume, 404-volume, 4xx-ratio, and distinct-endpoint rules.

## Benchmark

One successful end-to-end run of the 10,000-line sample took about 24 seconds as reported by SBT, including Spark startup, console reports, and Parquet/CSV writes. It ran locally on Windows 11 with Java 17, Spark 4.0.1, and `local[*]`. This is a development baseline, not a processing-only benchmark; no full-dataset timing has been recorded.

## Limitations and next steps

- These logs have no request latency or user-agent values, so latency percentiles and user-agent analytics are unavailable.
- The parser targets Common/Combined-style records, not arbitrary custom log formats.
- Duplicate lines are preserved because identical lines can represent legitimate separate requests.
- Security detections are fixed-window rules, not a trained anomaly model.
- A synthetic Nginx latency dataset and full-dataset benchmark are possible follow-up work.

The pipeline uses Spark SQL and built-in DataFrame expressions for parsing, grouping, and aggregation. It limits console previews and does not collect the full log dataset to the driver. Consider caching the cleaned DataFrame only when repeated downstream actions justify the memory cost; use `explain(true)` to inspect plans while tuning.

## Repository hygiene

The raw dataset, generated output, SBT targets, and Metals/Bloop state are ignored by Git. The two small sample logs are explicitly included by `.gitignore` exceptions.
