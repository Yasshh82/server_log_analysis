# Web Server Log Analytics

A local Scala and Apache Spark project for exploring and analyzing NASA's July 1995 HTTP access logs.

## Current phase: parse access logs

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

`AccessLogParser` parses Common/Combined Log Format request lines into structured columns. It accepts an optional HTTP protocol and an optional trailing Combined Log Format suffix. Query strings are removed from the normalized endpoint, missing response sizes (`-`) become null, and timestamps are parsed using the original offset with Spark's session timezone set to UTC. The application displays ten valid rows and reports total, valid, and rejected record counts; it prints raw examples when records are rejected.