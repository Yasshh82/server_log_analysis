ThisBuild / scalaVersion := "2.13.16"
ThisBuild / version := "0.1.0"

lazy val root = (project in file("."))
  .settings(
    name := "web-server-log-analytics",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-sql" % "4.0.1",
      "org.scalatest" %% "scalatest" % "3.2.19" % Test
    ),
    Test / parallelExecution := false,
    fork := true,
    javaOptions ++= Seq(
      "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED"
    )
  )