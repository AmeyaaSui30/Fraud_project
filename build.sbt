ThisBuild / scalaVersion := "2.13.15"
ThisBuild / organization := "somsat"

val kafkaV = "3.7.2" // same version as the broker in docker-compose.yml
val circeV = "0.14.10"

lazy val root = (project in file("."))
  .settings(
    name := "somsat-fraud",
    libraryDependencies ++= Seq(
      "org.apache.kafka" % "kafka-streams"  % kafkaV,
      "org.apache.kafka" % "kafka-clients"  % kafkaV,
      "io.circe"        %% "circe-core"     % circeV,
      "io.circe"        %% "circe-parser"   % circeV,
      "com.typesafe"     % "config"         % "1.4.3",
      "ch.qos.logback"   % "logback-classic" % "1.5.12",
      "org.postgresql"   % "postgresql"     % "42.7.4",
      "org.scalatest"   %% "scalatest"      % "3.2.19" % Test,
      "org.apache.kafka" % "kafka-streams-test-utils" % kafkaV % Test,
      // Real Kafka and PostgreSQL in Docker for the integration tests.
      "org.testcontainers" % "kafka"      % "1.21.4" % Test,
      "org.testcontainers" % "postgresql" % "1.21.4" % Test
    ),
    scalacOptions ++= Seq("-deprecation", "-feature", "-unchecked"),
    // Run apps and tests in a separate JVM so Ctrl+C and shutdown hooks behave normally.
    run / fork := true,
    Test / fork := true
  )
