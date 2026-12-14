ThisBuild / organization := "campus"
ThisBuild / version := "0.1.0"
ThisBuild / scalaVersion := "2.12.18"

lazy val sparkJavaOptions = Seq(
  "-Duser.timezone=UTC",
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
  "--add-opens=java.base/java.io=ALL-UNNAMED",
  "--add-opens=java.base/java.net=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
  "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
  "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"
)

lazy val root = (project in file("."))
  .settings(
    name := "smart-campus-bloom-prediction",
    Compile / run / fork := true,
    Test / fork := true,
    Compile / run / javaOptions ++= sparkJavaOptions,
    Test / javaOptions ++= sparkJavaOptions,
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-sql" % "3.5.5",
      "org.apache.spark" %% "spark-mllib" % "3.5.5",
      "org.scalatest" %% "scalatest" % "3.2.17" % Test
    )
  )

 libraryDependencies += "org.mongodb" % "mongodb-driver-sync" % "5.2.1"
libraryDependencies += "org.apache.spark" %% "spark-sql-kafka-0-10" % "3.5.5"
