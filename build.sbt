ThisBuild / scalaVersion := "2.12.20"
ThisBuild / version := "0.1.0"
ThisBuild / organization := "io.github.mhdadizadeh"

name := "spark-streaming-lineage"
Compile / mainClass := Some("lineage.Main")
libraryDependencies ++= Seq(
  "com.lihaoyi" %% "ujson" % "3.3.1",
  "org.scalatest" %% "scalatest" % "3.2.19" % Test
)
scalacOptions ++= Seq("-deprecation", "-unchecked", "-feature", "-Xlint")
