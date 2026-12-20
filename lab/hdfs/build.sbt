scalaVersion := "2.12.20"
libraryDependencies ++= Seq(
  "org.apache.hadoop" % "hadoop-minicluster" % "3.3.4",
  "junit" % "junit" % "4.13.2",
  "org.mockito" % "mockito-core" % "4.11.0"
)
Compile / run / fork := true
Compile / run / javaOptions ++= Seq("-Xmx768m", "-XX:ActiveProcessorCount=4", "-Djava.net.preferIPv4Stack=true")
