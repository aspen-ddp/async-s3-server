val commonSettings = Seq(
  version      := "0.1-SNAPSHOT",
  scalaVersion := "3.7.3",
  organization := "io.github.aspen-ddp",
  scalacOptions ++= Seq("-feature", "-deprecation"),
  Test / testOptions += Tests.Argument(TestFrameworks.ScalaTest, "-W", "10", "5"),
)

lazy val root = (project in file("."))
  .aggregate(core, netty, testkit)
  .settings(
    name           := "async-s3-server",
    publish / skip := true,
  )

lazy val core = (project in file("core"))
  .settings(commonSettings)
  .settings(
    name := "async-s3-server-core",
    libraryDependencies += "org.scalatest" %% "scalatest" % "3.2.18" % "test",
  )

lazy val netty = (project in file("netty"))
  .dependsOn(core % "compile->compile;test->test")
  .settings(commonSettings)
  .settings(
    name := "async-s3-server-netty",
    libraryDependencies ++= Seq(
      "io.netty"      % "netty-codec-http" % "4.2.19.Final",
      "org.scalatest" %% "scalatest"       % "3.2.18" % "test",
    ),
  )

lazy val testkit = (project in file("testkit"))
  .dependsOn(core)
  .settings(commonSettings)
  .settings(
    name := "async-s3-server-testkit",
    libraryDependencies += "org.scalatest" %% "scalatest" % "3.2.18",
  )
