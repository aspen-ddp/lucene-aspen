// Aspen is not published to a public repository yet: run "sbt publishLocal" in a checkout of it, and again after every
// change to it that should be seen here
val aspenVersion = "0.6-SNAPSHOT"

lazy val root = (project in file(".")).
  settings(
    name         := "lucene-aspen",
    version      := "0.1-SNAPSHOT",
    scalaVersion := "3.7.3",
    organization := "io.github.aspen-ddp",

    scalacOptions ++= Seq("-feature", "-deprecation"),

    libraryDependencies ++= Seq(
      // The test part has the fixtures that run a whole Aspen system in memory (IntegrationTestSuite, TestNetwork)
      "io.github.aspen-ddp"  %% "aspen"       % aspenVersion % "compile->compile;test->test",
      "org.apache.lucene"    %  "lucene-core" % "10.6.1",
      "org.scalatest"        %% "scalatest"   % "3.2.18" % "test",
    ),

    Compile / PB.targets := Seq(
      scalapb.gen(flatPackage = true, scala3Sources = true) -> (Compile / sourceManaged).value
    ),

    Test / testOptions += Tests.Argument(TestFrameworks.ScalaTest, "-W", "10", "5"),
    // Aspen's test fixtures: silences logging
    Test / testOptions += Tests.Setup(cl => cl.loadClass("io.github.aspen_ddp.aspen.TestLoggingConfig$").getField("MODULE$").get(null)),
  )

// Lucene's own Directory contract tests (BaseDirectoryTestCase) against AspenDirectory. They run from a JUnit runner
// (Lucene's randomizedtesting), in a forked JVM with assertions enabled, as LuceneTestCase requires
lazy val conformance = (project in file("conformance")).
  dependsOn(root % "compile->compile;test->test").
  settings(
    name         := "lucene-aspen-conformance",
    scalaVersion := "3.7.3",
    scalacOptions ++= Seq("-feature", "-deprecation"),
    publish / skip := true,

    libraryDependencies ++= Seq(
      "org.apache.lucene" % "lucene-test-framework" % "10.6.1" % Test,
      "com.github.sbt"    % "junit-interface"       % "0.13.3" % Test,
    ),

    Test / fork := true,
    // -ea as LuceneTestCase requires. The rest keep the output clean: Lucene's Vector API, and the JDK's warnings about
    // Scala's use of sun.misc.Unsafe and zstd-jni's native library (both from Aspen's dependencies)
    Test / javaOptions ++= Seq("-ea", "--add-modules=jdk.incubator.vector", "--enable-native-access=ALL-UNNAMED",
      "--sun-misc-unsafe-memory-access=allow"),
  )
