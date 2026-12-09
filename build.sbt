import sbt.Configurations.config
import sbt.Defaults.testSettings
import sbt.Keys.libraryDependencies

lazy val openSesames = Seq(
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED"
)

lazy val javaVersion = "17"

ThisBuild / scalaVersion := "3.3.9"

ThisBuild / javacOptions ++= Seq("-source", javaVersion, "-target", javaVersion)

ThisBuild / scalacOptions ++= Seq(s"-java-output-version:$javaVersion")

lazy val settings = Seq(
  organization := "com.sageserpent",
  name         := "plutonium",
  libraryDependencies += "org.typelevel" %% "cats-core"      % "2.13.0",
  libraryDependencies += "org.typelevel" %% "alleycats-core" % "2.13.0",
  libraryDependencies += "net.bytebuddy"  % "byte-buddy"     % "1.18.10",
  libraryDependencies += "org.scala-lang.modules" %% "scala-collection-contrib" % "0.4.0",
  libraryDependencies += "io.altoo" %% "scala-kryo-serialization" % "1.5.2",
  libraryDependencies += ("io.getnelson.quiver" %% "core" % "8.1.0")
    .cross(CrossVersion.for3Use2_13)
    .exclude("org.typelevel", "cats-core_2.13")
    .exclude("org.typelevel", "cats-kernel_2.13")
    .exclude("org.typelevel", "cats-free_2.13")
    .exclude("org.scala-lang.modules", "scala-collection-compat_2.13"),
  libraryDependencies += "org.typelevel" %% "cats-free" % "2.13.0",
  libraryDependencies += "de.sciss"            %% "fingertree" % "1.5.5",
  libraryDependencies += "com.google.guava"     % "guava"      % "33.6.0-jre",
  libraryDependencies += "org.scalikejdbc" %% "scalikejdbc" % "4.3.5",
  libraryDependencies += "com.h2database" % "h2" % "2.1.212", // Versions >= 2.1.214 break the tests for `BlobStorageOnH2`.
  libraryDependencies += "com.zaxxer" % "HikariCP"  % "7.1.0",
  libraryDependencies += "org.slf4j"  % "slf4j-api" % "2.0.18" % "provided",
  libraryDependencies += "com.sageserpent" %% "americium-junit5" % "2.2.1" % "test",
  libraryDependencies += "com.sageserpent" %% "americium-utilities" % "2.2.1" % "test",
  libraryDependencies += "com.eed3si9n.expecty" %% "expecty" % "0.17.1" % "test",
  libraryDependencies += "org.slf4j"       % "slf4j-nop"  % "2.0.18" % "test",
  libraryDependencies += "org.scalamock" %% "scalamock" % "7.5.5"  % "test",
  libraryDependencies += "com.github.sbt.junit" % "jupiter-interface" % JupiterKeys.jupiterVersion.value % "test",
  libraryDependencies += "org.typelevel" %% "cats-laws" % "2.13.0" % "test",
  libraryDependencies += "org.scala-lang.modules" %% "scala-parallel-collections" % "1.2.0" % "test",
  libraryDependencies += "com.lihaoyi" %% "pprint" % "0.9.6" % "test",
  publishMavenStyle := true,
  licenses += ("MIT", url("http://opensource.org/licenses/MIT")),
  Test / fork               := true,
  Test / testForkedParallel := true,
  Test / logLevel           := Level.Error,
  // `JUnitXmlTestsListener` buffers every dynamic test display name in the
  // parent sbt JVM heap; with Americium's multi-kilobyte pretty-printed test
  // case names across thousands of trials, this causes severe GC thrashing and
  // OOMs during XML serialization.
  Test / testListeners := (Test / testListeners).value.filterNot(
    _.isInstanceOf[sbt.JUnitXmlTestsListener]
  ),
  Test / javaOptions ++= openSesames,
  Benchmark / fork := true,
  Benchmark / javaOptions ++= openSesames
)

lazy val Benchmark = config("benchmark") extend Test

lazy val plutonium = (project in file("."))
  .configs(Benchmark)
  .settings(settings ++ inConfig(Benchmark)(testSettings): _*)
