ThisBuild / tlBaseVersion := "0.1"

ThisBuild / organization := "com.dwolla"
ThisBuild / organizationName := "Dwolla"
ThisBuild / startYear := Some(2025)
ThisBuild / licenses := Seq(License.MIT)
ThisBuild / developers := List(
  tlGitHubDev("bpholt", "Brian Holt")
)

val Scala3 = "3.3.8"
ThisBuild / crossScalaVersions := Seq(Scala3, "2.13.18")
ThisBuild / scalaVersion := (ThisBuild / crossScalaVersions).value.head // the default Scala
ThisBuild / githubWorkflowJavaVersions := Seq(JavaSpec.temurin("17"))
ThisBuild / githubWorkflowScalaVersions := Seq("3", "2.13")
ThisBuild / tlJdkRelease := Some(8)
ThisBuild / tlCiReleaseBranches := Seq("main")
ThisBuild / mergifyStewardConfig ~= { _.map {
  _.withAuthor("dwolla-oss-scala-steward[bot]")
    .withMergeMinors(true)
}}
ThisBuild / resolvers += Resolver.sonatypeCentralSnapshots

lazy val root = tlCrossRootProject.aggregate(
  `redis4cats-transactional-updates`,
  `redis4cats-localcache`
)

lazy val `redis4cats-transactional-updates` = project.in(file("core"))
  .settings(
    name := "redis4cats-transactional-updates",
    description := "Uses redis4cats to interact with the Redis transactions API to update or delete existing keys if and only if their value is the same as some expected value.",
    libraryDependencies ++= {
      Seq(
        "dev.profunktor" %% "redis4cats-effects" % "2.0.5",
        "org.typelevel" %% "keypool" % "0.4.11",
        "org.typelevel" %% "otel4s-core-trace" % "1.2.0",
        "org.typelevel" %% "otel4s-core-metrics" % "1.2.0",
        "org.typelevel" %% "otel4s-semconv" % "1.2.0",
        "com.dwolla" %% "otel4s-tagless" % "0.2.8",
        "io.circe" %% "circe-core" % "0.14.16",
        "org.typelevel" %% "cats-tagless-core" % "0.16.5",
        "org.typelevel" %% "scalac-compat-annotation" % "0.1.4",
        "org.typelevel" %% "munit-cats-effect" % "2.2.1" % Test,
        "org.typelevel" %% "cats-effect-testkit" % "3.7.1" % Test,
        "org.scalameta" %% "munit-scalacheck" % "1.3.1" % Test,
        "org.typelevel" %% "scalacheck-effect-munit" % "2.1.0" % Test,
        "com.dimafeng" %% "testcontainers-scala-core" % "0.44.1" % Test,
        "org.typelevel" %% "otel4s-oteljava-trace-testkit" % "1.2.0" % Test,
        "org.typelevel" %% "otel4s-oteljava-metrics-testkit" % "1.2.0" % Test,
        // the stable metric definition the inlined constants must equal
        "org.typelevel" %% "otel4s-semconv-metrics" % "1.2.0" % Test,
        // AttributeConverters, to decode a recorded span's attributes into the otel4s model
        "org.typelevel" %% "otel4s-oteljava-common" % "1.2.0" % Test,
        "org.slf4j" % "slf4j-simple" % "1.7.36" % Test,
      ) ++ Seq(
        "org.typelevel" %% "cats-tagless-macros" % "0.16.5",
      ).filter(_ => scalaVersion.value.startsWith("2"))
    },
    scalacOptions ++= Seq(
      "-source:future",
    ).filter(_ => scalaVersion.value.startsWith("3")),
  )

lazy val `redis4cats-localcache` = project
  .in(file("localcache"))
  .settings(
    description := "Provides a fake in-memory implementation of Redis semantics for Get/Set/Delete/UpdateExisting/DeleteExisting using Cats Effect.",
    libraryDependencies ++= Seq(
      "org.typelevel" %% "keypool" % "0.4.11",
      "com.github.cb372" %% "cats-retry" % "3.1.3",
    ),
    scalacOptions ++= Seq(
      "-source:future",
    ).filter(_ => scalaVersion.value.startsWith("3")),
  )
  .dependsOn(`redis4cats-transactional-updates` % "compile->compile;test->test")
