/*
 * Copyright (C) 2022 Lightbend Inc. <https://www.lightbend.com>
 */

import sbt._

object Dependencies {
  val Scala213 = "2.13.18"
  val Scala3 = "3.3.8"
  val Scala2Versions = Seq(Scala213)
  val ScalaVersions = Dependencies.Scala2Versions :+ Dependencies.Scala3
  val AkkaVersion = System.getProperty("override.akka.version", "2.11.0")
  val AkkaVersionInDocs = VersionNumber(AkkaVersion).numbers match { case Seq(major, minor, _*) => s"$major.$minor" }
  val AkkaPersistenceJdbcVersion = "5.6.0" // only in migration tool tests
  val AkkaProjectionVersionInDocs = "current"
  val H2Version = "2.5.252"
  val R2dbcH2Version = "1.1.0.RELEASE"

  // Java Platform version for JavaDoc creation
  lazy val JavaDocLinkVersion = scala.util.Properties.javaSpecVersion

  object Compile {
    val akkaActorTyped = "com.typesafe.akka" %% "akka-actor-typed" % AkkaVersion
    val akkaStream = "com.typesafe.akka" %% "akka-stream" % AkkaVersion
    val akkaPersistence = "com.typesafe.akka" %% "akka-persistence-typed" % AkkaVersion
    val akkaPersistenceQuery = "com.typesafe.akka" %% "akka-persistence-query" % AkkaVersion

    val r2dbcSpi = "io.r2dbc" % "r2dbc-spi" % "1.0.0.RELEASE" // ApacheV2
    // Override for the transitive dependency from r2dbc-spi, which Maven would pick over the newer one from Akka
    val reactiveStreams = "org.reactivestreams" % "reactive-streams" % "1.0.4"
    val r2dbcPool = "io.r2dbc" % "r2dbc-pool" % "1.0.2.RELEASE" // ApacheV2

    // FIXME: when bumping, check if the overrides below (scram, reactor, netty) are still needed
    val r2dbcPostgres = "org.postgresql" % "r2dbc-postgresql" % "1.1.3.RELEASE" // ApacheV2

    // Override for the transitive dependency from r2dbc-postgresql
    // https://github.com/ongres/scram/releases
    val ScramVersion = "3.4"
    val scramClient = "com.ongres.scram" % "scram-client" % ScramVersion
    // r2dbc-postgresql also depends directly on scram-common, so Maven would pick its older version
    val scramCommon = "com.ongres.scram" % "scram-common" % ScramVersion

    // Override for the transitive dependency from r2dbc-postgresql. Version 1.1.3 declares Reactor Netty 1.1.22,
    // Reactor Core 3.5.20 and Netty 4.1.x. Overriding to Reactor Netty 1.3.x (with Reactor Core 3.8.x and Netty 4.2.x)
    // is outside the driver's tested range, but is kept to pick up Netty security fixes.
    // Reactor Netty 1.3.x is built on Netty 4.2, so NettyVersion below must be a 4.2.x release.
    // https://github.com/reactor/reactor-netty/releases
    val reactorNettyCore = "io.projectreactor.netty" % "reactor-netty-core" % "1.3.10"

    // Override for the transitive dependency from r2dbc-pool 1.0.2 (which declares reactor-pool 1.0.8 on Reactor Core 3.5).
    // Keep aligned with the reactor-pool version in the Reactor BOM (io.projectreactor:reactor-bom) that pairs with
    // reactorNettyCore above (2025.0.10: reactor-core 3.8.10, reactor-netty 1.3.10, reactor-pool 1.2.10).
    // https://github.com/reactor/reactor-pool/releases
    val reactorPool = "io.projectreactor.addons" % "reactor-pool" % "1.2.10"

    // Override for the transitive dependency from r2dbc-pool and r2dbc-postgresql (Reactor Core 3.5).
    // Keep aligned with the reactor-core version in the same Reactor BOM as reactorPool above.
    // https://github.com/reactor/reactor-core/releases
    val reactorCore = "io.projectreactor" % "reactor-core" % "3.8.10"

    // Netty requires all its modules to be on the same version. The modules below are only requested
    // transitively by reactor-netty, which lags behind netty releases), so each one has to be
    // overridden explicitly, or it stays behind on an unpatched version.
    // Must be on the same Netty minor version that reactorNettyCore is built on (4.2.x for Reactor Netty 1.3.x).
    // Note: netty-tcnative-* is versioned separately and is deliberately not listed here.
    val NettyVersion = "4.2.22.Final"
    val NettyModules = Seq(
      "netty-buffer",
      "netty-codec",
      "netty-codec-base",
      "netty-codec-compression",
      "netty-codec-dns",
      "netty-codec-http",
      "netty-codec-socks",
      "netty-common",
      "netty-handler",
      "netty-handler-proxy",
      "netty-resolver",
      "netty-resolver-dns",
      "netty-resolver-dns-classes-macos",
      "netty-resolver-dns-native-macos",
      "netty-transport",
      "netty-transport-classes-epoll",
      "netty-transport-native-epoll",
      "netty-transport-native-unix-common")
    // Native jars with a classifier. Maven treats a classifier as a separate dependency, so the NettyModules
    // overrides above don't apply to these. reactor-netty-core doesn't include osx-aarch_64 (Apple Silicon).
    val NettyClassifiedModules = Seq(
      "netty-resolver-dns-native-macos" -> "osx-aarch_64",
      "netty-resolver-dns-native-macos" -> "osx-x86_64",
      "netty-transport-native-epoll" -> "linux-x86_64")

    val h2 = "com.h2database" % "h2" % H2Version % Provided // EPL 1.0
    val r2dbcH2 = "io.r2dbc" % "r2dbc-h2" % R2dbcH2Version % Provided // ApacheV2
  }

  object TestDeps {
    val akkaStreamTyped = "com.typesafe.akka" %% "akka-stream-typed" % AkkaVersion % Test
    val akkaPersistenceTyped = "com.typesafe.akka" %% "akka-persistence-typed" % AkkaVersion % Test
    val akkaShardingTyped = "com.typesafe.akka" %% "akka-cluster-sharding-typed" % AkkaVersion % Test
    val akkaPersistenceTck = "com.typesafe.akka" %% "akka-persistence-tck" % AkkaVersion % Test
    val akkaTestkit = "com.typesafe.akka" %% "akka-actor-testkit-typed" % AkkaVersion % Test
    val akkaStreamTestkit = "com.typesafe.akka" %% "akka-stream-testkit" % AkkaVersion % Test
    val akkaJackson = "com.typesafe.akka" %% "akka-serialization-jackson" % AkkaVersion % Test

    // Note: out of sync with r2dc-postgresql which depends on 42.7.2
    val postgresql = "org.postgresql" % "postgresql" % "42.7.15" % Test // BSD-2-Clause

    val logback = "ch.qos.logback" % "logback-classic" % "1.6.8" % Test // EPL 1.0 / LGPL 2.1
    val scalaTest = "org.scalatest" %% "scalatest" % "3.2.20" % Test // ApacheV2
    val junit = "junit" % "junit" % "4.12" % Test // Eclipse Public License 1.0
    val junitInterface = "com.novocode" % "junit-interface" % "0.11" % Test // "BSD 2-Clause"
  }

  import Compile._

  val core = Seq(
    akkaPersistence,
    akkaPersistenceQuery,
    r2dbcSpi,
    reactiveStreams,
    r2dbcPool,
    r2dbcPostgres,
    scramClient,
    scramCommon,
    reactorNettyCore,
    reactorPool,
    reactorCore,
    h2,
    r2dbcH2,
    TestDeps.akkaPersistenceTck,
    TestDeps.akkaStreamTestkit,
    TestDeps.akkaTestkit,
    TestDeps.akkaJackson,
    TestDeps.akkaStreamTyped,
    TestDeps.logback,
    TestDeps.scalaTest)

  val migrationTests =
    Seq(
      "com.lightbend.akka" %% "akka-persistence-jdbc" % AkkaPersistenceJdbcVersion % Test,
      TestDeps.postgresql,
      TestDeps.logback,
      TestDeps.scalaTest,
      h2,
      r2dbcH2)

  val docs =
    Seq(
      // r2dbcPostgres is already a transitive dependency from core, but
      // sometimes sbt doesn't understand that ¯\_(ツ)_/¯
      r2dbcPostgres,
      TestDeps.akkaPersistenceTyped,
      "com.typesafe.akka" %% "akka-cluster-sharding-typed" % AkkaVersion)
}
