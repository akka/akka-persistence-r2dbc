/*
 * Copyright (C) 2022 - 2025 Lightbend Inc. <https://akka.io>
 */

package akka.persistence.r2dbc.internal.postgres

import java.io.DataInputStream
import java.net.InetAddress
import java.net.ServerSocket
import java.net.Socket
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.security.KeyStore
import java.security.cert.CertificateException
import java.util.concurrent.atomic.AtomicBoolean
import javax.net.ssl.KeyManagerFactory
import javax.net.ssl.SSLContext
import javax.net.ssl.SSLSocket

import scala.annotation.tailrec
import scala.concurrent.duration._
import scala.util.Try

import com.typesafe.config.ConfigFactory
import io.r2dbc.spi.Connection
import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import reactor.core.publisher.Mono

/**
 * Runs the TLS handshake against a stub server, so it doesn't need a database.
 */
class PostgresSslModeSpec extends AnyWordSpec with Matchers with BeforeAndAfterAll {

  private val password = "changeit"

  private val dir: Path = Files.createTempDirectory(Files.createDirectories(Paths.get("target")), "ssl-mode")
  private val keyStorePath = dir.resolve("server.p12")
  private val certPath = dir.resolve("server.crt")

  private def keytool(args: String*): Unit = {
    val command = Paths.get(System.getProperty("java.home"), "bin", "keytool").toString +: args
    val exitCode = new ProcessBuilder(command: _*).inheritIO().start().waitFor()
    require(exitCode == 0, s"keytool failed with exit code $exitCode")
  }

  // self-signed, for a host name that doesn't match the address that the client connects to
  private lazy val serverSslContext: SSLContext = {
    val keyStore = KeyStore.getInstance("PKCS12")
    val in = Files.newInputStream(keyStorePath)
    try keyStore.load(in, password.toCharArray)
    finally in.close()
    val keyManagers = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm)
    keyManagers.init(keyStore, password.toCharArray)
    val context = SSLContext.getInstance("TLS")
    context.init(keyManagers.getKeyManagers, null, null)
    context
  }

  override protected def beforeAll(): Unit = {
    keytool(
      "-genkeypair",
      "-keystore",
      keyStorePath.toString,
      "-storetype",
      "PKCS12",
      "-storepass",
      password,
      "-alias",
      "server",
      "-keyalg",
      "RSA",
      "-keysize",
      "2048",
      "-dname",
      "CN=db.example.com",
      "-ext",
      "SAN=dns:db.example.com")
    keytool(
      "-exportcert",
      "-rfc",
      "-keystore",
      keyStorePath.toString,
      "-storepass",
      password,
      "-alias",
      "server",
      "-file",
      certPath.toString)
  }

  /** Accepts the SSLRequest and records whether the client sends anything over TLS. */
  private final class StubServer extends AutoCloseable {
    private val serverSocket = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"))
    val port: Int = serverSocket.getLocalPort
    val receivedStartup = new AtomicBoolean

    private val thread = new Thread(() => acceptLoop())
    thread.setDaemon(true)
    thread.start()

    @tailrec private def acceptLoop(): Unit = {
      val accepted = Try(serverSocket.accept())
      if (accepted.isSuccess) {
        Try(handle(accepted.get))
        Try(accepted.get.close())
        acceptLoop()
      }
    }

    private def handle(socket: Socket): Unit = {
      socket.setSoTimeout(5000)
      new DataInputStream(socket.getInputStream).readFully(new Array[Byte](8))
      socket.getOutputStream.write('S')
      val tls = serverSslContext.getSocketFactory
        .createSocket(socket, null, socket.getPort, false)
        .asInstanceOf[SSLSocket]
      tls.setUseClientMode(false)
      new DataInputStream(tls.getInputStream).readInt()
      receivedStartup.set(true)
    }

    override def close(): Unit = serverSocket.close()
  }

  // the stub closes the connection after the startup message, so connecting always fails
  private def connect(settings: Int => String): (Boolean, Throwable) = {
    val server = new StubServer
    try {
      val config = ConfigFactory
        .parseString(settings(server.port))
        .withFallback(ConfigFactory.defaultReference().getConfig("akka.persistence.r2dbc.postgres"))
      val connectionFactory = PostgresDialect.createConnectionFactory(config, (builder, _) => builder.build())
      val connection: Mono[Connection] = Mono.from[Connection](connectionFactory.create())
      val failure = intercept[Exception](connection.block(java.time.Duration.ofSeconds(10)))
      (server.receivedStartup.get, failure)
    } finally server.close()
  }

  private def sslSettings(mode: String)(port: Int): String =
    s"""
    host = "127.0.0.1"
    port = $port
    user = "postgres"
    password = "postgres"
    database = "postgres"
    ssl {
      enabled = on
      mode = "$mode"
      root-cert = "${certPath.toAbsolutePath}"
    }
    """

  private def urlSettings(mode: String)(port: Int): String =
    s"""
    url = "r2dbc:postgresql://postgres:postgres@127.0.0.1:$port/postgres?sslMode=$mode&sslRootCert=${certPath.toAbsolutePath}"
    """

  @tailrec private def causes(t: Throwable, acc: List[Throwable] = Nil): List[Throwable] =
    if (t eq null) acc else causes(t.getCause, t :: acc)

  "The Postgres connection factory" should {

    "not check the host name with ssl mode verify-ca" in {
      val (receivedStartup, _) = connect(sslSettings("verify-ca"))
      receivedStartup shouldBe true
    }

    "not check the host name with sslMode verify-ca in the url" in {
      val (receivedStartup, _) = connect(urlSettings("verify-ca"))
      receivedStartup shouldBe true
    }

    "check the host name with ssl mode verify-full" in {
      val (receivedStartup, failure) = connect(sslSettings("verify-full"))
      receivedStartup shouldBe false
      causes(failure).exists(_.isInstanceOf[CertificateException]) shouldBe true
    }
  }
}
