package ammsparkbuild

import mill.*

import java.net.{InetSocketAddress, ServerSocket, Socket}

/** Starts a Spark Connect server for the tests to talk to.
  *
  * `org.apache.spark.sql.connect.service.SparkConnectServer` does nothing more than
  * `SparkSession.builder.getOrCreate()` followed by `SparkConnectService.start(sc)`, so a plain JVM
  * over a coursier-resolved `spark-connect` + `spark-sql` class path is enough - no Spark
  * distribution and no `SPARK_HOME` needed, which mirrors what ammonite-spark does on the client
  * side. See [[ConnectDistribServer]] for the Spark distribution based counterpart.
  */
trait ConnectServer extends Module {

  /** Spark version of the *server* - the client one is a separate cross value */
  def connectServerSparkVersion: String

  /** Scala version of the client: the server artifacts are pulled for its binary version, and the
    * server runs with at least that Scala version
    */
  def connectServerScalaVersion: String

  /** JVM the server runs on, e.g. `"temurin:11"` */
  def connectServerJvmId: String

  def connectServerJavaHome: T[PathRef] = Task {
    PathRef(JavaHomes.get(connectServerJvmId))
  }

  def connectServerClassPath: T[Seq[PathRef]] = Task {
    val sbv = connectServerScalaVersion.split('.').take(2).mkString(".")
    def dependency(org: String, name: String, version: String) =
      coursier.Dependency(
        coursier.Module(coursier.Organization(org), coursier.ModuleName(name)),
        coursier.version.VersionConstraint(version)
      )
    def sparkDependency(name: String) =
      dependency("org.apache.spark", s"${name}_$sbv", connectServerSparkVersion)
    // UDF closures are Java-serialized by the client, and deserialized by the server, which fails
    // if the server runs an older Scala version than the client, whose classes might have changed
    // serialVersionUID. Adding these brings the Scala version of the server up to the one of the
    // client if needed, and leaves it unchanged otherwise.
    def scalaDependency(name: String) =
      dependency("org.scala-lang", name, connectServerScalaVersion)
    coursier.Fetch()
      .addDependencies(
        sparkDependency("spark-connect"),
        sparkDependency("spark-sql"),
        scalaDependency("scala-library"),
        scalaDependency("scala-reflect")
      )
      .run()
      .map(f => PathRef(os.Path(f.getAbsoluteFile)))
  }

  /** Port the server listens on
    *
    * Picked once and cached, rather than in [[connectServer]]: Mill hashes a worker by its inputs,
    * not by its value, so the tasks reading the port off a worker - like [[connectServerTestEnv]] -
    * aren't re-evaluated when the worker is re-created (on a Mill daemon restart, say). A port
    * picked anew by each worker would leave them pointing at a server that is gone.
    */
  def connectServerPort: T[Int] = Task {
    ConnectServer.randomPort()
  }

  def connectServer: Worker[ConnectServer.Handle] = Task.Worker {
    val port = connectServerPort()
    ConnectServer.ensurePortAvailable(port, "connectServerPort")
    val workDir = Task.dest / "work"
    os.makeDir.all(workDir)
    val logFile = Task.dest / "connect-server.log"
    os.remove(logFile)

    val proc = os.proc(
      connectServerJavaHome().path / "bin" / "java",
      "-Xmx2g",
      ConnectServer.addOpens,
      "-cp",
      connectServerClassPath().map(_.path).mkString(java.io.File.pathSeparator),
      s"-Dspark.connect.grpc.binding.port=$port",
      "-Dspark.master=local[4]",
      // several of these servers can run at once on a CI machine, and the Spark UI isn't needed
      "-Dspark.ui.enabled=false",
      s"-Dspark.sql.warehouse.dir=${workDir / "warehouse"}",
      s"-Dderby.system.home=$workDir",
      "org.apache.spark.sql.connect.service.SparkConnectServer"
    ).spawn(cwd = workDir, stdout = logFile, mergeErrIntoOut = true)

    val handle = new ConnectServer.Handle(proc, port, logFile)
    handle.waitForStart()
    handle
  }

  /** Environment the tests run with - starts the server as a side effect */
  def connectServerTestEnv: T[Map[String, String]] = Task {
    val server = connectServer()
    Map(
      "SPARK_REMOTE"                  -> server.remote,
      "AMMSPARK_SERVER_SPARK_VERSION" -> connectServerSparkVersion
    )
  }
}

object ConnectServer {

  // Spark accesses JDK internals the module system locks down since Java 9
  def addOpens: Seq[String] = Seq(
    "-XX:+IgnoreUnrecognizedVMOptions",
    "--add-opens=java.base/java.lang=ALL-UNNAMED",
    "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
    "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
    "--add-opens=java.base/java.io=ALL-UNNAMED",
    "--add-opens=java.base/java.net=ALL-UNNAMED",
    "--add-opens=java.base/java.nio=ALL-UNNAMED",
    "--add-opens=java.base/java.util=ALL-UNNAMED",
    "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
    "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
    "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
    "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
    "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
    "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"
  )

  def randomPort(): Int = {
    val socket = new ServerSocket(0)
    try socket.getLocalPort
    finally socket.close()
  }

  /** Fails if something already listens on `port`, which would be mistaken for our server */
  def ensurePortAvailable(port: Int, portTask: String): Unit =
    if (connects(port))
      sys.error(
        s"Port $port, which the Spark Connect server is meant to listen on, is already in use. " +
          s"Stop whatever listens on it, or run ./mill clean on the $portTask task to pick another one."
      )

  private def connects(port: Int): Boolean = {
    val socket = new Socket
    try {
      socket.connect(new InetSocketAddress("localhost", port), 500)
      true
    }
    catch {
      case _: java.io.IOException => false
    }
    finally socket.close()
  }

  /** Waits until something accepts connections on `port`
    *
    * `diagnostics` is evaluated to report what the server logged, if it never comes up.
    */
  def awaitPort(
    port: Int,
    timeout: java.time.Duration = java.time.Duration.ofMinutes(3),
    check: () => Unit = () => ()
  )(diagnostics: => String): Unit = {
    val deadline = System.currentTimeMillis() + timeout.toMillis
    while (!connects(port)) {
      check()
      if (System.currentTimeMillis() > deadline)
        sys.error(
          s"Timeout waiting for the Spark Connect server to listen on port $port:" +
            System.lineSeparator() + diagnostics
        )
      Thread.sleep(200L)
    }
  }

  /** Handle on a running Spark Connect server; close() stops it */
  class Handle(
    proc: os.SubProcess,
    val port: Int,
    val logFile: os.Path
  ) extends AutoCloseable {

    def remote: String = s"sc://localhost:$port"

    /** Waits until the gRPC port accepts connections */
    def waitForStart(): Unit =
      ConnectServer.awaitPort(
        port,
        check = () =>
          if (!proc.isAlive())
            sys.error(
              s"Spark Connect server exited with code ${proc.exitCode()} before it came up, log:" +
                System.lineSeparator() + os.read(logFile)
            )
      )(os.read(logFile))

    def close(): Unit =
      proc.destroy(shutdownGracePeriod = 10000L)
  }
}
