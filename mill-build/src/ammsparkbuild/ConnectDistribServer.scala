package ammsparkbuild

import mill.*

/** Starts a Spark Connect server out of a Spark distribution, via `sbin/start-connect-server.sh`.
  *
  * Spark 3.5 distributions don't ship the Connect server, so [[ConnectDistribServer.serverJar]] has
  * to be injected in their `jars/` directory - it is a shaded uber JAR, bringing its own gRPC and
  * protobuf, so it is the only one needed. Spark 4.x distributions ship `spark-connect` and work
  * unmodified.
  */
trait ConnectDistribServer extends Module {

  def sparkHome: T[PathRef]

  def connectDistribServerMaster: String = "local[4]"

  def extraEnv: T[Map[String, String]] = Task(Map.empty)

  /** Port the server listens on - cached for the same reason as [[ConnectServer.connectServerPort]]
    */
  def connectDistribServerPort: T[Int] = Task {
    ConnectServer.randomPort()
  }

  def connectDistribServer: Worker[ConnectDistribServer.Handle] = Task.Worker {
    val home   = sparkHome().path
    val port   = connectDistribServerPort()
    val handle = new ConnectDistribServer.Handle(home, port, extraEnv())
    handle.tryClose()
    ConnectServer.ensurePortAvailable(port, "connectDistribServerPort")
    os.proc(
      home / "sbin" / "start-connect-server.sh",
      "--master",
      connectDistribServerMaster,
      "--conf",
      s"spark.connect.grpc.binding.port=$port",
      // several of these servers can run at once on a CI machine, and the Spark UI isn't needed
      "--conf",
      "spark.ui.enabled=false"
    ).call(cwd = home, env = extraEnv(), stdin = os.Inherit, stdout = os.Inherit)
    handle.waitForStart()
    handle
  }
}

object ConnectDistribServer {

  /** The `spark-connect` uber JAR, which a Spark 3.5 distribution needs to run a Connect server */
  def serverJar(sparkVersion: String, scalaVersion: String): os.Path = {
    val sbv = scalaVersion.split('.').take(2).mkString(".")
    val files = coursier.Fetch()
      .addDependencies(
        coursier.Dependency(
          coursier.Module(
            coursier.Organization("org.apache.spark"),
            coursier.ModuleName(s"spark-connect_$sbv")
          ),
          coursier.version.VersionConstraint(sparkVersion)
        ).copy(transitive = false)
      )
      .run()
    files
      .map(f => os.Path(f.getAbsoluteFile))
      .find(_.last.startsWith("spark-connect_"))
      .getOrElse(sys.error(s"No spark-connect_$sbv:$sparkVersion JAR found"))
  }

  /** Handle on a Connect server started from a Spark distribution; close() stops it */
  class Handle(
    home: os.Path,
    val port: Int,
    extraEnv: Map[String, String]
  ) extends AutoCloseable {

    def remote: String = s"sc://localhost:$port"

    def waitForStart(): Unit =
      ConnectServer.awaitPort(port) {
        os.list(home / "logs")
          .filter(_.last.endsWith(".out"))
          .map(f => s"$f:${System.lineSeparator()}${os.read(f)}")
          .mkString(System.lineSeparator())
      }

    private def close0(check: Boolean = true): Unit =
      os.proc(home / "sbin" / "stop-connect-server.sh")
        .call(cwd = home, env = extraEnv, check = check, stdin = os.Inherit, stdout = os.Inherit)
    def tryClose(): Unit =
      close0(check = false)
    def close(): Unit =
      close0()
  }
}
