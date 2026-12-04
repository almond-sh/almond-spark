package ammsparkbuild

import mill.*

import java.net.{InetSocketAddress, Socket}

import scala.util.Properties.isWin
import scala.util.control.NonFatal

trait StandaloneCluster extends Module {

  def sparkHome: T[PathRef]

  // Host the standalone cluster binds to
  def standaloneClusterHost: String = "localhost"

  def extraEnv: T[Map[String, String]] = Task(Map.empty)

  // Start a Spark standalone master against the local distribution
  def sparkMaster = Task.Worker {
    val home      = sparkHome().path
    val env       = extraEnv()
    val masterUrl = s"spark://$standaloneClusterHost:${StandaloneCluster.masterPort}"
    if (isWin) {
      val process = StandaloneCluster.launch(
        home,
        "org.apache.spark.deploy.master.Master",
        Seq("--host", standaloneClusterHost, "--port", StandaloneCluster.masterPort.toString),
        env,
        Task.dest
      )
      StandaloneCluster.waitFor(process, "the Spark master to listen on its port") {
        StandaloneCluster.canConnect(standaloneClusterHost, StandaloneCluster.masterPort)
      }
      new StandaloneCluster.SparkMasterHandle(masterUrl, () => process.destroy())
    }
    else {
      def stop(check: Boolean): Unit =
        os.proc(home / "sbin" / "stop-master.sh")
          .call(
            cwd = home,
            env = env,
            check = check,
            stdin = os.Inherit,
            stdout = os.Inherit
          )
      stop(check = false)
      os.proc(home / "sbin" / "start-master.sh", "--host", standaloneClusterHost)
        .call(cwd = home, env = env, stdin = os.Inherit, stdout = os.Inherit)
      new StandaloneCluster.SparkMasterHandle(masterUrl, () => stop(check = true))
    }
  }

  // Start a Spark standalone worker (slave) attached to sparkMaster
  def sparkSlave = Task.Worker {
    val home   = sparkHome().path
    val env    = extraEnv()
    val master = sparkMaster().master
    val args   = Seq("--host", standaloneClusterHost, "-c", "4", "-m", "4g", master)
    if (isWin) {
      val hadoopHome = StandaloneCluster.winutilsHadoopHome(Task.dest / "hadoop")
      val process = StandaloneCluster.launch(
        home,
        "org.apache.spark.deploy.worker.Worker",
        Seq("--work-dir", (Task.dest / "work").toString) ++ args,
        // The executors that the worker launches inherit that
        env + ("HADOOP_HOME" -> hadoopHome.toString),
        Task.dest
      )
      StandaloneCluster.waitFor(process, "the Spark worker to register with the master") {
        os.read(process.log).contains("Successfully registered with master")
      }
      new StandaloneCluster.SparkSlaveHandle(() => process.destroy())
    }
    else {
      def stop(check: Boolean): Unit =
        os.proc(StandaloneCluster.workerScript(home, "stop"))
          .call(
            cwd = home,
            env = env,
            check = check,
            stdin = os.Inherit,
            stdout = os.Inherit
          )
      stop(check = false)
      os.proc(StandaloneCluster.workerScript(home, "start"), args)
        .call(cwd = home, env = env, stdin = os.Inherit, stdout = os.Inherit)
      new StandaloneCluster.SparkSlaveHandle(() => stop(check = true))
    }
  }
}

object StandaloneCluster {

  private def masterPort = 7077

  private def workerScript(home: os.Path, action: String): os.Path = {
    val worker = home / "sbin" / s"$action-worker.sh"
    if (os.exists(worker)) worker
    else home / "sbin" / s"$action-slave.sh"
  }

  // On Windows, Spark executors call Hadoop's FileUtil.chmod on each JAR they fetch
  // from the driver. Hadoop does that by running %HADOOP_HOME%\bin\winutils.exe, and
  // fails if it can't find it, so that the executors exit right away (and the worker
  // keeps launching new ones, so that Spark jobs hang). Hadoop doesn't ship Windows
  // binaries, so we use the ones from cdarlint/winutils, pinned to a commit. That
  // winutils.exe needs the Visual C++ runtime (VCRUNTIME140.dll), that GitHub-hosted
  // Windows runners have.
  private def winutilsUrl =
    "https://raw.githubusercontent.com/cdarlint/winutils/7386986d5d8a079b5cd4464f4599766dd27e7d13/" +
      "hadoop-3.3.6/bin/winutils.exe"

  // Create a HADOOP_HOME with only bin/winutils.exe under dir, and return it
  private def winutilsHadoopHome(dir: os.Path): os.Path = {
    os.copy(
      SparkHome.download(winutilsUrl),
      dir / "bin" / "winutils.exe",
      replaceExisting = true,
      createFolders = true
    )
    dir
  }

  // A Spark daemon launched by launch() below, writing its output to log
  private final class Daemon(val process: os.SubProcess, val log: os.Path) {
    def destroy(): Unit =
      process.destroy()
  }

  // The scripts under sbin/ are bash scripts, that don't work on Windows (and Spark
  // ships no Windows equivalent of them), so on Windows we start the master and the
  // worker ourselves, running in the background what bin/spark-class would run.
  // Their output goes to a file under logDir.
  private def launch(
    home: os.Path,
    mainClass: String,
    args: Seq[String],
    extraEnv: Map[String, String],
    logDir: os.Path
  ): Daemon = {
    val javaCommand = extraEnv.get("JAVA_HOME") match {
      case Some(javaHome) => (os.Path(javaHome) / "bin" / "java").toString
      case None           => "java"
    }
    // "*" isn't a valid path segment on Windows, so we can't use os.Path for "jars/*"
    val classPath = Seq(
      (home / "conf").toString,
      (home / "jars").toString + java.io.File.separator + "*"
    ).mkString(java.io.File.pathSeparator)
    // What bin/load-spark-env.{sh,cmd} sets when the sbin/ scripts run. Spark's launcher
    // library, that the worker relies on to launch executors, needs it.
    val scalaBinaryVersion = os.list(home / "jars")
      .map(_.last)
      .collectFirst {
        case name if name.startsWith("scala-library-") && name.endsWith(".jar") =>
          name.stripPrefix("scala-library-").split('.').take(2).mkString(".")
      }
      .getOrElse(sys.error(s"No scala-library JAR found under ${home / "jars"}"))
    val log = logDir / s"spark-$mainClass.out"
    os.makeDir.all(logDir)
    System.err.println(s"Starting $mainClass, logging to $log")
    val process = os.proc(javaCommand, "-cp", classPath, "-Xmx1g", mainClass, args).spawn(
      cwd = home,
      env = extraEnv ++ Seq(
        "SPARK_HOME"          -> home.toString,
        "SPARK_SCALA_VERSION" -> scalaBinaryVersion
      ),
      stdin = os.Pipe,
      stdout = log,
      mergeErrIntoOut = true
    )
    new Daemon(process, log)
  }

  private def canConnect(host: String, port: Int): Boolean = {
    val socket = new Socket
    try {
      socket.connect(new InetSocketAddress(host, port), 1000)
      true
    }
    catch {
      case NonFatal(_) => false
    }
    finally socket.close()
  }

  private def waitFor(daemon: Daemon, what: String)(ready: => Boolean): Unit = {
    System.err.println(s"Waiting for $what")
    val deadline = System.nanoTime() + 2L * 60L * 1000L * 1000L * 1000L
    while (!ready) {
      val alive = daemon.process.isAlive()
      if (!alive || System.nanoTime() > deadline) {
        val message =
          if (alive) s"Timeout while waiting for $what"
          else s"Process exited (exit code ${daemon.process.exitCode()}) while waiting for $what"
        daemon.destroy()
        System.err.println(s"Output of ${daemon.log}:")
        System.err.println(if (os.exists(daemon.log)) os.read(daemon.log) else "(none)")
        sys.error(message)
      }
      Thread.sleep(500L)
    }
  }

  // Handle on a running Spark standalone master. `master` is the SPARK_MASTER URL;
  // close() stops the master.
  class SparkMasterHandle(val master: String, stop: () => Unit) extends AutoCloseable {
    def close(): Unit =
      stop()
  }

  // Handle on a running Spark standalone worker (slave); close() stops it.
  class SparkSlaveHandle(stop: () => Unit) extends AutoCloseable {
    def close(): Unit =
      stop()
  }

}
