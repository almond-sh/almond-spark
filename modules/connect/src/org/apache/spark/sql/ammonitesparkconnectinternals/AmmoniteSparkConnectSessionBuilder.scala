package org.apache.spark.sql.ammonitesparkconnectinternals

import ammonite.interp.api.InterpAPI
import ammonite.repl.api.ReplAPI
import ammonite.util.Frame
import org.apache.spark.sql.SparkSession

import java.net.{URI, URL}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}

import scala.collection.mutable
import scala.util.control.NonFatal

object AmmoniteSparkConnectSessionBuilder {

  // Spark 4 moved the Connect session to its own class, a subclass of the abstract
  // org.apache.spark.sql.SparkSession of spark-sql-api. Up to Spark 3.5, the Connect session *is*
  // org.apache.spark.sql.SparkSession. Either way, org.apache.spark.sql.SparkSession is the right
  // type to hand back to users, which is why this module can be compiled against a single Connect
  // client version and used with both lines.
  private def connectSessionClassNames = List(
    // Spark 4.x
    "org.apache.spark.sql.connect.SparkSession",
    // Spark 3.4 / 3.5
    "org.apache.spark.sql.SparkSession"
  )

  private def connectSessionClass(loader: ClassLoader): Class[_] = {
    def load(names: List[String]): Class[_] =
      names match {
        case Nil =>
          throw new NoClassDefFoundError(
            "No Spark Connect SparkSession class found (tried " +
              connectSessionClassNames.mkString(", ") +
              "). Is spark-connect-client-jvm loaded in the session?"
          )
        case name :: rest =>
          try Class.forName(name, false, loader)
          catch {
            case _: ClassNotFoundException => load(rest)
          }
      }
    load(connectSessionClassNames)
  }

  private def prettyDir(dir: String): String = {
    val home = sys.props("user.home")
    if (dir.startsWith(home)) "~" + dir.stripPrefix(home)
    else dir
  }

  private def confEnvVars(clientVersion: Option[String]): Seq[String] =
    Seq("SPARK_CONF_DEFAULTS") ++
      clientVersion.map { version =>
        val binaryVersion = version.split('.').take(2).mkString(".")
        s"SPARK_CONF_DEFAULTS_${binaryVersion.filter(_ != '.')}"
      }
}

/** Creates Spark Connect sessions from an Ammonite session.
  *
  * Unlike [[org.apache.spark.sql.ammonitesparkinternals.AmmoniteSparkSessionBuilder]] in the core
  * module, this doesn't extend the Spark builder: the Connect builder is
  * `org.apache.spark.sql.SparkSession.Builder` up to Spark 3.5, and
  * `org.apache.spark.sql.connect.SparkSession.Builder`, a subclass of
  * `org.apache.spark.sql.SparkSessionBuilder`, from Spark 4 on. It wraps one instead, and reflects
  * on it.
  */
class AmmoniteSparkConnectSessionBuilder(implicit
  interpApi: InterpAPI,
  replApi: ReplAPI
) {

  import AmmoniteSparkConnectSessionBuilder.{confEnvVars, connectSessionClass, prettyDir}

  override def toString = "AmmoniteSparkConnectSessionBuilder"

  def printLine(line: String, htmlLine: String = null): Unit =
    println(line)

  private val loader = Thread.currentThread().getContextClassLoader

  private val options   = new mutable.LinkedHashMap[String, String]
  private var remote0   = Option.empty[String]
  private var appName0  = Option.empty[String]
  private var master0   = Option.empty[String]
  private var sendJars0 = true

  private var ignoreJars0     = Set.empty[URI]
  private var sendSourceJars0 = false
  private var keepJars0       = Seq.empty[URI => Boolean]

  private var classFinderOpt = Option.empty[SessionClassFinder]

  /** How many classes compiled at the prompt were uploaded to the Connect server so far
    *
    * `0` until [[getOrCreate]] was called. Mostly useful to check the client isn't re-uploading the
    * whole session on every action.
    */
  def uploadedClassCount: Int =
    classFinderOpt.fold(0)(_.sentCount)

  private def init(): Unit = {
    for {
      envVar <- confEnvVars(SparkConnectDependencies.clientVersion(loader))
      path   <- sys.env.get(envVar)
    } {
      printLine(
        s"Loading spark conf from ${prettyDir(path)}",
        s"Loading spark conf from <code>${prettyDir(path)}</code>"
      )
      loadConf(path)
    }

    for (remoteFromEnv <- sys.env.get("SPARK_REMOTE"))
      remote(remoteFromEnv)
  }

  init()

  /** The Connect server to talk to, like `"sc://localhost:15002"`
    *
    * Defaults to the `SPARK_REMOTE` environment variable if it is set.
    */
  def remote(url: String): this.type = {
    remote0 = Some(url)
    this
  }

  def config(key: String, value: String): this.type = {
    options(key) = value
    this
  }

  def config(key: String, value: Long): this.type =
    config(key, value.toString)

  def config(key: String, value: Double): this.type =
    config(key, value.toString)

  def config(key: String, value: Boolean): this.type =
    config(key, value.toString)

  /** Accepted for source compatibility with `AmmoniteSparkSession.builder()` - a no-op, like it is
    * on the Connect builder itself
    */
  def appName(name: String): this.type = {
    appName0 = Some(name)
    this
  }

  /** Accepted for source compatibility with `AmmoniteSparkSession.builder()`
    *
    * Where the Spark application runs is a Connect server side concern, so this is a no-op, like it
    * is on the Connect builder itself.
    */
  def master(master: String): this.type = {
    master0 = Some(master)
    this
  }

  /** Whether to upload the JARs loaded in the session to the Connect server (true by default) */
  def sendJars(send: Boolean = true): this.type = {
    sendJars0 = send
    this
  }

  /** JARs that should never be uploaded to the Connect server */
  def ignoreJars(ignore: Set[URI]): this.type = {
    ignoreJars0 = ignoreJars0 ++ ignore
    this
  }

  def sendSourceJars(send: Boolean): this.type = {
    sendSourceJars0 = send
    this
  }

  /** Only upload the JARs `keep` accepts */
  def keepJars(keep: URI => Boolean): this.type = {
    keepJars0 = keepJars0 :+ keep
    this
  }

  def loadConf(path: String, ignore: Set[String] = Set()): this.type = {

    val content = new String(Files.readAllBytes(Paths.get(path)), StandardCharsets.UTF_8)

    val extraProps = content
      .linesIterator
      .toVector
      .filter(!_.startsWith("#"))
      .map(_.split("\\s+", 2))
      .collect { case Array(k, v) => k -> v }

    for ((k, v) <- extraProps if !ignore(k))
      config(k, v)

    this
  }

  // The JARs the Connect client itself lives in. Those are on the session class path just like the
  // user's own dependencies, but the server has a Spark of its own and must not be sent them.
  private def excludedJars(): Set[URI] = {

    def viaClassLoader(): Seq[URI] = {
      val clientLoader = Option(
        Class.forName(
          "org.apache.spark.sql.connect.client.SparkConnectClient",
          false,
          loader
        ).getClassLoader
      )
      clientLoader.toSeq.flatMap(Jars.classPath).map(_.toURI)
    }

    val jars = SparkConnectDependencies.clientVersion(loader) match {
      case Some(version) =>
        try SparkConnectDependencies.clientJars(
            version,
            interpApi.repositories(),
            interpApi.resolutionHooks
          )
        catch {
          case e: Exception =>
            printLine(
              s"Warning: can't resolve the dependencies of spark-connect-client-jvm $version " +
                s"(${e.getMessage}), not uploading any JAR loaded before the session was created"
            )
            viaClassLoader()
        }
      case None =>
        printLine(
          "Warning: can't tell which version of spark-connect-client-jvm is loaded, " +
            "not uploading any JAR loaded before the session was created"
        )
        viaClassLoader()
    }

    jars.map(Jars.normalize).toSet
  }

  private def toBeSent(jars: Seq[URI], excluded: Set[URI]): Seq[URI] = {
    val nonClientJars = jars.filter { uri =>
      !excluded.contains(Jars.normalize(uri)) &&
      !ignoreJars0.contains(uri) &&
      !Jars.isJdkJar(uri) &&
      (sendSourceJars0 || !Jars.isSourceJar(uri))
    }
    keepJars0.foldLeft(nonClientJars)(_.filter(_))
  }

  private def jarsOf(classPath: Seq[URL]): Seq[URI] =
    classPath
      .filter(Jars.shouldPassToSpark)
      .map(_.toURI)
      .distinct

  /** The JARs loaded when the session is created
    *
    * Both the ones added at the prompt (via `//> using dep …` or `interp.load.cp`) and the ones
    * Ammonite itself was launched with: the classes compiled at the prompt reference Ammonite's own
    * runtime (`pprint` in particular, which the code the REPL generates to print results calls),
    * and the Connect server needs those to deserialize the closures of UDFs.
    */
  private def initialJars(): Seq[URI] = {
    val sessionJars = replApi.sess.frames.flatMap(_.classpath)
    val baseJars = replApi
      .sess
      .frames
      .lastOption
      .toSeq
      .flatMap(frame => Jars.classPath(frame.classloader.getParent))
    jarsOf(baseJars ++ sessionJars)
  }

  def getOrCreate(): SparkSession = {

    for (className <- SparkConnectDependencies.classicSparkFound(loader))
      sys.error(
        s"A classic Spark is loaded in this session ($className found). Classic Spark and the " +
          "Spark Connect client can't share a class path - use AmmoniteSparkSession.builder() " +
          "from sh.almond::ammonite-spark for classic Spark, or start a new session with only " +
          "spark-connect-client-jvm in it for Spark Connect."
      )

    if (!SparkConnectDependencies.sparkConnectClientFound(loader))
      sys.error(
        "No Spark Connect client found in this session. Load one with " +
          "//> using dep org.apache.spark::spark-connect-client-jvm:VERSION"
      )

    val sessionClass    = connectSessionClass(loader)
    val underlying      = sessionClass.getMethod("builder").invoke(null)
    val underlyingClass = underlying.getClass

    for (url <- remote0)
      underlyingClass.getMethod("remote", classOf[String]).invoke(underlying, url)
    for (name <- appName0)
      underlyingClass.getMethod("appName", classOf[String]).invoke(underlying, name)
    for (master <- master0)
      underlyingClass.getMethod("master", classOf[String]).invoke(underlying, master)

    val configMethod = underlyingClass.getMethod("config", classOf[String], classOf[String])
    for ((k, v) <- options)
      configMethod.invoke(underlying, k, v)

    printLine("Creating SparkSession")
    val session = underlyingClass
      .getMethod("getOrCreate")
      .invoke(underlying)
      .asInstanceOf[SparkSession]

    // Uploads the classes compiled at the prompt. Spark's own Connect REPL registers an
    // AmmoniteClassFinder here - see SessionClassFinder for why this one is used instead.
    val classFinder = new SessionClassFinder(
      replApi.sess,
      new Artifacts(session.getClass.getClassLoader)
    )
    classFinderOpt = Some(classFinder)
    session
      .getClass
      .getMethod("registerClassFinder", classOf[org.apache.spark.sql.connect.client.ClassFinder])
      .invoke(session, classFinder)

    if (sendJars0) {
      val excluded = excludedJars()

      // JARs loaded when the session is created…
      val jars = toBeSent(initialJars(), excluded)
      if (jars.nonEmpty)
        printLine(s"Sending ${jars.length} JAR(s) to the Spark Connect server")
      for (uri <- jars)
        session.addArtifact(uri)

      // …and those added later on, via //> using dep … or interp.load.cp
      replApi.sess.frames.head.addHook {
        new Frame.Hook {
          def addClasspath(additional: Seq[URL]): Unit =
            for (uri <- toBeSent(jarsOf(additional), excluded))
              session.addArtifact(uri)
        }
      }
    }

    interpApi.beforeExitHooks += { v =>
      try session.stop()
      catch {
        case _: Throwable =>
      }
      v
    }

    // Interrupting the code being run (Ctrl-C in the Ammonite REPL, interrupting a cell in
    // Almond) stops the thread waiting for the results of the server, but not what the server
    // runs. We interrupt that too. Several sessions can be alive at once, each gets its own hook.
    interpApi.addPostInterruptHook(
      s"ammonite-spark-connect-interrupt-${java.util.UUID.randomUUID()}",
      { () =>
        try session.interruptAll()
        catch {
          case NonFatal(_) =>
          // the session might have been stopped since then, there's nothing to interrupt then
        }
        ()
      }
    )

    session
  }
}
