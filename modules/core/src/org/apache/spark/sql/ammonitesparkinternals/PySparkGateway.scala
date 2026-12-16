package org.apache.spark.sql.ammonitesparkinternals

import java.net.InetAddress
import java.nio.charset.StandardCharsets
import java.security.SecureRandom
import java.util.concurrent.ConcurrentHashMap
import java.util.{Base64, Locale, UUID}

import org.apache.spark.api.java.JavaSparkContext
import org.apache.spark.sql.{DataFrame, Dataset, SparkSession}

import scala.io.Source

/** Lets PySpark, running in the Python interpreter of ScalaPy, use a SparkSession created from
  * Scala
  *
  * PySpark drives the JVM via Py4J. Usually, the `pyspark` module launches a JVM with
  * `spark-submit`, which starts a Py4J server and reports its port and secret back to Python.
  * Conversely, when the JVM launches Python (`spark-submit app.py`), it passes them to Python via
  * `PYSPARK_GATEWAY_PORT` and `PYSPARK_GATEWAY_SECRET`. Here, both Python and the JVM run in the
  * same process, the Ammonite or Almond one, and Python is driven by ScalaPy. So we start a Py4J
  * server like `org.apache.spark.api.python.Py4JServer` does, and have the Python side
  * (`ammonite_spark_pyspark.py`) connect to it, and wrap the JVM SparkSession in PySpark classes.
  *
  * The Py4J server is started once, and kept for the lifetime of the JVM, like PySpark keeps its
  * connection to the JVM even after its SparkContext was stopped.
  */
private[sql] object PySparkGateway {

  /** What Python gets via `gateway.entry_point`
    *
    * It gives Python the SparkSession to wrap in PySpark classes, and the JVM objects passed
    * between Scala and Python (see [[toPython]] and [[fromPython]]).
    */
  final class EntryPoint {
    @volatile private var current: SparkSession = _
    private[PySparkGateway] def set(session: SparkSession): Unit =
      current = session
    def session(): SparkSession              = current
    def javaSparkContext(): JavaSparkContext = new JavaSparkContext(current.sparkContext)

    private val objects = new ConcurrentHashMap[String, AnyRef]

    /** Keeps `obj` until [[take]] is called with the returned key */
    def put(obj: AnyRef): String = {
      val key = UUID.randomUUID().toString
      objects.put(key, obj)
      key
    }
    def take(key: String): AnyRef =
      Option(objects.remove(key)).getOrElse {
        throw new NoSuchElementException(s"No object with key $key")
      }
  }

  private final class Server(
    val port: Int,
    val secret: String,
    val pinThread: Boolean,
    val entryPoint: EntryPoint
  )

  private var serverOpt = Option.empty[Server]

  /** Whether Python threads should be pinned to JVM threads, like PySpark does by default since
    * Spark 3.2
    *
    * The Py4J server we start depends on it (a `ClientServer` if they're pinned, a `GatewayServer`
    * otherwise), and the Python side has to agree. Like PySpark, `PYSPARK_PIN_THREAD` can override
    * the default, from Spark 3.0 onwards.
    */
  private def pinThread(): Boolean =
    SparkVersion.isAtLeast(3, 0) &&
    sys.env
      .get("PYSPARK_PIN_THREAD")
      .map(_.toLowerCase(Locale.ROOT) == "true")
      .getOrElse(SparkVersion.isAtLeast(3, 2))

  private def createSecret(): String = {
    val bytes = new Array[Byte](32)
    new SecureRandom().nextBytes(bytes)
    bytes.map(b => "%02x".format(b & 0xff)).mkString
  }

  /** Starts the Py4J server, like `org.apache.spark.api.python.Py4JServer` does, but with an entry
    * point
    */
  private def startServer(): Server = {
    val secret     = createSecret()
    val localhost  = InetAddress.getLoopbackAddress
    val entryPoint = new EntryPoint
    val pin        = pinThread()
    // The threads of the server, and of its connections, inherit our context class loader, that
    // Py4J uses to load the classes Python asks for. In Ammonite and Almond, it's the one of the
    // session, that loaded Spark.
    val port =
      if (pin) {
        val server = new py4j.ClientServer.ClientServerBuilder(entryPoint)
          .authToken(secret)
          .javaPort(0)
          .javaAddress(localhost)
          .build()
        server.startServer()
        server.getJavaServer.getListeningPort
      }
      else {
        val server = new py4j.GatewayServer.GatewayServerBuilder(entryPoint)
          .authToken(secret)
          .javaPort(0)
          .javaAddress(localhost)
          .callbackClient(py4j.GatewayServer.DEFAULT_PYTHON_PORT, localhost, secret)
          .build()
        server.start()
        server.getListeningPort
      }
    new Server(port, secret, pin, entryPoint)
  }

  private def server(): Server = synchronized {
    serverOpt.getOrElse {
      val server = startServer()
      serverOpt = Some(server)
      server
    }
  }

  private val moduleName = "ammonite_spark_pyspark"

  /** Python code loading `ammonite_spark_pyspark.py` as the `ammonite_spark_pyspark` module
    *
    * Its source is passed in base64, so that we don't have to escape it, nor to pass it to Python
    * with the ScalaPy API.
    */
  private lazy val loadModuleCode: String = {
    val source = {
      val is = getClass.getClassLoader.getResourceAsStream(
        s"org/apache/spark/sql/ammonitesparkinternals/$moduleName.py"
      )
      if (is == null)
        sys.error(s"$moduleName.py resource not found")
      try Source.fromInputStream(is, StandardCharsets.UTF_8.name()).mkString
      finally is.close()
    }
    val encoded = Base64.getEncoder.encodeToString(source.getBytes(StandardCharsets.UTF_8))
    s"""def __ammonite_spark_load_pyspark_module():
       |    import base64, sys, types
       |    if "$moduleName" in sys.modules:
       |        return
       |    mod = types.ModuleType("$moduleName")
       |    mod.__file__ = "$moduleName.py"
       |    source = base64.b64decode("$encoded").decode("utf-8")
       |    exec(compile(source, mod.__file__, "exec"), mod.__dict__)
       |    sys.modules["$moduleName"] = mod
       |__ammonite_spark_load_pyspark_module()
       |del __ammonite_spark_load_pyspark_module
       |""".stripMargin
  }

  private def isIdentifier(name: String): Boolean =
    name.nonEmpty &&
    (Character.isLetter(name.head) || name.head == '_') &&
    name.forall(c => Character.isLetterOrDigit(c) || c == '_')

  /** A Python string literal for s, that only has characters that need no escaping */
  private def pythonLiteral(s: String): String = {
    assert(s.forall(c => c.isLetterOrDigit || c == '.' || c == '-' || c == '_'), s)
    "\"" + s + "\""
  }

  /** Binds `session`, and its SparkContext, as PySpark objects in the globals of ScalaPy */
  def init(session: SparkSession, sessionName: String, contextName: String): Unit = {
    for (name <- Seq(sessionName, contextName) if !isIdentifier(name))
      throw new IllegalArgumentException(s"Invalid Python identifier: '$name'")
    if (session.sparkContext.isStopped)
      throw new IllegalStateException("The SparkContext of this SparkSession was stopped")

    val server = this.server()
    server.synchronized {
      server.entryPoint.set(session)
      val pin = if (server.pinThread) "True" else "False"
      Python.exec(loadModuleCode)
      Python.exec(
        s"""$sessionName, $contextName = __import__("$moduleName").init(
           |    ${server.port},
           |    ${pythonLiteral(server.secret)},
           |    $pin,
           |    ${pythonLiteral(org.apache.spark.SPARK_VERSION)}
           |)
           |""".stripMargin
      )
    }
  }

  private def module() = {
    if (synchronized(serverOpt.isEmpty))
      throw new IllegalStateException("PySpark not initialized, call initPySpark first")
    me.shadaj.scalapy.py.module(moduleName)
  }

  /** A PySpark DataFrame wrapping `ds` (as a DataFrame) */
  def toPython(ds: Dataset[_]): me.shadaj.scalapy.py.Dynamic = {
    val key = server().entryPoint.put(ds.toDF())
    module().dataframe_from_jvm(key)
  }

  /** The JVM DataFrame that a PySpark DataFrame wraps */
  def fromPython(df: me.shadaj.scalapy.py.Any): DataFrame = {
    val key = module().dataframe_to_jvm(df).as[String]
    server().entryPoint.take(key) match {
      case df0: Dataset[_] => df0.toDF()
      case other           => throw new IllegalArgumentException(s"Not a DataFrame: $other")
    }
  }

  /** Runs Python code, via ScalaPy
    *
    * ScalaPy is only a compile-time dependency of ammonite-spark: users that want to use PySpark
    * load it themselves (typically along with almond-scalapy or ammonite-scalapy, for `%%python`
    * cells). So we only refer to it from here, and report a clear error if it's missing.
    */
  private object Python {

    /** Lets almond-scalapy, if it's around, point ScalaPy at the Python of the environment we run
      * in (`VIRTUAL_ENV`, or the `python3` in the `PATH`), like `almond.scalapy.initPython()` does,
      * in case it wasn't called yet. That needs to happen before ScalaPy loads Python.
      */
    private lazy val configureEnvironment: Unit = {
      val alreadyConfigured =
        sys.env.get("SCALAPY_PYTHON_LIBRARY").exists(_.nonEmpty) ||
        sys.props.get("scalapy.python.library").exists(_.nonEmpty)
      if (!alreadyConfigured)
        try {
          val loader = Option(Thread.currentThread().getContextClassLoader)
            .getOrElse(getClass.getClassLoader)
          val cls    = loader.loadClass("almond.scalapy.PythonEnvironment$")
          val module = cls.getField("MODULE$").get(null)
          cls.getMethod("configure").invoke(module)
        }
        catch {
          case _: ReflectiveOperationException | _: LinkageError =>
          // ScalaPy then looks for a Python library by itself
        }
    }

    def exec(code: String): Unit = {
      configureEnvironment
      try me.shadaj.scalapy.interpreter.CPythonInterpreter.execManyLines(code)
      catch {
        case e: NoClassDefFoundError if e.getMessage != null && e.getMessage.contains("scalapy") =>
          throw new IllegalStateException(
            "ScalaPy not found. Load it, along with almond-scalapy (Almond) or ammonite-scalapy " +
              "(Ammonite) for %%python cells, and call almond.scalapy.initPython() (Almond) or " +
              "almond.scalapy.Ammonite.initPython() (Ammonite) before initPySpark.",
            e
          )
      }
    }
  }
}
