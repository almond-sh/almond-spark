package ammonite.spark

import ammonite.spark.Properties.version

object Init {

  private def q = "\""

  def sparkHomeJars: Seq[os.Path] = {
    import java.nio.file.{Files, Paths}
    import scala.collection.JavaConverters._

    val stream = Files.list(Paths.get(sys.env("SPARK_HOME"), "jars"))
    val jars =
      try stream.iterator().asScala.toVector
      finally stream.close()
    jars
      .filter { f =>
        val name = f.getFileName.toString
        !name.startsWith("scala-compiler") &&
        !name.startsWith("scala-reflect") &&
        !name.startsWith("scala-library") &&
        !name.startsWith("spark-repl_")
      }
      .sortBy(_.getFileName.toString)
      .map(os.Path(_))
  }

  // Extra Spark config injected into every session. SPARK_DRIVER_HOST is set by
  // the dockerized YARN test runner so that the ApplicationMaster can reach the
  // driver back (see mill-in-docker-with-yarn-cluster.sh), and by the build for
  // the Kubernetes tests so that the executor pods can (see KubernetesCluster in
  // mill-build). Empty for the local and standalone tests, where the variable
  // isn't set.
  private def extraConf: Seq[(String, String)] =
    sys.env.get("SPARK_DRIVER_HOST").toSeq.map(h => "spark.driver.host" -> h) ++
      sys.env.get("SPARK_YARN_JAVA_HOME").toSeq.flatMap { javaHome =>
        Seq(
          "spark.yarn.appMasterEnv.JAVA_HOME" -> javaHome,
          "spark.executorEnv.JAVA_HOME"       -> javaHome
        )
      }

  /** Dependencies to load in the session, via `//> using dep` directives */
  private def deps(sparkVersion: String, loadSparkSql: Boolean): Seq[String] = {
    val sparkSqlDep =
      if (loadSparkSql) Seq(s"org.apache.spark::spark-sql:$sparkVersion")
      else Nil
    sparkSqlDep :+ s"sh.almond::ammonite-spark:$version"
  }

  def init(
    master: String,
    sparkVersion: String,
    conf: Seq[(String, String)],
    prependBuilderCalls: Seq[String] = Nil,
    loadSparkSql: Boolean = true
  ): String = {

    // One directive per REPL command, like users would type them
    val usingDirectives = deps(sparkVersion, loadSparkSql)
      .map(dep => s"@ //> using dep $dep")
      .mkString("\n\n            ")

    s"""
            $usingDirectives

            @ import org.apache.spark.sql._

            @ assert(org.apache.spark.SPARK_VERSION == "$sparkVersion") // sanity check

            @ val spark = AmmoniteSparkSession.builder()${prependBuilderCalls.mkString}.appName("test-ammonite-spark").master("$master")${(conf ++ extraConf).map(
        t => s".config($q${t._1}$q, $q${t._2}$q)"
      ).mkString}.getOrCreate()

            @ def sc = spark.sparkContext"""
  }

  def scriptInit(
    master: String,
    sparkVersion: String,
    conf: Seq[(String, String)],
    prependBuilderCalls: Seq[String] = Nil,
    loadSparkSql: Boolean = true
  ): String =
    scriptImports(sparkVersion, loadSparkSql) + "\n" +
      scriptSession(master, sparkVersion, conf, prependBuilderCalls)

  /** Loads Spark and ammonite-spark, from code meant to be run as a script (no `@` prompts) */
  def scriptImports(sparkVersion: String, loadSparkSql: Boolean = true): String = {

    val usingDirectives = deps(sparkVersion, loadSparkSql)
      .map(dep => s"//> using dep $dep\n")
      .mkString

    s"""$usingDirectives
       |import org.apache.spark.sql._
       |""".stripMargin
  }

  /** Creates a `SparkSession`, from code meant to be run as a script (no `@` prompts)
    *
    * Expects the code from [[scriptImports]] to have been run before.
    */
  def scriptSession(
    master: String,
    sparkVersion: String,
    conf: Seq[(String, String)],
    prependBuilderCalls: Seq[String] = Nil
  ): String =
    s"""assert(org.apache.spark.SPARK_VERSION == "$sparkVersion") // sanity check
       |
       |val spark = AmmoniteSparkSession.builder()${prependBuilderCalls.mkString}.appName("test-ammonite-spark").master("$master")${(conf ++ extraConf).map(
        t => s".config($q${t._1}$q, $q${t._2}$q)"
      ).mkString}.getOrCreate()
       |def sc = spark.sparkContext
       |""".stripMargin

  def sparkHomeInit(
    master: String,
    sparkVersion: String,
    conf: Seq[(String, String)],
    prependBuilderCalls: Seq[String] = Nil
  ): String =
    s"""
            @ interp.load.cp {
            @   import java.nio.file.{Files, Paths},  scala.collection.JavaConverters._
            @   val stream = Files.list(Paths.get(s"$${sys.env("SPARK_HOME")}/jars"))
            @   val jars = try stream.iterator().asScala.toVector finally stream.close()
            @   jars
            @     .filter(f => !f.getFileName.toString.startsWith("scala-compiler") && !f.getFileName.toString.startsWith("scala-reflect") && !f.getFileName.toString.startsWith("scala-library") && !f.getFileName.toString.startsWith("spark-repl_"))
            @     .sortBy(_.getFileName.toString)
            @ }
""" ++ init(master, sparkVersion, conf, loadSparkSql = false)

  def end = "@ spark.sparkContext.stop()"

  def setupLog4j(sparkVersion: String): Unit = {
    // Set SPARK_LOG_CONSOLE to also get the Spark logs on the console (at INFO
    // level), which helps debugging the tests. By default, logs only go to the
    // spark.log file.
    val log4j2 = sparkVersion.split('.').take(2).map(_.toInt) match {
      case Array(major, minor) => major > 3 || major == 3 && minor >= 3
      case _                   => false
    }
    val resource = (log4j2, sys.env.contains("SPARK_LOG_CONSOLE")) match {
      case (false, false) => "log4j.properties"
      case (false, true)  => "log4j-console.properties"
      case (true, false)  => "log4j2.properties"
      case (true, true)   => "log4j2-console.properties"
    }
    val property = if (log4j2) "log4j.configurationFile" else "log4j.configuration"
    sys.props(property) = Thread.currentThread()
      .getContextClassLoader
      .getResource(resource)
      .toURI
      .toASCIIString

    // Force slf4j to bind now, before the spark-distrib tests load Spark and its
    // own slf4j jars from SPARK_HOME. Otherwise slf4j would have already defaulted
    // to the NOP logger, silently dropping all the Spark logs.
    org.slf4j.LoggerFactory.getLogger("ammonite.spark").debug("slf4j logging initialized")
  }

}
