package org.apache.spark.sql

import ammonite.repl.api.ReplAPI
import ammonite.interp.api.InterpAPI
import org.apache.spark.sql.ammonitesparkinternals.{AmmoniteSparkSessionBuilder, PySparkGateway}

object AmmoniteSparkSession {

  /** In an Ammonite session, use this instead of [[SparkSession.builder()]].
    *
    * Example
    * {{{
    *
    *   @ //> using dep org.apache.spark::spark-sql:2.2.1
    *   @ //> using dep sh.almond::ammonite-spark:0.1.0-SNAPSHOT
    *   @ import org.apache.spark.sql._
    *
    *   @ val spark = AmmoniteSparkSession.builder().appName("test-ammonite").getOrCreate()
    *
    *   @ def sc = spark.sparkContext
    *
    *   @ val rdd = sc.parallelize(1 to 100, 10)
    *
    * }}}
    *
    * `replApi` defaults to `null` when no implicit `ReplAPI` is in scope, like in Ammonite scripts
    * (`amm foo.sc`), where Ammonite doesn't provide one.
    */
  def builder()(implicit
    interpApi: InterpAPI,
    replApi: ReplAPI = null
  ): AmmoniteSparkSessionBuilder =
    new AmmoniteSparkSessionBuilder

  /** Should be called if new dependencies were added to the session *after* the [[SparkSession]]
    * was created.
    *
    * Example
    * {{{
    *
    *   @ //> using dep org.apache.spark::spark-sql:2.2.1
    *   @ //> using dep sh.almond::ammonite-spark:0.1.0-SNAPSHOT
    *   @ import org.apache.spark.sql._
    *
    *   @ val spark = AmmoniteSparkSession.builder().appName("test-ammonite").getOrCreate()
    *
    *   @ //> using dep com.twitter::algebird-spark:0.13.0
    *
    *   @ AmmoniteSparkSession.sync()
    *
    * }}}
    *
    * Since ammonite-spark `0.14.0-RC1`, this is done automatically from the Ammonite REPL and from
    * Almond. It's still needed from Ammonite scripts (`amm foo.sc`), where Ammonite doesn't give
    * ammonite-spark a way to be notified of new dependencies.
    *
    * @param session:
    *   [[SparkSession]] to add new JARs to
    */
  @deprecated(
    "Calling this method isn't needed any more, new dependencies are passed to Spark executors automatically (except from Ammonite scripts)",
    "0.14.0-RC1"
  )
  def sync(session: SparkSession = null)(implicit replApi: ReplAPI = null): SparkSession = {

    val session0 = Option(session).getOrElse {
      SparkSession.getDefaultSession.filter(!_.sparkContext.isStopped).getOrElse {
        sys.error("No active SparkSession found")
      }
    }

    val baseJars =
      session0.sparkContext.conf.get("spark.yarn.jars", "").split(',').filter(_.nonEmpty).toSet ++
        session0.sparkContext.conf.get("spark.jars", "").split(',').filter(_.nonEmpty)

    val cp =
      if (replApi == null)
        AmmoniteSparkSessionBuilder
          .userAddedClassPathUrls(Thread.currentThread().getContextClassLoader)
          .flatten
      else
        replApi.sess.frames.flatMap(_.classpath)

    for {
      f <- cp.filter(AmmoniteSparkSessionBuilder.shouldPassToSpark)
      uri = f.toURI.toASCIIString
      if !baseJars(uri)
    }
      // addJar handles duplicates fine, no need to check for that
      session0.sparkContext.addJar(uri)

    session0
  }

  /** Makes a [[SparkSession]] available to PySpark, in the Python interpreter of ScalaPy
    *
    * This binds PySpark objects wrapping `session` and its `SparkContext` in the Python globals of
    * ScalaPy, as `spark` and `sc` by default. `%%python` cells (enabled with
    * `almond.scalapy.Ammonite.initPython()` in Ammonite, or `almond.scalapy.initPython()` in
    * Almond) can then use them. The Python and Scala sides share the same session: tables, cached
    * data, configuration, etc.
    *
    * Example
    * {{{
    *
    *   @ //> using dep org.apache.spark::spark-sql:3.5.8
    *   @ //> using dep sh.almond::ammonite-spark:0.16.0
    *   @ //> using dep sh.almond::ammonite-scalapy:0.16.0 me.shadaj::scalapy-core:0.5.2
    *   @ import org.apache.spark.sql._
    *
    *   @ val spark = AmmoniteSparkSession.builder().master("local[*]").getOrCreate()
    *
    *   @ almond.scalapy.Ammonite.initPython()
    *
    *   @ AmmoniteSparkSession.initPySpark(spark)
    *
    *   @ %%python
    *     spark.range(10).selectExpr("id * 2 AS n").show()
    *
    * }}}
    *
    * Needs ScalaPy, and the PySpark version matching the Spark version of the session, in the
    * Python environment of ScalaPy (or a Spark distribution at `SPARK_HOME`). This can be called
    * again, to bind another session, or a new one after the former one was stopped.
    *
    * @param session
    *   [[SparkSession]] to make available to PySpark, the active or default one if null
    * @param sessionName
    *   name of the Python global to bind the PySpark `SparkSession` to
    * @param contextName
    *   name of the Python global to bind the PySpark `SparkContext` to
    */
  def initPySpark(
    session: SparkSession = null,
    sessionName: String = "spark",
    contextName: String = "sc"
  ): Unit = {
    val session0 = Option(session).getOrElse {
      AmmoniteSparkSessionBuilder.existingSession().getOrElse {
        sys.error("No active SparkSession found")
      }
    }
    PySparkGateway.init(session0, sessionName, contextName)
  }

}
