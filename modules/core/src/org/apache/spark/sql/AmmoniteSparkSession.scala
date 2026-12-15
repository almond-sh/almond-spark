package org.apache.spark.sql

import ammonite.repl.api.ReplAPI
import ammonite.interp.api.InterpAPI
import org.apache.spark.sql.ammonitesparkinternals.AmmoniteSparkSessionBuilder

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

}
