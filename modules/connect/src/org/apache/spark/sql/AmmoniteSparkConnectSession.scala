package org.apache.spark.sql

import ammonite.interp.api.InterpAPI
import ammonite.repl.api.ReplAPI
import org.apache.spark.sql.ammonitesparkconnectinternals.AmmoniteSparkConnectSessionBuilder

object AmmoniteSparkConnectSession {

  /** In an Ammonite session, use this instead of [[SparkSession.builder()]] to create
    * [[https://spark.apache.org/docs/latest/spark-connect-overview.html Spark Connect]] sessions.
    *
    * Example
    * {{{
    *
    *   @ //> using dep org.apache.spark::spark-connect-client-jvm:3.5.9
    *   @ //> using dep sh.almond::ammonite-spark-connect:0.14.0
    *   @ import org.apache.spark.sql._
    *
    *   @ val spark = AmmoniteSparkConnectSession.builder().remote("sc://localhost:15002").getOrCreate()
    *
    *   @ val n = spark.range(100).count()
    *
    * }}}
    *
    * Note the distinct name: `ammonite-spark-connect` and `ammonite-spark` must never end up on the
    * same class path, as classic `spark-sql` and the Connect client both define
    * `org.apache.spark.sql.SparkSession`.
    */
  def builder()(implicit
    interpApi: InterpAPI,
    replApi: ReplAPI
  ): AmmoniteSparkConnectSessionBuilder =
    new AmmoniteSparkConnectSessionBuilder

}
