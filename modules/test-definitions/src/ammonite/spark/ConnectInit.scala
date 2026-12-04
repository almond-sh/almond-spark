package ammonite.spark

import ammonite.spark.Properties.version

object ConnectInit {

  private def q = "\""

  /** The commands creating the Spark Connect session the tests run against
    *
    * `sparkBuilder` is kept around so that tests can read the number of classes uploaded to the
    * server off it.
    */
  def init(
    remote: String,
    clientSparkVersion: String,
    conf: Seq[(String, String)]
  ): String =
    s"""
            @ import $$ivy.`org.apache.spark::spark-connect-client-jvm:$clientSparkVersion`

            @ import $$ivy.`sh.almond::ammonite-spark-connect:$version`

            @ import org.apache.spark.sql._

            @ val sparkBuilder = AmmoniteSparkConnectSession.builder().remote($q$remote$q)${conf.map(
        t => s".config($q${t._1}$q, $q${t._2}$q)"
      ).mkString}

            @ val spark = sparkBuilder.getOrCreate()"""

  def end = "@ spark.stop()"
}
