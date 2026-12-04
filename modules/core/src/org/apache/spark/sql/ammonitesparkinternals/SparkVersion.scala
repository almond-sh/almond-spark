package org.apache.spark.sql.ammonitesparkinternals

import scala.util.Try

/** Helpers to check the version of Spark we're running against */
private[sql] object SparkVersion {

  /** Major and minor versions of a Spark version string
    *
    * Accepts versions such as `"3.5.1"`, `"4.0.0-preview2"`, or `"3.10"`. Missing or non-numeric
    * parts are assumed to be 0.
    */
  def majorMinor(version: String): (Int, Int) = {
    def num(s: String): Int =
      Try(s.takeWhile(_.isDigit).toInt).getOrElse(0)
    version.split('.') match {
      case Array(major)            => (num(major), 0)
      case Array(major, minor, _*) => (num(major), num(minor))
      case _                       => (0, 0)
    }
  }

  /** Major and minor versions of the Spark version we're running against */
  lazy val current: (Int, Int) =
    majorMinor(org.apache.spark.SPARK_VERSION)

  /** Whether `version` is at least `major.minor` */
  def isAtLeast(version: (Int, Int), major: Int, minor: Int): Boolean =
    version._1 > major || (version._1 == major && version._2 >= minor)

  /** Whether the Spark version we're running against is at least `major.minor` */
  def isAtLeast(major: Int, minor: Int): Boolean =
    isAtLeast(current, major, minor)
}
