package org.apache.spark.sql.ammonitesparkinternals

object Properties {

  private lazy val props = {

    val p = new java.util.Properties

    val is = getClass.getClassLoader.getResourceAsStream(
      "org/apache/spark/sql/ammonitesparkinternals/ammonite-spark.properties"
    )
    if (is != null)
      try p.load(is)
      finally is.close()

    p
  }

  lazy val version    = props.getProperty("version")
  lazy val commitHash = props.getProperty("commit-hash")

}
