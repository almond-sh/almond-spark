package ammonite.spark

object Versions {
  lazy val sparkVersion = Option(System.getenv("AMMSPARK_SPARK_VERSION")).getOrElse {
    sys.error("AMMSPARK_SPARK_VERSION not set")
  }
  // Spark version of the Spark Connect server the connect tests talk to, which needn't be the one
  // of the client (sparkVersion above)
  lazy val serverSparkVersion = Option(System.getenv("AMMSPARK_SERVER_SPARK_VERSION")).getOrElse {
    sys.error("AMMSPARK_SERVER_SPARK_VERSION not set")
  }
}
