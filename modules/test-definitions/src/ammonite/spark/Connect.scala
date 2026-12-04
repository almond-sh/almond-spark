package ammonite.spark

object Connect {
  def remote = Option(System.getenv("SPARK_REMOTE")).getOrElse {
    sys.error("SPARK_REMOTE not set")
  }
}
