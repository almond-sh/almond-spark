package ammsparkbuild

object SparkVersions {

  val sparkDistributions = Seq(
    // SparkDistribution("2.4.8", hadoopVersion = "2.7", jvmId = "8"), // uses Scala 2.11
    SparkDistribution("3.0.3", hadoopVersion = "2.7", jvmId = "8"),
    SparkDistribution("3.0.3", hadoopVersion = "3.2", jvmId = "8"),
    SparkDistribution("3.1.3", hadoopVersion = "2.7", jvmId = "8"),
    SparkDistribution("3.1.3", hadoopVersion = "3.2", jvmId = "8"),
    SparkDistribution("3.2.4", hadoopVersion = "2.7", jvmId = "8"),
    SparkDistribution("3.2.4", hadoopVersion = "3.2", jvmId = "8"),
    SparkDistribution("3.3.4", hadoopVersion = "2", jvmId = "8"),
    SparkDistribution("3.3.4", hadoopVersion = "3", jvmId = "8"),
    SparkDistribution("3.4.4", hadoopVersion = "3", jvmId = "8"),
    SparkDistribution("3.5.8", hadoopVersion = "3", jvmId = "8"),
    SparkDistribution("4.0.3", hadoopVersion = "3", jvmId = "17"),
    SparkDistribution("4.1.2", hadoopVersion = "3", jvmId = "17"),
    SparkDistribution("4.2.0", hadoopVersion = "3", jvmId = "17")
  )

  val sparkMavenVersions =
    Seq("2.4.4", "3.0.3", "3.2.4", "3.3.4", "3.4.4", "3.5.8", "4.0.3", "4.1.2", "4.2.0")

  // Spark Connect only gained a ClassFinder - so the ability to run REPL compiled classes at all -
  // in 3.5.0; the 3.4 client has neither ClassFinder nor SparkSession.registerClassFinder.
  val sparkConnectVersions = Seq(
    SparkConnect(
      serverSparkVersion = "3.5.8",
      clientSparkVersion = "3.5.8",
      scalaVersion = Versions.scala213,
      jvmId = "11"
    ),
    SparkConnect(
      serverSparkVersion = "3.5.8",
      clientSparkVersion = "3.5.8",
      scalaVersion = Versions.scala212,
      jvmId = "11"
    ),
    // deliberately mixed client / server versions - tolerating version skew is what Connect is
    // for. 3.5.1 rather than 3.5.0: the 3.5.0 client published on Maven Central references
    // shaded protobuf classes (org.sparkproject.connect.client.com.google.protobuf) that no
    // artifact of its dependency tree ships, and can't be used from Maven at all.
    SparkConnect(
      serverSparkVersion = "3.5.8",
      clientSparkVersion = "3.5.1",
      scalaVersion = Versions.scala213,
      jvmId = "11"
    )
  )

  // Spark 4 Connect tests, as (server Spark version, client Spark version). The Spark 4 clients
  // are Scala 2.13 only, and built with recent Scala 2.13 versions, more recent than the one
  // ammonite-spark-connect is built with. So these run with the most recent of the Scala versions
  // of the Spark distributions of the client and server versions, which must both be in
  // sparkDistributions (see sparkConnectValues in build.mill), and on Java 17, that Spark 4
  // requires.
  val spark4ConnectVersions = Seq(
    "4.0.3" -> "4.0.3",
    "4.1.2" -> "4.1.2",
    "4.2.0" -> "4.2.0",
    // mixed client / server versions, like above
    "4.2.0" -> "4.0.3"
  )

  val sparkConnectDistributions = Seq(
    SparkDistribution("3.5.8", hadoopVersion = "3", jvmId = "11"),
    SparkDistribution("4.0.3", hadoopVersion = "3", jvmId = "17"),
    SparkDistribution("4.1.2", hadoopVersion = "3", jvmId = "17"),
    SparkDistribution("4.2.0", hadoopVersion = "3", jvmId = "17")
  )

  /** Distributions the Kubernetes tests run against
    *
    * All of them: they all ship `spark-kubernetes`, and support client mode (since Spark 2.4),
    * which is the one ammonite-spark needs - the REPL is the driver. Should one of them turn out
    * not to be able to talk to the cluster we run (each Spark version brings its own
    * kubernetes-client, see `KubernetesCluster.nodeImage`), this is where to leave it out.
    */
  val kubernetesSparkDistributions = sparkDistributions

}
