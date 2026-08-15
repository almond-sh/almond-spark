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
  //
  // Spark 4 is left out for now: its Connect client is Scala 2.13 only and built with 2.13.16,
  // while this build is on 2.13.11, and bumping it isn't possible yet - almond's scala-kernel-api
  // isn't published for 2.13.16, which almond-spark needs. ammonite-spark-connect itself is
  // written for both lines (see CONNECT.md), so this list is the only thing to change once that
  // bump can happen.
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

  val sparkConnectDistributions = Seq(
    SparkDistribution("3.5.8", hadoopVersion = "3", jvmId = "11")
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
