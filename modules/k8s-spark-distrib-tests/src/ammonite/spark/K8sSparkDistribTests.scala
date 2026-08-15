package ammonite.spark

private object K8sConf {

  private def env(name: String): String =
    sys.env.getOrElse(name, sys.error(s"$name not set"))

  // Directory the tests read their input files from, mounted at that same path in the executor
  // pods, so that a single file: URL is valid both here (the driver) and there.
  private def mountedDir = env("K8S_MOUNTED_DIR")

  def conf: Seq[(String, String)] = Seq(
    "spark.executor.instances"         -> "1",
    "spark.executor.memory"            -> "2g",
    "spark.kubernetes.container.image" -> env("K8S_EXECUTOR_IMAGE"),
    // the image is loaded in the cluster by the build, not pulled from a registry
    "spark.kubernetes.container.image.pullPolicy" -> "IfNotPresent",
    // keep the executor pods around once they're done, so that `k8s-cluster.dumpLogs` can still
    // get their logs after a failed run - they go away with the cluster anyway
    "spark.kubernetes.executor.deleteOnTermination"                            -> "false",
    "spark.kubernetes.executor.volumes.hostPath.test-resources.options.path"   -> mountedDir,
    "spark.kubernetes.executor.volumes.hostPath.test-resources.mount.path"     -> mountedDir,
    "spark.kubernetes.executor.volumes.hostPath.test-resources.mount.readOnly" -> "true"
  )
}

object K8sSparkDistribTests extends SparkReplTests(
      sys.env("SPARK_VERSION"),
      sys.env("K8S_MASTER"),
      K8sConf.conf: _*
    ) {

  if (!sys.env.contains("SPARK_HOME"))
    sys.error("SPARK_HOME not set")

  override def sparkHomeBased =
    true

  override def inputUrlOpt =
    Some(
      sys.env.getOrElse(
        "INPUT_TXT_URL",
        sys.error("INPUT_TXT_URL not set")
      )
    )
}
