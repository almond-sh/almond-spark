package ammsparkbuild

import mill.*

/** Docker image the executor pods of the Kubernetes tests run
  *
  * Built straight from the Spark distribution the tests use, with the Dockerfile that ships in it.
  * That way the executors run the exact same Spark JARs as the driver - including the
  * ammonite-spark stubs that [[SparkHome.createDistributionUnder]] puts in place of Spark's own
  * REPL JAR, like spark.yarn.jars does for the YARN tests.
  */
trait SparkExecutorImage extends Module {

  def kubernetesCluster: KubernetesCluster

  def sparkHome: T[PathRef]

  def imageName: T[String]

  /** Java version the executors run, like `"8"` or `"17"` */
  def javaVersion: T[String]

  /** Base image of the executor image
    *
    * The Dockerfiles of the Spark distributions we test are pinned to base images that either no
    * longer exist (`openjdk:11-jre-slim`, for Spark 3.0 to 3.3 - the openjdk images were deprecated
    * and those tags are gone from Docker Hub) or bring a JVM other than the one the tests run on
    * (`eclipse-temurin:17-jammy` for Spark 3.4 and 3.5, `azul/zulu-openjdk:21` and later for Spark
    * 4), so we build on this one instead, with the same Java version as the driver.
    */
  def javaImage: T[String] = Task(s"eclipse-temurin:${javaVersion()}-jre-jammy")

  /** Builds the image and loads it in the cluster
    *
    * A worker rather than a plain task, because the image has to be loaded again every time the
    * cluster is created anew - a cached task would skip it, and the pods would then fail to start,
    * not finding the image.
    */
  def image = Task.Worker {
    val home       = sparkHome().path
    val name       = imageName()
    val dockerfile = home / "kubernetes" / "dockerfiles" / "spark" / "Dockerfile"

    if (!os.exists(dockerfile))
      sys.error(
        s"$dockerfile not found, this Spark distribution doesn't seem to support Kubernetes"
      )

    // ask for the cluster first, so that we don't build an image for a cluster that can't start
    val cluster = kubernetesCluster.cluster()

    // The distribution is the build context, but the Dockerfile we build it with is the one of the
    // distribution with its base image swapped, see javaImage.
    val patchedDockerfile = Task.dest / "Dockerfile"
    os.write.over(
      patchedDockerfile,
      SparkExecutorImage.withBaseImage(os.read(dockerfile), javaImage()),
      createFolders = true
    )

    System.err.println(s"Building executor image $name")
    os.proc("docker", "build", "--load", "-t", name, "-f", patchedDockerfile, home)
      .call(cwd = home, stdin = os.Inherit, stdout = os.Inherit)

    System.err.println(s"Loading $name in the ${cluster.clusterName} cluster")
    os.proc(cluster.kind, "load", "docker-image", name, "--name", cluster.clusterName)
      .call(stdin = os.Inherit, stdout = os.Inherit)

    new SparkExecutorImage.Loaded(name)
  }
}

object SparkExecutorImage {

  /** An image that was loaded in the cluster
    *
    * Nothing to close - the image goes away along with the cluster it was loaded in.
    */
  final class Loaded(val name: String) extends AutoCloseable {
    def close(): Unit = ()
  }

  /** The passed Dockerfile, building on `baseImage` rather than on the image it was pinned to
    *
    * The Dockerfiles of the Spark distributions all have a single `FROM`, whose image is only
    * partly configurable via their `java_image_tag` build argument (the repository is hardcoded).
    */
  private[ammsparkbuild] def withBaseImage(dockerfile: String, baseImage: String): String = {
    val from  = "(?m)^FROM\\s.*$".r
    val count = from.findAllMatchIn(dockerfile).length
    if (count != 1)
      sys.error(s"Expected a single FROM instruction in the Dockerfile, got $count")
    from.replaceAllIn(dockerfile, java.util.regex.Matcher.quoteReplacement(s"FROM $baseImage"))
  }
}
