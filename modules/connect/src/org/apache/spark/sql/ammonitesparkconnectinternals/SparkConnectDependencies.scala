package org.apache.spark.sql.ammonitesparkconnectinternals

import coursierapi.{Dependency, Fetch, Module, Repository, ResolutionParams}

import java.net.URI

import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.util.Properties.{versionNumberString => scalaVersion}

object SparkConnectDependencies {

  private val sbv =
    scalaVersion
      .split('.')
      .take(2)
      .mkString(".")

  private def sparkConnectClientClass = "org.apache.spark.sql.connect.client.SparkConnectClient"

  private def sparkConnectClientResource =
    sparkConnectClientClass.replace('.', '/') + ".class"

  // Classes only classic Spark has. Neither org.apache.spark.SparkContext nor
  // org.apache.spark.rdd.RDD would do: the Spark 4 Connect client depends on spark-connect-shims,
  // which provides fake ones.
  private def classicSparkClasses = Seq(
    "org.apache.spark.sql.execution.SparkPlan",
    "org.apache.spark.scheduler.DAGScheduler"
  )

  private def classFound(loader: ClassLoader, className: String): Boolean =
    try {
      Class.forName(className, false, loader)
      true
    }
    catch {
      case _: ClassNotFoundException | _: NoClassDefFoundError =>
        false
    }

  def sparkConnectClientFound(loader: ClassLoader): Boolean =
    classFound(loader, sparkConnectClientClass)

  /** The name of a classic Spark class found in the session, if any
    *
    * Classic Spark and the Connect client can't share a class path: both define
    * `org.apache.spark.sql.SparkSession` up to Spark 3.5, and the Spark 4 client ships
    * `spark-connect-shims`, whose fake `org.apache.spark.SparkContext` and `org.apache.spark.rdd`
    * classes collide with a real `spark-core`.
    */
  def classicSparkFound(loader: ClassLoader): Option[String] =
    classicSparkClasses.find(classFound(loader, _))

  /** The version of the `spark-connect-client-jvm` loaded in the session
    *
    * Read from the JAR manifest of the JAR `SparkConnectClient` comes from, as the Connect client
    * doesn't ship `org.apache.spark.SPARK_VERSION`.
    */
  def clientVersion(loader: ClassLoader): Option[String] =
    Option(loader.getResource(sparkConnectClientResource)).flatMap { url =>
      val fromManifest =
        try
          url.openConnection() match {
            case jarConnection: java.net.JarURLConnection =>
              Option(jarConnection.getManifest)
                .flatMap(m => Option(m.getMainAttributes.getValue("Implementation-Version")))
            case _ =>
              None
          }
        catch {
          case _: java.io.IOException =>
            None
        }

      fromManifest.orElse(versionFromJarName(url.toString))
    }

  // …/spark-connect-client-jvm_2.13-3.5.9.jar!/org/apache/spark/… -> 3.5.9
  private def versionFromJarName(url: String): Option[String] = {
    val jarName = url.stripSuffix("!/" + sparkConnectClientResource).split('/').lastOption
    jarName
      .filter(_.endsWith(".jar"))
      .map(_.stripSuffix(".jar"))
      .flatMap { name =>
        val idx = name.lastIndexOf('-')
        if (idx < 0) None
        else Some(name.substring(idx + 1))
      }
      .filter(_.headOption.exists(_.isDigit))
  }

  /** The JARs `spark-connect-client-jvm` and its dependencies live in
    *
    * Those are the JARs that must *not* be uploaded to the Connect server as artifacts: the server
    * has a Spark of its own, and re-uploading a whole Spark client would be both wasteful and
    * confusing for it.
    */
  def clientJars(
    version: String,
    repositories: Seq[Repository],
    resolutionHooks: mutable.Buffer[Fetch => Fetch]
  ): Seq[URI] = {
    val fetch = Fetch.create()
      .addDependencies(
        Dependency.of("org.apache.spark", s"spark-connect-client-jvm_$sbv", version)
      )
      .withRepositories(repositories: _*)
      .withResolutionParams(
        ResolutionParams.create()
          .forceVersion(Module.of("org.scala-lang", "scala-library"), scalaVersion)
          .forceVersion(Module.of("org.scala-lang", "scala-reflect"), scalaVersion)
          .forceVersion(Module.of("org.scala-lang", "scala-compiler"), scalaVersion)
      )

    resolutionHooks
      .foldLeft(fetch) { case (acc, f) => f(acc) }
      .fetch()
      .asScala
      .toVector
      .map(_.getAbsoluteFile.toURI)
  }
}
